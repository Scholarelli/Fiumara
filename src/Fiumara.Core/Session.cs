using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Fiumara.Core.Events;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Fiumara.Core;

public sealed partial class Session : IAsyncDisposable
{
    private readonly FiumaraOptions _options;
    private readonly ILoggerFactory _loggers;
    private readonly ILogger<Session> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly GlobalChoker _choker;
    private PeerListener? _listener;

    private readonly Lock _gate = new();
    private readonly Dictionary<string, TorrentHandle> _torrents = [];
    private bool _stopped;

    private Session(FiumaraOptions options, ILoggerFactory loggers, TimeProvider timeProvider)
    {
        _options = options;
        _loggers = loggers;
        _logger = loggers.CreateLogger<Session>();
        _timeProvider = timeProvider;
        _choker = new GlobalChoker(RunningTorrents, options, loggers.CreateLogger<GlobalChoker>(), timeProvider);
    }

    // What we call ourselves in the extended handshake
    internal const string ClientName = "Fiumara 0.0.1";

    internal string PeerId { get; } = $"-FMR0001-{Random.Shared.Next(1000000000):D11}";

    // Null if it cant be bound
    public int? ListenPort => _listener?.Port;

    // The only way to get a session is to start one, so a torrent never announces a port that is not open yet
    public static Session Start(FiumaraOptions? options = null, ILoggerFactory? loggers = null,
        TimeProvider? timeProvider = null)
    {
        options ??= FiumaraOptions.Default;
        options.Validate();

        var session = new Session(options, loggers ?? NullLoggerFactory.Instance, timeProvider ?? TimeProvider.System);
        session.StartListening();
        session._choker.Start();
        return session;
    }

    private void StartListening()
    {
        var listener = new PeerListener(new IPEndPoint(_options.ListenAddress, _options.ListenPort),
            Encoding.ASCII.GetBytes(PeerId), Route, _options.HandshakeTimeout, _loggers.CreateLogger<PeerListener>());
        try
        {
            listener.Start();
            _listener = listener;
        }
        catch (SocketException e)
        {
            // Not a reason to stop: we can still download from, and upload to, the peers we call
            Log.ListenFailed(_logger, _options.ListenPort, e.Message);
            listener.Dispose();
        }
    }

    // The path is the file itself when the torrent has only one, and the folder for all of them when it has more.
    // Returns at once, with the torrent at work: its State and its Completion tell how it goes
    public TorrentHandle Add(TorrentInfo torrent, string downloadPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(downloadPath);
        var added = new TorrentHandle(torrent, Path.GetFullPath(downloadPath), PeerId,
            ListenPort ?? _options.ListenPort, _choker.OnPeerInterested, _options, _loggers, _timeProvider);

        // Started inside the lock: a session that is stopping either refuses the torrent or finds it here, running
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_stopped, this);
            if (added.InfoHashes.FirstOrDefault(_torrents.ContainsKey) is { } known)
                throw new InvalidOperationException($"Torrent {known} is already in the session.");
            // Whatever the case: on Windows and on most Macs it makes no difference to the file
            var paths = added.Files.Where(f => !f.IsPadding).Select(f => f.FullPath)
                .ToHashSet(StringComparer.OrdinalIgnoreCase);
            if (_torrents.Values.Any(t => paths.Overlaps(t.Files.Select(f => f.FullPath))))
                throw new InvalidOperationException($"Another torrent already writes to {added.DownloadPath}.");

            foreach (var infoHash in added.InfoHashes)
                _torrents.Add(infoHash, added);
            added.Start();
        }

        return added;
    }

    public async Task RemoveAsync(TorrentHandle torrent)
    {
        await torrent.StopAsync();

        lock (_gate)
            foreach (var infoHash in torrent.InfoHashes)
                // Not the one that may have taken its place, if this one was removed before
                if (_torrents.GetValueOrDefault(infoHash) == torrent)
                    _torrents.Remove(infoHash);
    }

    // The torrent a caller asks for and the info hash to answer with, or null when it is not running here
    private (ChannelWriter<EngineEvent> Torrent, byte[] InfoHash)? Route(byte[] infoHash, bool knowsVersion2)
    {
        lock (_gate)
            return _torrents.GetValueOrDefault(Convert.ToHexString(infoHash)) is { Arrivals: { } arrivals } torrent
                ? (arrivals, knowsVersion2 && torrent.InfoHashV2 is { } better ? better : infoHash)
                : null;
    }

    // Once each: a hybrid is in the list twice
    private IReadOnlyList<ChannelWriter<EngineEvent>> RunningTorrents()
    {
        lock (_gate)
            return [.. _torrents.Values.Distinct().Select(t => t.Arrivals).OfType<ChannelWriter<EngineEvent>>()];
    }

    public async Task StopAsync()
    {
        TorrentHandle[] torrents;
        lock (_gate)
        {
            _stopped = true;
            torrents = [.. _torrents.Values.Distinct()];
        }

        // First thing first so that no new peer connections are accepted while torrent is stopping
        _listener?.Dispose();
        await _choker.StopAsync();
        // All at once
        await Task.WhenAll(torrents.Select(torrent => torrent.StopAsync()));
    }

    public async ValueTask DisposeAsync() => await StopAsync();

    private static partial class Log
    {
        [LoggerMessage(6001, LogLevel.Warning,
            "Could not listen for peers on port {Port} ({Reason}): peers will not be able to connect to us.")]
        public static partial void ListenFailed(ILogger logger, int port, string reason);
    }
}
