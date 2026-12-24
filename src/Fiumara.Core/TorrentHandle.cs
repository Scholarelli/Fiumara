using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading.Channels;
using Fiumara.Core.Events;
using Fiumara.Core.Protocol;
using Fiumara.Core.Storage;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Fiumara.Core;

public partial class TorrentHandle : IAsyncDisposable
{
    private readonly Channel<EngineEvent> _eventChannel = Channel.CreateUnbounded<EngineEvent>();
    private readonly PieceManager _pieceManager;

    private readonly TrackerClient _trackerClient;
    private readonly Announcer _announcer;

    // Since the started announce, what the tracker hears: verified pieces only, and the blocks we sent
    private long _bytesDownloaded;
    private long _bytesUploaded;

    private readonly TorrentInfo _torrent;
    private readonly byte[] _infoHash;
    private readonly PieceStorage _storage;
    private readonly Uploader _uploader;
    private PeerListener? _listener;
    private Task? _ticker;

    private readonly PeerSwarm _swarm;
    private readonly ILoggerFactory _loggers;
    private readonly ILogger<TorrentHandle> _logger;
    private readonly FiumaraOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly CancellationTokenSource _stopping = new();
    private Task? _eventLoop;
    private volatile TorrentState _state = TorrentState.NotStarted;

    public TorrentState State => _state;

    // The port peers can connect to, and the one announced to the tracker. Null until the torrent is running, and when
    // the port could not be bound: the engine then works only on the connections it opens.
    public int? ListenPort => _listener?.Port;

    public Task Completion => _eventLoop
                              ?? throw new InvalidOperationException("TorrentHandle has not been started.");

    public TorrentHandle(TorrentInfo torrent, ILoggerFactory? loggerFactory = null, FiumaraOptions? options = null,
        TimeProvider? timeProvider = null)
    {
        _torrent = torrent;
        _infoHash = [.. torrent.InfoHash];
        _options = options ?? FiumaraOptions.Default;
        _options.Validate();

        var loggers = _loggers = loggerFactory ?? NullLoggerFactory.Instance;
        _logger = loggers.CreateLogger<TorrentHandle>();
        _timeProvider = timeProvider ?? TimeProvider.System;

        _swarm = new PeerSwarm(_torrent.InfoHash, _torrent.PieceCount, _eventChannel.Writer, _options, loggers, _timeProvider);

        _trackerClient = new TrackerClient(PeerSwarm.PeerId);
        _announcer = new Announcer(_options.TrackerRetryInterval, _timeProvider);

        _pieceManager = new PieceManager(_torrent, new RequestsRegister(_options.RequestTimeout, _timeProvider));
        _storage = new PieceStorage(_options.DownloadPath, _torrent.PieceLength);
        _uploader = new Uploader(_pieceManager, _storage, loggers.CreateLogger<Uploader>());
    }


    // Returns at once: checking the file on disk can take minutes, and it is the first thing the loop does. So the
    // torrent can be stopped during the check too, and an error there ends it like any other, through Completion.
    public void Start()
    {
        if (_state != TorrentState.NotStarted)
            throw new InvalidOperationException("TorrentHandle can be started only once.");

        _state = TorrentState.Checking;
        _eventLoop = Task.Run(RunEventLoopAsync);
    }

    // What an earlier run left on disk counts as ours once its hash matches: we neither download it again nor report it
    // as left. Pieces lie in the file in order, so the first one the file does not hold whole ends the check.
    private async Task RestorePiecesAsync(CancellationToken stopping)
    {
        var fileLength = _storage.ExistingLength();
        var restored = 0;
        for (var i = 0; i < _torrent.PieceCount; i++)
        {
            var size = (int)_pieceManager.GetPiece(i).Size;
            if (i * _torrent.PieceLength + size > fileLength)
                break;
            if (_pieceManager.TryRestorePiece(i, await _storage.ReadBlockAsync(i, 0, size, stopping)))
                restored++;
        }

        if (fileLength > 0)
            Log.PiecesRestored(_logger, restored, _torrent.PieceCount, _options.DownloadPath);
    }

    private void StartListening()
    {
        var listener = new PeerListener(new IPEndPoint(_options.ListenAddress, _options.ListenPort),
            Encoding.ASCII.GetBytes(PeerSwarm.PeerId), Route, _options.HandshakeTimeout,
            _loggers.CreateLogger<PeerListener>());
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

    // Peers connect for a torrent: today the only one is ours
    private ChannelWriter<EngineEvent>? Route(byte[] infoHash) =>
        infoHash.AsSpan().SequenceEqual(_infoHash) ? _eventChannel.Writer : null;

    public async Task StopAsync()
    {
        if (_eventLoop is null)
            return;

        // During the check nobody reads the events yet: only the token can end it
        await _stopping.CancelAsync();
        _eventChannel.Writer.TryWrite(new StopRequested());
        await _eventLoop.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        GC.SuppressFinalize(this);
    }

    private async Task RunTickerAsync(CancellationToken stopping)
    {
        try
        {
            await foreach (var tick in Ticker.StartAsync(_options.TickPeriod, _timeProvider, stopping))
                _eventChannel.Writer.TryWrite(tick);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            Log.TickerCrashed(_logger, ex);
            _eventChannel.Writer.TryWrite(new TickerFailed(ex));
        }
    }

    private async Task RunEventLoopAsync()
    {
        var outcome = TorrentState.Stopped;
        try
        {
            await RestorePiecesAsync(_stopping.Token);

            // Before the first announce: a peer that finds us through the tracker must find the port open
            StartListening();
            _state = TorrentState.Running;
            _ticker = RunTickerAsync(_stopping.Token);
            await ProcessEventsAsync();
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
        {
            // Stopped during the check
        }
        catch (Exception ex)
        {
            outcome = TorrentState.Failed;
            Log.EngineFailed(_logger, ex);
            throw;
        }
        finally
        {
            await ShutDownAsync();
            _state = outcome;
            Log.EngineStopped(_logger, outcome);
        }
    }

    private async Task ShutDownAsync()
    {
        // First, so that no peer arrives while the rest closes
        _listener?.Dispose();
        _eventChannel.Writer.TryComplete();
        CloseArrivals();
        await _stopping.CancelAsync();
        if (_ticker is not null)
            await _ticker;
        _swarm.DisconnectAll();
        // The numbers are final as soon as the loop stops, but the peers go first: nothing serves them any more, and they
        // should not wait on the tracker
        if (_announcer.TrackerKnowsUs)
            await AnnounceStoppedAsync();
        _storage.Dispose();
    }

    // So that the tracker stops handing out our address. One attempt only, and a short one: when it fails, the tracker
    // forgets us anyway after a while.
    private async Task AnnounceStoppedAsync()
    {
        using var timeout = new CancellationTokenSource(_options.TrackerStoppedTimeout);
        try
        {
            await _trackerClient.AnnounceAsync(_torrent, CreateAnnounce(AnnounceEvent.Stopped), timeout.Token);
            Log.StoppedAnnounced(_logger);
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            Log.StoppedAnnounceFailed(_logger, $"no answer within {_options.TrackerStoppedTimeout}");
        }
        catch (Exception e)
        {
            Log.StoppedAnnounceFailed(_logger, e.Message);
        }
    }

    // Peers that connected to us but never reached the loop: nobody else holds their sockets
    private void CloseArrivals()
    {
        while (_eventChannel.Reader.TryRead(out var engineEvent))
            if (engineEvent is PeerArrived arrived)
                arrived.Client.Dispose();
    }

    private void AnnounceIfDue()
    {
        if (_announcer.TryBegin() is { } announceEvent)
            _ = AnnounceAsync(CreateAnnounce(announceEvent));
    }

    private AnnounceRequest CreateAnnounce(AnnounceEvent announceEvent) =>
        new(announceEvent, ListenPort ?? _options.ListenPort, _bytesUploaded, _bytesDownloaded, _pieceManager.BytesLeft);

    // Outside the loop, like every wait on the network: the answer comes back as an event
    private async Task AnnounceAsync(AnnounceRequest request)
    {
        try
        {
            var response = await _trackerClient.AnnounceAsync(_torrent, request, _stopping.Token);
            _eventChannel.Writer.TryWrite(new TrackerAnswered(request.Event, response));
        }
        catch (Exception) when (_stopping.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            _eventChannel.Writer.TryWrite(new AnnounceFailed(request.Event, e.Message));
        }
    }

    private void OnTrackerAnswered(TrackerAnswered answered)
    {
        _announcer.OnAnswered(answered.Response.Interval);
        Log.Announced(_logger, Describe(answered.Event), answered.Response.Peers.Count, answered.Response.Interval);
        foreach (var endpoint in answered.Response.Peers)
            _swarm.AddEndpoint(endpoint);
        _swarm.FillOutboundSlots();
        // Completed may be waiting for this answer
        AnnounceIfDue();
    }

    private static string Describe(AnnounceEvent announceEvent) =>
        announceEvent is AnnounceEvent.None ? "regular" : announceEvent.ToString().ToLowerInvariant();

    private void HandlePeerDisconnect(PeerConnection deadPeer, PeerState state)
    {
        _pieceManager.ReleasePeerRequests(deadPeer);
        _pieceManager.RemoveAvailability(state.Has);
        _swarm.OnPeerDisconnected(deadPeer);
    }

    private async Task HandleBlockReceived(BlockReceived b)
    {
        var outcome = _pieceManager.OnBlockReceived(b.Peer, b.PieceIndex, b.Offset, b.Data);
        // Only the answer to one of our requests shows that the peer is serving us
        if (outcome is not (BlockOutcome.Rejected or BlockOutcome.Unrequested))
        {
            _swarm.Unsnub(b.Peer);
            _swarm.OnBlockExchanged(b.Peer);
        }
        Log.BlockReceived(_logger, b.Peer.Endpoint, b.PieceIndex, b.Offset, b.Data.Length, outcome);

        switch (outcome)
        {
            case BlockOutcome.PieceVerified:
                var piece = _pieceManager.GetPiece(b.PieceIndex);
                Log.PieceVerified(_logger, piece.Index);
                var data = piece.Buffer
                           ?? throw new InvalidOperationException($"Piece {piece.Index} has no buffer to write.");
                await _storage.WritePieceAsync(piece.Index, data);
                _pieceManager.OnPieceWritten(piece.Index);
                _bytesDownloaded += piece.Size;
                _swarm.BroadcastHave(piece.Index);
                if (_pieceManager.HasAllPieces)
                {
                    Log.DownloadComplete(_logger, _torrent.PieceCount, _options.DownloadPath);
                    _announcer.OnDownloadCompleted();
                    AnnounceIfDue();
                }
                break;
            case BlockOutcome.PieceCorrupted:
                Log.PieceCorrupted(_logger, b.PieceIndex);
                break;
            case BlockOutcome.Rejected:
                Log.InvalidBlock(_logger, b.Peer.Endpoint, b.PieceIndex, b.Offset, b.Data.Length);
                b.Peer.Disconnect(DisconnectReason.Misbehaved);
                break;
            // Not necessarily hostile: a peer that choked us may still answer, and when two peers were asked for a block
            // the slower answer arrives after the block is complete
            case BlockOutcome.Unrequested:
                Log.UnrequestedBlock(_logger, b.Peer.Endpoint, b.PieceIndex, b.Offset);
                break;
        }

        foreach (var liar in _pieceManager.TakeLiars())
        {
            Log.WrongData(_logger, liar.Endpoint, b.PieceIndex);
            _swarm.Ban(liar);
        }
    }


    private async Task ProcessEventsAsync()
    {
        AnnounceIfDue();
        await foreach (var engineEvent in _eventChannel.Reader.ReadAllAsync())
        {
            switch (engineEvent)
            {
                case StopRequested:
                    return;
                case TickerFailed failed:
                    ExceptionDispatchInfo.Throw(failed.Error);
                    break;
                case Tick:
                    HandleTick();
                    break;
                case PeerArrived arrived:
                    _swarm.AcceptInbound(arrived.Client, arrived.Endpoint, arrived.RemotePeerId);
                    break;
                case TrackerAnswered answered:
                    OnTrackerAnswered(answered);
                    break;
                case AnnounceFailed failed:
                    _announcer.OnFailed();
                    Log.AnnounceFailed(_logger, Describe(failed.Event), failed.Reason, _options.TrackerRetryInterval);
                    break;
                case PeerEvent peerEvent when _swarm.TryGetState(peerEvent.Peer, out var state):
                    await HandlePeerEventAsync(peerEvent, state);
                    break;
                case PeerEvent peerEvent:
                    Log.InactivePeerEvent(_logger, peerEvent.Peer.Endpoint, peerEvent.GetType().Name);
                    break;
            }
        }
    }

    private void HandleTick()
    {
        AnnounceIfDue();
        _swarm.FillOutboundSlots();
        foreach (var (_, peer) in _pieceManager.RemoveExpiredRequests())
            _swarm.Snub(peer);
        _swarm.DisconnectExpiredSnubs();
        _swarm.DisconnectIdlePeers();
        _swarm.RechokeIfDue(seeding: _pieceManager.HasAllPieces);
        AssertAvailability();
        _pieceManager.AssertPieceStates();
        foreach (var (peer, state) in _swarm.ActivePeers)
        {
            EvaluatePeer(peer, state);
            FillPeerPipeline(peer, state);
        }
    }

    [Conditional("DEBUG")]
    private void AssertAvailability()
    {
        var peers = _swarm.ActivePeers;
        for (var i = 0; i < _torrent.PieceCount; i++)
            Debug.Assert(_pieceManager.AvailabilityOf(i) == peers.Count(p => p.State.Has[i]),
                $"Availability of piece {i} does not match the bitfields of the active peers.");
    }

    private async Task HandlePeerEventAsync(PeerEvent peerEvent, PeerState state)
    {
        switch (peerEvent)
        {
            case PeerConnected c:
                if (!_swarm.TryAdmit(c.Peer, c.RemotePeerId))
                {
                    HandlePeerDisconnect(c.Peer, state);
                    return;
                }

                c.Peer.SendBitfield(_pieceManager.GetBitfield());
                break;
            case ChokeStateChanged c:
                state.PeerChoking = c.IsChoked;
                if (c.IsChoked)
                {
                    Log.Choked(_logger, c.Peer.Endpoint);
                    _pieceManager.ReleasePeerRequests(c.Peer);
                    _swarm.Unsnub(c.Peer);
                    break;
                }
                Log.Unchoked(_logger, c.Peer.Endpoint);
                EvaluatePeer(c.Peer, state);
                FillPeerPipeline(c.Peer, state);
                break;
            case BitfieldReceived b:
                _pieceManager.RemoveAvailability(state.Has);
                state.Has = b.BitField;
                _pieceManager.AddAvailability(b.BitField);
                EvaluatePeer(b.Peer, state);
                break;
            case HaveReceived h:
                if (!state.Has[h.PieceIndex])
                {
                    state.Has[h.PieceIndex] = true;
                    _pieceManager.AddAvailability(h.PieceIndex);
                }
                EvaluatePeer(h.Peer, state);
                break;
            case PeerDisconnected d:
                HandlePeerDisconnect(d.Peer, state);
                break;
            case BlockReceived b:
                state.BytesReceived += b.Data.Length;
                await HandleBlockReceived(b);
                FillPeerPipeline(b.Peer, state);
                break;
            case RequestReceived r:
                await _uploader.OnRequestAsync(r.Peer, state, r.Request);
                break;
            case CancelReceived c:
                _uploader.OnCancel(state, c.Request);
                break;
            case BlockSent s:
                _bytesUploaded += s.Length;
                _swarm.OnBlockExchanged(s.Peer);
                await _uploader.OnBlockSentAsync(s.Peer, state, s.Length);
                break;
            case InterestedStateChanged i:
                _swarm.OnPeerInterest(i.Peer, i.IsInterested);
                if (i.IsInterested)
                    Log.PeerInterested(_logger, i.Peer.Endpoint);
                else
                    Log.PeerNotInterested(_logger, i.Peer.Endpoint);
                break;
            default:
                Log.UnhandledEvent(_logger, peerEvent.Peer.Endpoint, peerEvent.GetType().Name);
                break;
        }
    }

    private void EvaluatePeer(PeerConnection peer, PeerState state) =>
        _swarm.SetInterest(peer, _pieceManager.IsMissingAnyOf(state.Has));

    private void FillPeerPipeline(PeerConnection peer, PeerState state)
    {
        if (state.PeerChoking || state.IsSnubbed)
            return;

        int maxPipelineSize = _options.MaxPipelineSize;

        while (_pieceManager.CountPendingRequests(peer) < maxPipelineSize)
        {
            if (_pieceManager.ReserveNextBlock(peer, state.Has) is not { } request) break;

            peer.RequestBlock(request.PieceIndex, request.Offset, request.Length);
            Log.BlockRequested(_logger, peer.Endpoint, request.PieceIndex, request.Offset, request.Length);
        }
    }

    private static partial class Log
    {
        [LoggerMessage(1001, LogLevel.Error, "The ticker crashed.")]
        public static partial void TickerCrashed(ILogger logger, Exception exception);

        [LoggerMessage(1002, LogLevel.Error, "The engine stopped because of an error.")]
        public static partial void EngineFailed(ILogger logger, Exception exception);

        [LoggerMessage(1003, LogLevel.Trace,
            "Block at offset {Offset} of piece {PieceIndex} ({Length} bytes) from peer {Endpoint}: {Outcome}.")]
        public static partial void BlockReceived(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset, int length, BlockOutcome outcome);

        [LoggerMessage(1004, LogLevel.Information, "Piece {PieceIndex} verified, writing it to disk.")]
        public static partial void PieceVerified(ILogger logger, int pieceIndex);

        [LoggerMessage(1005, LogLevel.Warning,
            "Piece {PieceIndex} failed the hash check and will be downloaded again.")]
        public static partial void PieceCorrupted(ILogger logger, int pieceIndex);

        [LoggerMessage(1006, LogLevel.Warning,
            "Peer {Endpoint} sent an invalid block (piece {PieceIndex}, offset {Offset}, {Length} bytes). Disconnecting.")]
        public static partial void InvalidBlock(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset, int length);

        [LoggerMessage(1007, LogLevel.Debug, "Ignoring {EventName} from inactive peer {Endpoint}.")]
        public static partial void InactivePeerEvent(ILogger logger, IPEndPoint endpoint, string eventName);

        [LoggerMessage(1008, LogLevel.Information, "Peer {Endpoint} choked us.")]
        public static partial void Choked(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(1009, LogLevel.Information, "Peer {Endpoint} unchoked us.")]
        public static partial void Unchoked(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(1010, LogLevel.Debug, "Peer {Endpoint} is interested in us.")]
        public static partial void PeerInterested(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(1011, LogLevel.Debug, "Peer {Endpoint} is no longer interested in us.")]
        public static partial void PeerNotInterested(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(1012, LogLevel.Warning, "Unhandled {EventName} from peer {Endpoint}.")]
        public static partial void UnhandledEvent(ILogger logger, IPEndPoint endpoint, string eventName);

        [LoggerMessage(1013, LogLevel.Trace,
            "Requesting the block at offset {Offset} of piece {PieceIndex} ({Length} bytes) from peer {Endpoint}.")]
        public static partial void BlockRequested(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset, int length);

        [LoggerMessage(1014, LogLevel.Information, "Download complete: all {PieceCount} pieces are written to {Path}.")]
        public static partial void DownloadComplete(ILogger logger, int pieceCount, string path);

        [LoggerMessage(1015, LogLevel.Information, "The engine has stopped: {State}.")]
        public static partial void EngineStopped(ILogger logger, TorrentState state);

        [LoggerMessage(1016, LogLevel.Debug,
            "Discarding the block at offset {Offset} of piece {PieceIndex} from peer {Endpoint}: we are not waiting for it.")]
        public static partial void UnrequestedBlock(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset);

        [LoggerMessage(1017, LogLevel.Warning,
            "Could not listen for peers on port {Port} ({Reason}): peers will not be able to connect to us.")]
        public static partial void ListenFailed(ILogger logger, int port, string reason);

        [LoggerMessage(1018, LogLevel.Information, "Found {Count} of {PieceCount} pieces already in {Path}.")]
        public static partial void PiecesRestored(ILogger logger, int count, int pieceCount, string path);

        [LoggerMessage(1019, LogLevel.Information,
            "The tracker answered our {Announce} announce with {PeerCount} peers and an interval of {Interval}.")]
        public static partial void Announced(ILogger logger, string announce, int peerCount, TimeSpan interval);

        [LoggerMessage(1020, LogLevel.Warning, "Our {Announce} announce failed ({Reason}): retrying in {RetryInterval}.")]
        public static partial void AnnounceFailed(ILogger logger, string announce, string reason, TimeSpan retryInterval);

        [LoggerMessage(1021, LogLevel.Information, "The tracker knows we have stopped.")]
        public static partial void StoppedAnnounced(ILogger logger);

        [LoggerMessage(1022, LogLevel.Warning,
            "Could not tell the tracker that we have stopped ({Reason}): it may give out our address for a while.")]
        public static partial void StoppedAnnounceFailed(ILogger logger, string reason);

        [LoggerMessage(1023, LogLevel.Warning, "Peer {Endpoint} sent wrong data for piece {PieceIndex}.")]
        public static partial void WrongData(ILogger logger, IPEndPoint endpoint, int pieceIndex);
    }
}
