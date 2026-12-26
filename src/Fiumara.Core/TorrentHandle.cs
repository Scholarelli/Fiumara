using System.Buffers;
using System.Diagnostics;
using System.Net;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;
using Fiumara.Core.Events;
using Fiumara.Core.Protocol;
using Fiumara.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

// One torrent of a session, which starts it and stops it: the host only watches how it goes. All its state belongs to
// its event loop, and everyone else, the session's listener included, only posts events to it.
public partial class TorrentHandle
{
    private readonly Channel<EngineEvent> _eventChannel = Channel.CreateUnbounded<EngineEvent>();
    private readonly PieceManager _pieceManager;

    private readonly TrackerClient _trackerClient;
    // One for each info hash: to the trackers, a hybrid is two torrents
    private readonly IReadOnlyList<(byte[] InfoHash, Announcer Announcer)> _announcers;

    // Since the started announce, what the tracker hears: verified pieces only, and the blocks we sent
    private long _bytesDownloaded;
    private long _bytesUploaded;

    private readonly TorrentInfo _torrent;
    private readonly PieceStorage _storage;
    private readonly DiskWorker _disk;
    private readonly Uploader _uploader;
    private Task? _ticker;

    private readonly PeerSwarm _swarm;
    private readonly Action _onPeerInterested;
    private readonly int _listenPort;
    private readonly ILogger<TorrentHandle> _logger;
    private readonly FiumaraOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly CancellationTokenSource _stopping = new();
    private Task? _eventLoop;
    private volatile TorrentState _state = TorrentState.NotStarted;
    private volatile bool _closing;

    public TorrentState State => _state;

    internal IReadOnlyList<string> InfoHashes { get; }
    internal byte[]? InfoHashV2 { get; }
    internal string DownloadPath { get; }
    internal IReadOnlyList<StoredFile> Files { get; }

    // Where the session reaches the loop: the listener with the peers that call for this torrent, and the choker. Null
    // when the loop is not running: nobody would answer during the check, nor while the rest closes.
    internal ChannelWriter<EngineEvent>? Arrivals =>
        _state == TorrentState.Running && !_closing ? _eventChannel.Writer : null;

    public Task Completion => _eventLoop
                              ?? throw new InvalidOperationException("TorrentHandle has not been started.");

    internal TorrentHandle(TorrentInfo torrent, string downloadPath, string peerId, int listenPort,
        Action onPeerInterested, FiumaraOptions options, ILoggerFactory loggers, TimeProvider timeProvider)
    {
        _onPeerInterested = onPeerInterested;
        _torrent = torrent;
        InfoHashes = [.. torrent.InfoHashes.Select(Convert.ToHexString)];
        InfoHashV2 = torrent.InfoHashV2?.ToArray();
        DownloadPath = downloadPath;
        Files = StoredFile.Place(torrent, downloadPath);
        _listenPort = listenPort;
        _options = options;
        _logger = loggers.CreateLogger<TorrentHandle>();
        _timeProvider = timeProvider;

        _swarm = new PeerSwarm(_torrent, peerId, _eventChannel.Writer, _options, loggers, _timeProvider);

        _trackerClient = new TrackerClient(peerId);
        _announcers = [.. _torrent.InfoHashes.Select(infoHash =>
            (infoHash, new Announcer(_torrent.AnnounceList, _options.TrackerRetryInterval, _timeProvider)))];

        _pieceManager = new PieceManager(_torrent, new RequestsRegister(_options.RequestTimeout, _timeProvider),
            _options.MaxBytesBeingWritten);
        _storage = new PieceStorage(Files, _torrent.PieceLength);
        _disk = new DiskWorker(_storage, _eventChannel.Writer);
        _uploader = new Uploader(_pieceManager, _disk, loggers.CreateLogger<Uploader>());
    }


    // Returns at once: checking the file on disk can take minutes, and it is the first thing the loop does. So the
    // torrent can be stopped during the check too, and an error there ends it like any other, through Completion.
    internal void Start()
    {
        if (_state != TorrentState.NotStarted)
            throw new InvalidOperationException("TorrentHandle can be started only once.");

        _state = TorrentState.Checking;
        _eventLoop = Task.Run(RunEventLoopAsync);
    }

    // Enough to keep up with a fast disk. Each one holds a piece in memory.
    private const int CheckWorkers = 4;

    // What an earlier run left on disk counts as ours once its hash matches: we neither download it again nor report it
    // as left
    private async Task RestorePiecesAsync(CancellationToken stopping)
    {
        var onDisk = _storage.PiecesOnDisk().ToArray();
        var intact = new bool[_torrent.PieceCount];

        // The workers only read and hash: what we have changes below, from the loop as always
        var workers = new ParallelOptions { MaxDegreeOfParallelism = CheckWorkers, CancellationToken = stopping };
        using var reading = new SemaphoreSlim(1);
        await Parallel.ForEachAsync(onDisk, workers, async (i, cancellation) =>
        {
            var piece = _pieceManager.GetPiece(i);
            using var buffer = MemoryPool<byte>.Shared.Rent((int)piece.Size);
            var data = buffer.Memory[..(int)piece.Size];

            // One read at a time, because the storage is not made for more
            await reading.WaitAsync(cancellation);
            try { await _storage.ReadBlockAsync(i, 0, data, cancellation); }
            finally { reading.Release(); }

            intact[i] = piece.Matches(data.Span);
        });

        foreach (var i in onDisk)
            if (intact[i])
                _pieceManager.Restore(i);

        if (onDisk.Length > 0)
            Log.PiecesRestored(_logger, intact.Count(found => found), _torrent.PieceCount, DownloadPath);
    }

    internal async Task StopAsync()
    {
        if (_eventLoop is null)
            return;

        // During the check nobody reads the events yet: only the token can end it
        await _stopping.CancelAsync();
        _eventChannel.Writer.TryWrite(new StopRequested());
        await _eventLoop.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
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
            _storage.CreateEmptyFiles();
            // From here on the files are the worker's
            _disk.Start();

            // Before the first announce: a peer that finds us through the tracker must find us ready to take its call
            _state = TorrentState.Running;
            _lastTick = _timeProvider.GetTimestamp();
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
        _closing = true;
        await _stopping.CancelAsync();
        if (_ticker is not null)
            await _ticker;
        _swarm.DisconnectAll();
        await _disk.StopAsync();
        // From here on a listener that was handing over a peer cannot do it any more, and closes it itself
        _eventChannel.Writer.TryComplete();
        DrainEvents();
        // The numbers are final as soon as the loop stops, but the peers go first: nothing serves them any more, and they
        // should not wait on the tracker
        await Task.WhenAll(_announcers.SelectMany(a =>
            a.Announcer.TrackersThatKnowUs.Select(tracker => AnnounceStoppedAsync(tracker, a.InfoHash))));
        _storage.Dispose();
    }

    // So that the tracker stops handing out our address. One attempt only, and a short one: when it fails, the tracker
    // forgets us anyway after a while.
    private async Task AnnounceStoppedAsync(Uri tracker, byte[] infoHash)
    {
        using var timeout = new CancellationTokenSource(_options.TrackerStoppedTimeout);
        try
        {
            await _trackerClient.AnnounceAsync(CreateAnnounce(tracker, infoHash, AnnounceEvent.Stopped), timeout.Token);
            Log.StoppedAnnounced(_logger, Describe(tracker));
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested)
        {
            Log.StoppedAnnounceFailed(_logger, Describe(tracker), $"no answer within {_options.TrackerStoppedTimeout}");
        }
        catch (Exception e)
        {
            Log.StoppedAnnounceFailed(_logger, Describe(tracker), e.Message);
        }
    }

    // What came once the loop had ended: peers whose sockets nobody else holds, and the last pieces written
    private void DrainEvents()
    {
        while (_eventChannel.Reader.TryRead(out var engineEvent))
            switch (engineEvent)
            {
                case PeerArrived arrived:
                    arrived.Client.Dispose();
                    break;
                case PieceWritten written:
                    CountPiece(written.PieceIndex);
                    break;
                case DiskFailed failed:
                    Log.LastWritesFailed(_logger, failed.Error);
                    break;
                case PeersWanted wanted:
                    wanted.Answer.TrySetResult([]);
                    break;
            }
    }

    private void AnnounceIfDue()
    {
        foreach (var (infoHash, announcer) in _announcers)
            if (announcer.TryBegin() is { } due)
                _ = AnnounceAsync(CreateAnnounce(due.Tracker, infoHash, due.Event));
    }

    private Announcer AnnouncerOf(AnnounceRequest request) =>
        _announcers.Single(a => a.InfoHash == request.InfoHash).Announcer;

    private AnnounceRequest CreateAnnounce(Uri tracker, byte[] infoHash, AnnounceEvent announceEvent) =>
        new(tracker, infoHash, announceEvent, _listenPort, _bytesUploaded, _bytesDownloaded, _pieceManager.BytesLeft);

    // Outside the loop, like every wait on the network: the answer comes back as an event
    private async Task AnnounceAsync(AnnounceRequest request)
    {
        try
        {
            var response = await _trackerClient.AnnounceAsync(request, _stopping.Token);
            _eventChannel.Writer.TryWrite(new TrackerAnswered(request, response));
        }
        catch (Exception) when (_stopping.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            _eventChannel.Writer.TryWrite(new AnnounceFailed(request, e.Message));
        }
    }

    private void OnTrackerAnswered(TrackerAnswered answered)
    {
        AnnouncerOf(answered.Request).OnAnswered(answered.Response.Interval);
        Log.Announced(_logger, Describe(answered.Request.Tracker), Describe(answered.Request.Event),
            answered.Response.Peers.Count, answered.Response.Interval);
        foreach (var endpoint in answered.Response.Peers)
            _swarm.AddEndpoint(endpoint, answered.Request.InfoHash);
        _swarm.FillOutboundSlots();
        // Completed may be waiting for this answer
        AnnounceIfDue();
    }

    private void OnAnnounceFailed(AnnounceFailed failed)
    {
        var announcer = AnnouncerOf(failed.Request);
        announcer.OnFailed();
        Log.AnnounceFailed(_logger, Describe(failed.Request.Event), Describe(failed.Request.Tracker), failed.Reason);
        if (announcer.AllFailed)
            Log.NoTrackerAnswered(_logger, _options.TrackerRetryInterval);
        AnnounceIfDue();
    }

    // Without the path: a private tracker puts the user's secret key there
    private static string Describe(Uri tracker) => $"{tracker.Scheme}://{tracker.Authority}";

    private static string Describe(AnnounceEvent announceEvent) =>
        announceEvent is AnnounceEvent.None ? "regular" : announceEvent.ToString().ToLowerInvariant();

    private void HandlePeerDisconnect(PeerConnection deadPeer, PeerState state)
    {
        _pieceManager.ReleasePeerRequests(deadPeer);
        _pieceManager.RemoveAvailability(state.Has);
        _swarm.OnPeerDisconnected(deadPeer);
    }

    private void HandleBlockReceived(BlockReceived b)
    {
        var outcome = _pieceManager.OnBlockReceived(b.Peer, b.PieceIndex, b.Offset, b.Block.Memory.Span[..b.Length]);
        // Only the answer to one of our requests shows that the peer is serving us
        if (outcome is not (BlockOutcome.Rejected or BlockOutcome.Unrequested))
        {
            _swarm.Unsnub(b.Peer);
            _swarm.OnBlockExchanged(b.Peer);
        }
        Log.BlockReceived(_logger, b.Peer.Endpoint, b.PieceIndex, b.Offset, b.Length, outcome);

        // The sooner they leave, the fewer blocks arrive twice
        var cancels = _pieceManager.TakeCancels();
        foreach (var (peer, request) in cancels)
        {
            peer.CancelBlock(request.PieceIndex, request.Offset, request.Length);
            Log.RequestCancelled(_logger, peer.Endpoint, request.PieceIndex, request.Offset);
        }

        switch (outcome)
        {
            case BlockOutcome.PieceVerified:
                var piece = _pieceManager.GetPiece(b.PieceIndex);
                Log.PieceVerified(_logger, piece.Index);
                _disk.WritePiece(piece.Index, piece.Data);
                break;
            case BlockOutcome.PieceCorrupted:
                Log.PieceCorrupted(_logger, b.PieceIndex);
                break;
            case BlockOutcome.Rejected:
                Log.InvalidBlock(_logger, b.Peer.Endpoint, b.PieceIndex, b.Offset, b.Length);
                b.Peer.Disconnect(DisconnectReason.Misbehaved);
                break;
            // Not necessarily hostile: a peer that choked us may still answer, and when two peers were asked for a block
            // the slower answer arrives after the block is complete
            case BlockOutcome.Unrequested:
                Log.UnrequestedBlock(_logger, b.Peer.Endpoint, b.PieceIndex, b.Offset);
                break;
        }

        BanLiars(b.PieceIndex);

        // Their pipelines have room again
        foreach (var (peer, _) in cancels)
            if (_swarm.TryGetState(peer, out var state))
                FillPeerPipeline(peer, state);
    }

    // Only now is the piece ours: the peers may ask for it, and it is read back from the disk
    private void OnPieceWritten(int pieceIndex)
    {
        var diskWasBehind = _pieceManager.DiskIsBehind;
        CountPiece(pieceIndex);
        _swarm.BroadcastHave(pieceIndex);

        // In the meantime the peers had nothing to send us
        if (diskWasBehind && !_pieceManager.DiskIsBehind)
            foreach (var (peer, state) in _swarm.ActivePeers)
                FillPeerPipeline(peer, state);

        if (!_pieceManager.HasAllPieces)
            return;

        Log.DownloadComplete(_logger, _torrent.PieceCount, DownloadPath);
        foreach (var (_, announcer) in _announcers)
            announcer.OnDownloadCompleted();
        AnnounceIfDue();
    }

    private void CountPiece(int pieceIndex)
    {
        _pieceManager.OnPieceWritten(pieceIndex);
        _bytesDownloaded += _pieceManager.GetPiece(pieceIndex).Size;
    }

    private void BanLiars(int pieceIndex)
    {
        foreach (var liar in _pieceManager.TakeLiars())
        {
            Log.WrongData(_logger, liar.Endpoint, pieceIndex);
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
                case DiskFailed failed:
                    ExceptionDispatchInfo.Throw(failed.Error);
                    break;
                case PieceWritten written:
                    OnPieceWritten(written.PieceIndex);
                    break;
                case Tick:
                    HandleTick();
                    break;
                case PeerArrived arrived:
                    _swarm.AcceptInbound(
                        arrived.Client, arrived.Endpoint, arrived.RemotePeerId, arrived.InfoHash,
                        arrived.KnowsExtensions);
                    break;
                case PeersWanted wanted:
                    wanted.Answer.TrySetResult(_swarm.GetCandidates(downloading: !_pieceManager.HasAllPieces));
                    if (wanted.ForRound)
                        _swarm.StartCountingAgain();
                    break;
                case SlotsGiven given:
                    _swarm.Apply(given.Decision);
                    break;
                case TrackerAnswered answered:
                    OnTrackerAnswered(answered);
                    break;
                case AnnounceFailed failed:
                    OnAnnounceFailed(failed);
                    break;
                case PeerEvent peerEvent when _swarm.TryGetState(peerEvent.Peer, out var state):
                    HandlePeerEvent(peerEvent, state);
                    break;
                case PeerEvent peerEvent:
                    Log.InactivePeerEvent(_logger, peerEvent.Peer.Endpoint, peerEvent.GetType().Name);
                    (peerEvent as BlockRead)?.Block.Dispose();
                    break;
            }

            // Stored or refused, nobody needs the block any more
            (engineEvent as BlockReceived)?.Block.Dispose();
        }
    }

    private long _lastTick;

    private void HandleTick()
    {
        AnnounceIfDue();
        _swarm.FillOutboundSlots();
        foreach (var (_, peer) in _pieceManager.RemoveExpiredRequests())
            _swarm.Snub(peer);
        _swarm.DisconnectExpiredSnubs();
        _swarm.DisconnectIdlePeers();
        AssertAvailability();
        _pieceManager.AssertPieceStates();
        var sinceLastTick = _timeProvider.GetElapsedTime(_lastTick);
        _lastTick = _timeProvider.GetTimestamp();
        foreach (var (peer, state) in _swarm.ActivePeers)
        {
            state.MeasureSpeed(sinceLastTick);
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

    private void HandlePeerEvent(PeerEvent peerEvent, PeerState state)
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
                if (c.Peer.KnowsExtensions)
                    c.Peer.SendExtendedHandshake(DescribeOurselves(state));
                break;
            case ExtendedHandshakeReceived h:
                state.Update(h.Handshake);
                Log.PeerIntroduced(_logger, h.Peer.Endpoint, state.Client ?? "unknown",
                    string.Join(", ", state.Extensions.Keys));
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
                state.BytesReceived += b.Length;
                HandleBlockReceived(b);
                FillPeerPipeline(b.Peer, state);
                break;
            case RequestReceived r:
                _uploader.OnRequest(r.Peer, state, r.Request);
                break;
            case CancelReceived c:
                _uploader.OnCancel(state, c.Request);
                break;
            case BlockSent s:
                _bytesUploaded += s.Length;
                _swarm.OnBlockExchanged(s.Peer);
                _uploader.OnBlockSent(s.Peer, state, s.Length);
                break;
            case BlockRead r:
                _uploader.OnBlockRead(r.Peer, state, r.Request, r.Block);
                break;
            case HashesRequested h:
                _uploader.OnHashRequest(h.Peer, state, h.Request);
                break;
            case HashesRead r:
                _uploader.OnHashesRead(r.Peer, r.Request, r.Hashes);
                break;
            case HashesSent s:
                _uploader.OnMessageSent(s.Peer, state);
                break;
            case HashesReceived h:
                if (_pieceManager.OnHashesReceived(h.Peer, h.Request, h.Hashes) is { } piece)
                {
                    Log.HashesReceived(_logger, h.Peer.Endpoint, piece.Index);
                    BanLiars(piece.Index);
                }
                break;
            case HashesRefused h:
                Log.HashesRefused(_logger, h.Peer.Endpoint);
                state.RefusesHashes = true;
                _pieceManager.ReleaseHashes(h.Peer);
                break;
            case InterestedStateChanged i:
                if (_swarm.OnPeerInterest(i.Peer, i.IsInterested))
                    _onPeerInterested();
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

    private ExtendedHandshake DescribeOurselves(PeerState state) => new()
    {
        Client = Session.ClientName,
        MaxRequests = Uploader.AnnouncedRequests,
        // A peer that called us knows the port already
        ListenPort = state.IsInbound ? null : _listenPort
    };

    private void EvaluatePeer(PeerConnection peer, PeerState state) =>
        _swarm.SetInterest(peer, _pieceManager.IsMissingAnyOf(state.Has));

    private void FillPeerPipeline(PeerConnection peer, PeerState state)
    {
        if (state.PeerChoking || state.IsSnubbed)
            return;

        while (_pieceManager.CountPendingRequests(peer) < PipelineSize(state))
        {
            if (_pieceManager.ReserveNextBlock(peer, state.Has) is not { } request) break;

            peer.RequestBlock(request.PieceIndex, request.Offset, request.Length);
            Log.BlockRequested(_logger, peer.Endpoint, request.PieceIndex, request.Offset, request.Length);
            if (state.RefusesHashes || !peer.SpeaksVersion2) continue;
            foreach (var hashes in _pieceManager.ReserveHashes(peer, request.PieceIndex))
                peer.RequestHashes(hashes);
        }
    }

    // About one second of blocks. Asking for more makes the peer send faster, so this grows until it gives all it can.
    // In the endgame only the minimum: what we lack is on its way from other peers, and most of it would arrive twice.
    // Never more than the peer keeps in line.
    private int PipelineSize(PeerState state) => Math.Min(state.MaxRequests, _pieceManager.InEndgame
        ? _options.MinPipelineSize
        : Math.Clamp((int)state.BlocksPerSecond, _options.MinPipelineSize, _options.MaxPipelineSize));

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

        [LoggerMessage(1018, LogLevel.Information, "Found {Count} of {PieceCount} pieces already in {Path}.")]
        public static partial void PiecesRestored(ILogger logger, int count, int pieceCount, string path);

        [LoggerMessage(1019, LogLevel.Information,
            "{Tracker} answered our {Announce} announce with {PeerCount} peers and an interval of {Interval}.")]
        public static partial void Announced(ILogger logger, string tracker, string announce, int peerCount,
            TimeSpan interval);

        [LoggerMessage(1020, LogLevel.Warning, "Our {Announce} announce to {Tracker} failed: {Reason}")]
        public static partial void AnnounceFailed(ILogger logger, string announce, string tracker, string reason);

        [LoggerMessage(1021, LogLevel.Information, "{Tracker} knows we have stopped.")]
        public static partial void StoppedAnnounced(ILogger logger, string tracker);

        [LoggerMessage(1022, LogLevel.Warning,
            "Could not tell {Tracker} that we have stopped ({Reason}): it may give out our address for a while.")]
        public static partial void StoppedAnnounceFailed(ILogger logger, string tracker, string reason);

        [LoggerMessage(1023, LogLevel.Warning, "Peer {Endpoint} sent wrong data for piece {PieceIndex}.")]
        public static partial void WrongData(ILogger logger, IPEndPoint endpoint, int pieceIndex);

        [LoggerMessage(1024, LogLevel.Warning, "No tracker answered: asking them again in {RetryInterval}.")]
        public static partial void NoTrackerAnswered(ILogger logger, TimeSpan retryInterval);

        [LoggerMessage(1025, LogLevel.Trace,
            "Cancelling the request to peer {Endpoint} for offset {Offset} of piece {PieceIndex}: another peer sent it.")]
        public static partial void RequestCancelled(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset);

        [LoggerMessage(1026, LogLevel.Trace, "Peer {Endpoint} gave us the hashes of the blocks of piece {PieceIndex}.")]
        public static partial void HashesReceived(ILogger logger, IPEndPoint endpoint, int pieceIndex);

        [LoggerMessage(1027, LogLevel.Debug, "Peer {Endpoint} runs {Client}, with these extensions: [{Extensions}].")]
        public static partial void PeerIntroduced(ILogger logger, IPEndPoint endpoint, string client, string extensions);

        [LoggerMessage(1028, LogLevel.Debug, "Peer {Endpoint} refuses to give us hashes: we stop asking it.")]
        public static partial void HashesRefused(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(1029, LogLevel.Error, "The disk failed while we were stopping: the last pieces may be missing.")]
        public static partial void LastWritesFailed(ILogger logger, Exception exception);
    }
}
