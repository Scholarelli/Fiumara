using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Fiumara.Core.Events;
using Fiumara.Core.Protocol;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

internal sealed class PeerState(int pieceCount)
{
    public bool PeerChoking { get; set; } = true; // il peer ci sta chokando
    public bool PeerInterested { get; set; } // il peer è interessato a noi
    public bool AmInterested { get; set; } // noi siamo interessati al peer
    public bool AmChoking { get; set; } = true;
    // When we last unchoked the peer: null if we never have
    public long? UnchokedAt { get; set; }
    // While we seed, the peers take turns in the order they started waiting: when they became interested or we choked
    // them, whichever came last
    public long WaitingSince { get; set; }
    public long BytesReceived { get; set; }
    public long BytesReceivedAtRechoke { get; set; }

    // How fast the peer sends us blocks, measured at every tick
    public double BlocksPerSecond { get; private set; }
    private long _bytesReceivedAtMeasure;
    private TimeSpan _sinceMeasure;

    public long BytesSent { get; set; }
    public List<BlockRequest> IncomingRequests { get; } = [];
    public Queue<HashRequest> IncomingHashRequests { get; } = [];
    // Asked to the disk, and still wanted by the peer
    public HashSet<BlockRequest> BeingRead { get; } = [];
    // Blocks and hashes, from the moment we ask the disk for them until the peer has them
    public int MessagesInFlight { get; set; }
    // It refused to give us hashes once: we do not ask it again
    public bool RefusesHashes { get; set; }
    public bool[] Has { get; set; } = new bool[pieceCount];
    public byte[]? RemotePeerId { get; set; }
    public long? SnubbedSince { get; set; }
    public bool IsSnubbed => SnubbedSince.HasValue;

    // Since the last block either way, or since the peer was admitted
    public long IdleSince { get; set; }
    public bool IsAdmitted => RemotePeerId is not null;

    // Who opened the connection: it cannot be told afterwards, and each direction has its own limit
    public bool IsInbound { get; init; }

    public void MeasureSpeed(TimeSpan sinceLastTick)
    {
        _sinceMeasure += sinceLastTick;
        // Two ticks can come together after a busy moment: too short a time to measure anything
        if (_sinceMeasure < TimeSpan.FromMilliseconds(20)) return;

        var latest = (BytesReceived - _bytesReceivedAtMeasure) / _sinceMeasure.TotalSeconds / Piece.BlockSize;
        // Halfway between the old value and the new one, because blocks arrive in bursts
        BlocksPerSecond = (BlocksPerSecond + latest) / 2;
        (_bytesReceivedAtMeasure, _sinceMeasure) = (BytesReceived, TimeSpan.Zero);
    }

    // What the peer told us in its extended handshakes
    private const int MaxExtensions = 100;
    private readonly Dictionary<string, byte> _extensions = [];
    public IReadOnlyDictionary<string, byte> Extensions => _extensions;
    public string? Client { get; private set; }
    public int MaxRequests { get; private set; } = int.MaxValue;

    // A peer may send more than one, each with only what changed
    public void Update(ExtendedHandshake handshake)
    {
        foreach (var (name, id) in handshake.Extensions)
            if (id == 0)
                _extensions.Remove(name);
            else if (_extensions.Count < MaxExtensions || _extensions.ContainsKey(name))
                _extensions[name] = id;

        Client = handshake.Client ?? Client;
        // At least one, or we would never ask it for anything
        MaxRequests = Math.Max(1, handshake.MaxRequests ?? MaxRequests);
    }
}

internal sealed record ActivePeer(PeerConnection Connection, PeerState State);

internal partial class PeerSwarm
{
    private readonly string _peerId;
    private readonly byte[] _peerIdBytes;
    private readonly PeerList _peerList;
    private readonly Dictionary<PeerConnection, PeerState> _activePeers = new(ReferenceEqualityComparer.Instance);
    private readonly ISwarmOptions _options;
    private readonly ChannelWriter<EngineEvent> _eventChannel;
    private readonly byte[] _infoHash;
    private readonly byte[]? _infoHashV2;
    // The addresses that a tracker gave us for the info hash of version 2
    private readonly HashSet<IPEndPoint> _version2Peers = [];
    private readonly int _pieceCount;
    private readonly ILoggerFactory _loggers;
    private readonly ILogger<PeerSwarm> _logger;
    private readonly TimeProvider _timeProvider;
    private long? _lastRechoke;
    private long? _lastOptimisticRotation;
    private PeerConnection? _optimistic;


    internal PeerSwarm(TorrentInfo torrent, string peerId, ChannelWriter<EngineEvent> events, ISwarmOptions options,
        ILoggerFactory loggers, TimeProvider timeProvider)
    {
        _peerId = peerId;
        _peerIdBytes = Encoding.ASCII.GetBytes(peerId);
        _options = options;
        _loggers = loggers;
        _logger = loggers.CreateLogger<PeerSwarm>();
        _eventChannel = events;
        _infoHash = [.. torrent.InfoHash];
        _infoHashV2 = torrent.InfoHashV2?.ToArray();
        _pieceCount = torrent.PieceCount;
        _timeProvider = timeProvider;
        _peerList = new PeerList(timeProvider);
    }

    public IReadOnlyCollection<ActivePeer> ActivePeers =>
        _activePeers.Select(peer => new ActivePeer(peer.Key, peer.Value)).ToList();
    public int ActivePeerCount => _activePeers.Count;

    public bool TryGetState(PeerConnection peer, [NotNullWhen(true)] out PeerState? state) =>
        _activePeers.TryGetValue(peer, out state);

    private void RemovePeer(PeerConnection connection)
    {
        if (_activePeers.Remove(connection))
            Log.PeerRemoved(_logger, connection.Endpoint);
        else
            Log.PeerNotFound(_logger, connection.Endpoint);
    }

    public void AddEndpoint(IPEndPoint endpoint, IReadOnlyList<byte> infoHash)
    {
        if (_infoHashV2 is not null && infoHash.SequenceEqual(_infoHashV2))
            _version2Peers.Add(endpoint);
        _peerList.Add(endpoint);
    }

    private PeerConnection CreateConnection(IPEndPoint endpoint, byte[] infoHash) =>
        new(endpoint, infoHash, _peerId, _eventChannel, _pieceCount, _options.PeerTimeout,
            _loggers.CreateLogger<PeerConnection>(), _infoHashV2);

    private int OutboundCount => _activePeers.Values.Count(state => !state.IsInbound);
    private int InboundCount => _activePeers.Values.Count(state => state.IsInbound);

    // The count comes from the peers we have instead of being kept up to date at every connect and disconnect: a peer
    // that leaves frees a slot only in its own direction, so one that had connected to us makes us call nobody.
    // The loop also fills the slots at every tick: a peer that left becomes callable again only with time.
    public void FillOutboundSlots()
    {
        while (OutboundCount < _options.MaxOutboundPeers && _peerList.TakeNext() is { } endpoint)
        {
            var peer = CreateConnection(endpoint, _version2Peers.Contains(endpoint) ? _infoHashV2! : _infoHash);
            _activePeers.Add(peer, new PeerState(_pieceCount));

            _ = SafeConnectAsync(peer, endpoint);
        }
    }

    // A peer that connected to us, past the handshakes. Past our limit it is refused; otherwise it joins the swarm like
    // the peers we call, and like them it is admitted or refused on its peer id once its PeerConnected comes back
    public void AcceptInbound(
        TcpClient client, IPEndPoint endpoint, byte[] remotePeerId, byte[] infoHash, bool knowsExtensions)
    {
        if (_peerList.RefusesCallsFrom(endpoint.Address))
        {
            Log.BannedCaller(_logger, endpoint);
            client.Dispose();
            return;
        }

        if (InboundCount >= _options.MaxInboundPeers)
        {
            Log.InboundLimitReached(_logger, endpoint, _options.MaxInboundPeers);
            client.Dispose();
            return;
        }

        var peer = CreateConnection(endpoint, infoHash);
        _activePeers.Add(peer, new PeerState(_pieceCount) { IsInbound = true });
        peer.StartInbound(client, remotePeerId, knowsExtensions);
    }

    private async Task SafeConnectAsync(PeerConnection peer, IPEndPoint endpoint)
    {
        try
        {
            await peer.ConnectAsync(_options.ConnectTimeout, _options.HandshakeTimeout);
        }
        catch (Exception ex)
        {
            Log.ConnectFailed(_logger, endpoint, ex.Message);
            peer.Disconnect(DisconnectReason.Unreachable);

            // Let the handle clean up the dead peer and optionally spawn a replacement
            _eventChannel.TryWrite(new PeerDisconnected(peer));
        }
    }

    public void Snub(PeerConnection peer)
    {
        if (!TryGetState(peer, out var state) || state.IsSnubbed)
            return;

        state.SnubbedSince = _timeProvider.GetTimestamp();
        Log.PeerSnubbed(_logger, peer.Endpoint);
    }

    public void Unsnub(PeerConnection peer)
    {
        if (!TryGetState(peer, out var state) || !state.IsSnubbed)
            return;

        state.SnubbedSince = null;
        Log.PeerUnsnubbed(_logger, peer.Endpoint);
    }

    public void DisconnectExpiredSnubs()
    {
        var now = _timeProvider.GetTimestamp();
        foreach (var (peer, state) in _activePeers)
        {
            if (state.SnubbedSince is not { } since
                || _timeProvider.GetElapsedTime(since, now) <= _options.SnubTimeout)
                continue;

            Log.SnubTimedOut(_logger, peer.Endpoint, _options.SnubTimeout);
            peer.Disconnect(DisconnectReason.Snubbing);
        }
    }

    // A block that answered one of our requests, or one we sent: the connection is of use to one side at least
    public void OnBlockExchanged(PeerConnection peer)
    {
        if (TryGetState(peer, out var state))
            state.IdleSince = _timeProvider.GetTimestamp();
    }

    // A choke that never ends, two peers that choke each other, two peers with nothing to trade: whatever the cause, the
    // slot can do better with another peer
    public void DisconnectIdlePeers()
    {
        var now = _timeProvider.GetTimestamp();
        foreach (var (peer, state) in _activePeers)
        {
            // It is in line for one of our slots, and has nothing we want: its time starts when it gets the slot
            if (state is { PeerInterested: true, AmChoking: true, AmInterested: false })
                state.IdleSince = now;

            if (!state.IsAdmitted || _timeProvider.GetElapsedTime(state.IdleSince, now) <= _options.IdleTimeout)
                continue;

            Log.IdleTimedOut(_logger, peer.Endpoint, _options.IdleTimeout);
            peer.Disconnect(DisconnectReason.Idle);
        }
    }

    // A peer refused is disconnected here, so that it carries the reason like every other peer that leaves
    public bool TryAdmit(PeerConnection peer, byte[] remotePeerId)
    {
        if (!TryGetState(peer, out var state))
            return false;

        if (remotePeerId.AsSpan().SequenceEqual(_peerIdBytes))
        {
            Log.SelfConnection(_logger, peer.Endpoint);
            peer.Disconnect(DisconnectReason.Self);
            return false;
        }

        if (_activePeers.Values.Any(other => other.RemotePeerId is { } id && id.AsSpan().SequenceEqual(remotePeerId)))
        {
            Log.DuplicatePeerId(_logger, peer.Endpoint);
            peer.Disconnect(DisconnectReason.DuplicatePeerId);
            return false;
        }

        state.RemotePeerId = remotePeerId;
        state.IdleSince = _timeProvider.GetTimestamp();
        return true;
    }

    public void DisconnectAll()
    {
        foreach (var peer in _activePeers.Keys)
            peer.Dispose();
        Log.AllPeersClosed(_logger, _activePeers.Count);
        _activePeers.Clear();
    }

    public void OnPeerDisconnected(PeerConnection peer)
    {
        peer.Dispose();
        // Only the peers we called are in the list: one that called us did so from a port of its own, and the one it
        // listens on is not known
        if (TryGetState(peer, out var state) && !state.IsInbound)
            RememberWhyItLeft(peer);
        RemovePeer(peer);
        FillOutboundSlots();
    }

    // A peer that sent wrong data. We may find out only once it has left, and then closing the connection does nothing:
    // the ban is what keeps it away.
    public void Ban(PeerConnection peer)
    {
        if (_peerList.Ban(peer.Endpoint))
            Log.PeerBanned(_logger, peer.Endpoint, peer.Endpoint.Address);
        peer.Disconnect(DisconnectReason.SentWrongData);
    }

    // The reason is read here, not carried by the PeerDisconnected event: a peer may close the connection right after
    // sending what gets it dropped, and then our verdict comes after its event was sent
    private void RememberWhyItLeft(PeerConnection peer)
    {
        var reason = peer.DisconnectReason;
        if (_peerList.OnDisconnected(peer.Endpoint, reason) is { } pause)
            Log.CallAgainLater(_logger, peer.Endpoint, reason, pause);
        else
            Log.NoMoreCalls(_logger, peer.Endpoint, reason);
    }

    public void BroadcastHave(int pieceIndex)
    {
        var sent = 0;
        foreach (var (peer, state) in _activePeers)
        {
            if (state.Has[pieceIndex] || !state.IsAdmitted) continue;
            peer.SendHave(pieceIndex);
            sent++;
        }

        Log.HaveBroadcast(_logger, pieceIndex, sent);
    }

    public void SetInterest(PeerConnection peer, bool interested)
    {
        if (!TryGetState(peer, out var state) || state.AmInterested == interested)
            return;

        state.AmInterested = interested;
        peer.SendInterested(interested);
        if (!interested)
            Unsnub(peer);
    }

    // A peer joins the queue for the seeding turns at the back: it cannot jump it by toggling its interest
    public void OnPeerInterest(PeerConnection peer, bool interested)
    {
        if (!TryGetState(peer, out var state) || state.PeerInterested == interested)
            return;

        state.PeerInterested = interested;
        if (!interested)
            return;

        state.WaitingSince = _timeProvider.GetTimestamp();
        FillFreeSlots();
    }

    // Between two rechokes, without choking anybody: the next one still decides who keeps the slot
    private void FillFreeSlots()
    {
        var free = _options.UnchokeSlots - _activePeers.Values.Count(state => !state.AmChoking);
        var waiting = _activePeers
            .Where(peer => peer.Value is { PeerInterested: true, AmChoking: true, IsSnubbed: false })
            .OrderBy(peer => peer.Value.WaitingSince);
        foreach (var (peer, state) in waiting.Take(free))
            SetChoking(peer, state, choking: false);
    }

    public void RechokeIfDue(bool seeding)
    {
        var now = _timeProvider.GetTimestamp();
        if (_lastRechoke is not null && _timeProvider.GetElapsedTime(_lastRechoke.Value, now) < _options.RechokeInterval)
            return;

        var rotate = _lastOptimisticRotation is null
                     || _timeProvider.GetElapsedTime(_lastOptimisticRotation.Value, now) >= _options.OptimisticUnchokeInterval;
        var candidates = _activePeers
            .Where(peer => peer.Value.IsAdmitted)
            .Select(peer => new ChokeCandidate(peer.Key, peer.Value.PeerInterested, peer.Value.IsSnubbed,
                peer.Value.BytesReceived - peer.Value.BytesReceivedAtRechoke, Newcomer: peer.Value.UnchokedAt is null,
                Unchoked: peer.Value is { AmChoking: false, UnchokedAt: { } since }
                    ? _timeProvider.GetElapsedTime(since, now)
                    : null,
                Waiting: _timeProvider.GetElapsedTime(peer.Value.WaitingSince, now)))
            .ToList();
        var decision = Choker.Decide(candidates, _options.UnchokeSlots, _optimistic, rotate, Random.Shared,
            seeding ? _options.SeedingTurn : null);

        if (rotate || !ReferenceEquals(decision.Optimistic, _optimistic))
            _lastOptimisticRotation = now;
        _optimistic = decision.Optimistic;
        _lastRechoke = now;

        foreach (var (peer, state) in _activePeers)
        {
            state.BytesReceivedAtRechoke = state.BytesReceived;
            SetChoking(peer, state, !decision.Unchoked.Contains(peer));
        }
    }

    private void SetChoking(PeerConnection peer, PeerState state, bool choking)
    {
        if (state.AmChoking == choking)
            return;

        state.AmChoking = choking;
        peer.SendChoke(choking);
        if (choking)
        {
            state.WaitingSince = _timeProvider.GetTimestamp();
            state.IncomingRequests.Clear();
            state.BeingRead.Clear();
            Log.PeerChoked(_logger, peer.Endpoint);
        }
        else
        {
            state.UnchokedAt = _timeProvider.GetTimestamp();
            Log.PeerUnchoked(_logger, peer.Endpoint, ReferenceEquals(peer, _optimistic));
        }
    }

    private static partial class Log
    {
        [LoggerMessage(2001, LogLevel.Debug, "Peer {Endpoint} removed from active peers.")]
        public static partial void PeerRemoved(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2002, LogLevel.Warning, "Peer {Endpoint} was not found in active peers.")]
        public static partial void PeerNotFound(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2006, LogLevel.Information, "Could not connect to peer {Endpoint}: {Reason}")]
        public static partial void ConnectFailed(ILogger logger, IPEndPoint endpoint, string reason);

        [LoggerMessage(2007, LogLevel.Information, "Peer {Endpoint} is ourselves. Disconnecting.")]
        public static partial void SelfConnection(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2008, LogLevel.Information,
            "Peer {Endpoint} is already connected through another address. Disconnecting.")]
        public static partial void DuplicatePeerId(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2009, LogLevel.Debug, "Sent HAVE for piece {PieceIndex} to {Count} peers.")]
        public static partial void HaveBroadcast(ILogger logger, int pieceIndex, int count);

        [LoggerMessage(2010, LogLevel.Information,
            "Peer {Endpoint} is snubbing us: no more blocks will be requested from it.")]
        public static partial void PeerSnubbed(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2011, LogLevel.Information, "Peer {Endpoint} is no longer snubbing us.")]
        public static partial void PeerUnsnubbed(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2012, LogLevel.Warning,
            "Peer {Endpoint} has been snubbing us for more than {Timeout}. Disconnecting.")]
        public static partial void SnubTimedOut(ILogger logger, IPEndPoint endpoint, TimeSpan timeout);

        [LoggerMessage(2013, LogLevel.Debug, "Unchoking peer {Endpoint} (optimistic: {Optimistic}).")]
        public static partial void PeerUnchoked(ILogger logger, IPEndPoint endpoint, bool optimistic);

        [LoggerMessage(2014, LogLevel.Debug, "Choking peer {Endpoint}.")]
        public static partial void PeerChoked(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(2015, LogLevel.Debug, "Closed the connections to {Count} peers.")]
        public static partial void AllPeersClosed(ILogger logger, int count);

        [LoggerMessage(2016, LogLevel.Information,
            "Peer {Endpoint} connected to us, but {Limit} peers already have. Disconnecting.")]
        public static partial void InboundLimitReached(ILogger logger, IPEndPoint endpoint, int limit);

        [LoggerMessage(2017, LogLevel.Debug, "Peer {Endpoint} left ({Reason}): we will call it again in {Pause}.")]
        public static partial void CallAgainLater(ILogger logger, IPEndPoint endpoint, DisconnectReason reason, TimeSpan pause);

        [LoggerMessage(2018, LogLevel.Information, "Peer {Endpoint} left ({Reason}): we stop calling it.")]
        public static partial void NoMoreCalls(ILogger logger, IPEndPoint endpoint, DisconnectReason reason);

        [LoggerMessage(2019, LogLevel.Information,
            "No block went either way with peer {Endpoint} for {Timeout}. Disconnecting.")]
        public static partial void IdleTimedOut(ILogger logger, IPEndPoint endpoint, TimeSpan timeout);

        [LoggerMessage(2020, LogLevel.Warning,
            "Banned peer {Endpoint}: we stop calling it, and refuse the calls from {Address}.")]
        public static partial void PeerBanned(ILogger logger, IPEndPoint endpoint, IPAddress address);

        [LoggerMessage(2021, LogLevel.Information, "Peer {Endpoint} calls from a banned address. Refusing its connection.")]
        public static partial void BannedCaller(ILogger logger, IPEndPoint endpoint);
    }
}
