using System.Net;

namespace Fiumara.Core;

// The addresses the tracker gave us, and what calling each one taught us. Owned by the loop like the Announcer: no I/O
// and no timer, the clock is read when the swarm asks whom to call.
internal sealed class PeerList(TimeProvider timeProvider)
{
    // A peer that left may be worth calling again: soon if the connection just dropped, much later if it would not
    // serve us
    public static readonly TimeSpan LostPause = TimeSpan.FromMinutes(1);
    public static readonly TimeSpan SnubbingPause = TimeSpan.FromMinutes(10);
    public static readonly TimeSpan IdlePause = TimeSpan.FromMinutes(10);
    public static readonly TimeSpan MisbehavedPause = TimeSpan.FromMinutes(10);

    // A peer we could not reach waits longer after each failure, and the last one makes us stop calling it
    public static readonly TimeSpan UnreachablePause = TimeSpan.FromMinutes(1);
    public const int MaxConnectFailures = 3;

    private readonly OrderedDictionary<IPEndPoint, Candidate> _candidates = [];

    // Peers that sent wrong data. The endpoint we call is where one peer listens, so we stop calling just that one. A peer
    // that calls us comes from a port of its own each time, so its address is all that tells it apart: we refuse every
    // call from there, those of the peers sharing it behind a NAT included.
    private readonly HashSet<IPEndPoint> _bannedEndpoints = [];
    private readonly HashSet<IPAddress> _bannedAddresses = [];
    private readonly long _created = timeProvider.GetTimestamp();

    // The list's own clock, which only moves forward: the time each peer becomes callable is a point of it
    private TimeSpan Now => timeProvider.GetElapsedTime(_created);

    // A new address can be called at once. One we know keeps its standing, since the tracker lists every peer again at
    // each answer, those we dropped included: only a peer we stopped calling because it never answered gets one more
    // try, as it may be back.
    public void Add(IPEndPoint endpoint)
    {
        if (!_candidates.TryGetValue(endpoint, out var candidate))
            _candidates.Add(endpoint, new Candidate(endpoint, Now));
        else if (candidate.GaveUp)
        {
            candidate.ConnectFailures = MaxConnectFailures - 1;
            candidate.CallableFrom = Now;
        }
    }

    // Like a queue, the peer that has been callable the longest comes first: a new address waits behind a peer whose
    // pause ended before it arrived. It is taken until its disconnection comes back, so that it is never called twice.
    public IPEndPoint? TakeNext()
    {
        var now = Now;
        // A stable sort: peers callable from the same moment come in the order the tracker gave them
        var next = _candidates.Values.Where(c => !c.Taken && c.CallableFrom <= now && !_bannedEndpoints.Contains(c.Endpoint))
            .OrderBy(c => c.CallableFrom)
            .FirstOrDefault();
        if (next is null)
            return null;

        next.Taken = true;
        return next.Endpoint;
    }

    // False if the peer was banned already
    public bool Ban(IPEndPoint endpoint)
    {
        _bannedAddresses.Add(endpoint.Address);
        return _bannedEndpoints.Add(endpoint);
    }

    public bool RefusesCallsFrom(IPAddress address) => _bannedAddresses.Contains(address);

    // How long before the peer can be called again, or null when we stop calling it
    public TimeSpan? OnDisconnected(IPEndPoint endpoint, DisconnectReason reason)
    {
        if (!_candidates.TryGetValue(endpoint, out var candidate) || !candidate.Taken)
            throw new InvalidOperationException($"Peer {endpoint} was not taken from the list.");

        candidate.Taken = false;
        // Only failures in a row count: a peer that answered once can be reached
        candidate.ConnectFailures = reason == DisconnectReason.Unreachable ? candidate.ConnectFailures + 1 : 0;
        var pause = PauseAfter(reason, candidate.ConnectFailures);
        candidate.CallableFrom = pause is { } wait ? Now + wait : null;
        return pause;
    }

    private static TimeSpan? PauseAfter(DisconnectReason reason, int connectFailures) => reason switch
    {
        // A silent connection may have died on the way without either side closing it
        DisconnectReason.Lost or DisconnectReason.Silent => LostPause,
        DisconnectReason.Snubbing => SnubbingPause,
        // Whatever kept the blocks from flowing, a choke or nothing to trade, takes a while to change
        DisconnectReason.Idle => IdlePause,
        DisconnectReason.Unreachable when connectFailures < MaxConnectFailures => UnreachablePause * connectFailures,
        DisconnectReason.Unreachable => null,
        DisconnectReason.Misbehaved => MisbehavedPause,
        // Calling again would only find the same peer: the one that lied, ourselves, or a peer we already have
        DisconnectReason.SentWrongData or DisconnectReason.Self or DisconnectReason.DuplicatePeerId => null,
        _ => throw new ArgumentOutOfRangeException(nameof(reason), reason, "Unknown disconnect reason.")
    };

    private sealed class Candidate(IPEndPoint endpoint, TimeSpan callableFrom)
    {
        public IPEndPoint Endpoint => endpoint;

        // Null once we stop calling the peer: comparing a time with null gives false, so TakeNext never picks it
        public TimeSpan? CallableFrom { get; set; } = callableFrom;
        public bool Taken { get; set; }
        public int ConnectFailures { get; set; }
        public bool GaveUp => ConnectFailures >= MaxConnectFailures;
    }
}
