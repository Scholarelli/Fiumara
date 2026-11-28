namespace Fiumara.Core;

// Single source of truth for which blocks are currently requested, from which peer and since when. It also remembers
// which peers a missing block was asked from before its request expired: their late answer is still welcome.
// Not thread-safe: it is meant to be used only from the engine's event loop.
public class RequestsRegister
{
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    private readonly record struct Request(PeerConnection Peer, long RequestedAt);

    private sealed class BlockRequests
    {
        public Request? Active;
        public List<Request> ExpiredFrom = new();

        public bool WasAskedFrom(PeerConnection peer) =>
            Active?.Peer == peer || ExpiredFrom.Exists(r => r.Peer == peer);
    }

    // Of course blocks are compared by reference
    private readonly Dictionary<Block, BlockRequests> _requests = new(ReferenceEqualityComparer.Instance);
    private readonly TimeProvider _time;

    public TimeSpan Timeout { get; }

    public RequestsRegister(TimeSpan? timeout = null, TimeProvider? timeProvider = null)
    {
        Timeout = timeout ?? DefaultTimeout;
        if (Timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(timeout), Timeout, "The request timeout must be positive.");

        _time = timeProvider ?? TimeProvider.System;
    }

    public bool TryAdd(Block block, PeerConnection peer)
    {
        if (!_requests.TryGetValue(block, out var requests))
        {
            requests = new BlockRequests();
            _requests[block] = requests;
        }

        if (requests.Active is not null) return false;

        requests.Active = new Request(peer, _time.GetTimestamp());
        return true;
    }

    public bool TryRemove(Block block, PeerConnection sender)
    {
        if (!_requests.TryGetValue(block, out var requests) || !requests.WasAskedFrom(sender))
            return false;

        return _requests.Remove(block);
    }

    public bool IsPending(Block block) => _requests.TryGetValue(block, out var requests) && requests.Active is not null;

    public int CountPeerPending(PeerConnection peer) =>
        _requests.Values.Count(r => r.Active is { Peer: var activePeer } && activePeer == peer);

    public void RemovePeerPending(PeerConnection peer)
    {
        foreach(var (_, requests) in _requests)
        {
            if (requests.Active is { Peer: var activePeer } && activePeer == peer)
                requests.Active = null;

            requests.ExpiredFrom.RemoveAll(r => r.Peer == peer);
        }
    }

    public IReadOnlyList<(Block Block, PeerConnection Peer)> ExpireOverdueRequests()
    {
        var now = _time.GetTimestamp();
        var expired = new List<(Block Block, PeerConnection Peer)>();

        // Only a field of each entry changes, never the dictionary itself: it is safe to do it while iterating
        foreach (var (block, requests) in _requests)
        {
            if (requests.Active is not { } active || _time.GetElapsedTime(active.RequestedAt, now) <= Timeout)
                continue;

            expired.Add((block, active.Peer));
            requests.ExpiredFrom.Add(active);
            requests.Active = null;
        }

        return expired;
    }
}
