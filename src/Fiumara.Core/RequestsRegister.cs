using System.Diagnostics;

namespace Fiumara.Core;

// Single source of truth for which blocks are currently requested, from which peers and since when. It also remembers
// which peers a missing block was asked from before its request expired: their late answer is still welcome.
// Not thread-safe: it is meant to be used only from the engine's event loop.
public class RequestsRegister
{
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    private readonly record struct Request(PeerConnection Peer, long RequestedAt, bool Expired);

    // Of course blocks are compared by reference. Each block has at most one request per peer.
    private readonly Dictionary<Block, List<Request>> _requests = new(ReferenceEqualityComparer.Instance);
    // Only the peers with at least one: a peer that left must not stay in memory
    private readonly Dictionary<PeerConnection, int> _pendingOf = new(ReferenceEqualityComparer.Instance);
    private readonly TimeProvider _time;

    public TimeSpan Timeout { get; }

    public RequestsRegister(TimeSpan? timeout = null, TimeProvider? timeProvider = null)
    {
        Timeout = timeout ?? DefaultTimeout;
        if (Timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(timeout), Timeout, "The request timeout must be positive.");

        _time = timeProvider ?? TimeProvider.System;
    }

    public bool TryAdd(Block block, PeerConnection peer) => !IsPending(block) && TryAddDuplicate(block, peer);

    // For the endgame: other peers may be working on the block already
    public bool TryAddDuplicate(Block block, PeerConnection peer)
    {
        if (!_requests.TryGetValue(block, out var requests))
            _requests[block] = requests = new List<Request>(1);

        var earlier = IndexOf(requests, peer);
        if (earlier >= 0)
        {
            if (!requests[earlier].Expired) return false;
            requests.RemoveAt(earlier);
        }

        requests.Add(new Request(peer, _time.GetTimestamp(), Expired: false));
        _pendingOf[peer] = _pendingOf.GetValueOrDefault(peer) + 1;
        return true;
    }

    // Closes the block for every peer asked: the others need not answer any more
    public bool TryRemove(Block block, PeerConnection sender, out IReadOnlyList<PeerConnection> others)
    {
        others = [];
        if (!_requests.TryGetValue(block, out var requests) || IndexOf(requests, sender) < 0)
            return false;

        if (requests.Count > 1)
            others = [.. requests.Select(r => r.Peer).Where(p => p != sender)];
        foreach (var request in requests)
            CountOneLess(request);
        return _requests.Remove(block);
    }

    public bool IsPending(Block block) => CountPending(block) > 0;

    public bool IsPendingFrom(Block block, PeerConnection peer) =>
        _requests.TryGetValue(block, out var requests) && IsPendingFrom(requests, peer);

    // Also when its request has expired
    public bool WasAskedFrom(Block block, PeerConnection peer) =>
        _requests.TryGetValue(block, out var requests) && IndexOf(requests, peer) >= 0;

    public int CountPending(Block block)
    {
        var count = 0;
        if (_requests.TryGetValue(block, out var requests))
            foreach (var request in requests)
                if (!request.Expired) count++;
        return count;
    }

    public int CountPeerPending(PeerConnection peer)
    {
        var count = _pendingOf.GetValueOrDefault(peer);
        Debug.Assert(count == _requests.Values.Count(r => IsPendingFrom(r, peer)),
            $"The count of the requests pending for {peer.Endpoint} does not match the requests.");
        return count;
    }

    // An expired request was already taken off the count when it expired
    private void CountOneLess(Request request)
    {
        if (request.Expired) return;

        if (_pendingOf[request.Peer] == 1)
            _pendingOf.Remove(request.Peer);
        else
            _pendingOf[request.Peer]--;
    }

    public void RemovePeerPending(PeerConnection peer)
    {
        foreach (var requests in _requests.Values)
            if (IndexOf(requests, peer) is >= 0 and var index)
                requests.RemoveAt(index);
        _pendingOf.Remove(peer);
    }

    private static bool IsPendingFrom(List<Request> requests, PeerConnection peer) =>
        IndexOf(requests, peer) is >= 0 and var index && !requests[index].Expired;

    // A loop because a lambda would allocate, and this runs for every request at every block
    private static int IndexOf(List<Request> requests, PeerConnection peer)
    {
        for (var i = 0; i < requests.Count; i++)
            if (requests[i].Peer == peer)
                return i;
        return -1;
    }

    public IReadOnlyList<(Block Block, PeerConnection Peer)> ExpireOverdueRequests()
    {
        var now = _time.GetTimestamp();
        var expired = new List<(Block Block, PeerConnection Peer)>();

        // Only the lists change, never the dictionary itself: it is safe to do it while iterating
        foreach (var (block, requests) in _requests)
            for (var i = 0; i < requests.Count; i++)
            {
                var request = requests[i];
                if (request.Expired || _time.GetElapsedTime(request.RequestedAt, now) <= Timeout)
                    continue;

                expired.Add((block, request.Peer));
                CountOneLess(request);
                requests[i] = request with { Expired = true };
            }

        return expired;
    }
}
