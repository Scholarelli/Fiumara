using System.Diagnostics;

namespace Fiumara.Core;

// Downloading: we still lack a piece of its torrent. Newcomer: we have never unchoked the peer. Unchoked: how long we have
// been unchoking it, null while we choke it. Waiting: how long since it last became interested or was choked by us,
// whichever came last.
internal readonly record struct ChokeCandidate(PeerConnection Peer, bool Interested, bool Snubbing, long BytesReceived,
    bool Downloading = true, bool Newcomer = false, TimeSpan? Unchoked = null, TimeSpan Waiting = default);

internal sealed record ChokeDecision(IReadOnlySet<PeerConnection> Unchoked, PeerConnection? Optimistic);

internal static class Choker
{
    // BEP 3: new connections are three times as likely as the others to get the optimistic slot. A newcomer has nothing
    // to upload yet, so the optimistic slot is its only way in.
    public const int NewcomerWeight = 3;

    // The peers of every torrent compete together. The regular slots go to those that gave us the most, except one kept
    // for the torrents we seed, where nobody can give us anything. What is left goes to the others in turns.
    public static ChokeDecision Decide(IReadOnlyList<ChokeCandidate> candidates, int slots,
        PeerConnection? optimistic, bool rotateOptimistic, Random random, TimeSpan turn)
    {
        var interested = candidates.Where(c => c.Interested).ToList();
        var willing = interested.Where(c => !c.Snubbing).ToList();
        var givers = willing.Where(c => c.Downloading && c.BytesReceived > 0).OrderByDescending(c => c.BytesReceived);
        var line = InLine(willing, optimistic, turn).ToList();
        var kept = line.Where(c => !c.Downloading).Take(1).ToList();
        var regular = givers.Take(slots - 1 - kept.Count).Concat(kept).Concat(line)
            .Select(c => c.Peer).Distinct().Take(slots - 1).ToList();

        // The optimistic slot looks for better partners, and only a download can have them
        var others = interested.Where(c => !regular.Contains(c.Peer)).ToList();
        if (others.Any(c => c.Downloading))
            others.RemoveAll(c => !c.Downloading);

        if (rotateOptimistic || optimistic is null || !others.Any(c => ReferenceEquals(c.Peer, optimistic)))
            optimistic = PickOptimistic(others, optimistic, random);

        var unchoked = new HashSet<PeerConnection>(regular, ReferenceEqualityComparer.Instance);
        if (optimistic is not null)
            unchoked.Add(optimistic);
        return new ChokeDecision(unchoked, optimistic);
    }

    // Between two rounds, for the slots that nobody holds: they go to the peers that have waited longest. Nobody is choked
    // for it, and the next round still decides who keeps a slot.
    public static ChokeDecision FillFreeSlots(IReadOnlyList<ChokeCandidate> candidates, int slots,
        PeerConnection? optimistic)
    {
        var unchoked = candidates.Where(c => c.Unchoked is not null).Select(c => c.Peer)
            .ToHashSet<PeerConnection>(ReferenceEqualityComparer.Instance);
        unchoked.UnionWith(candidates.Where(c => c is { Interested: true, Snubbing: false, Unchoked: null })
            .OrderByDescending(c => c.Waiting).Select(c => c.Peer).Take(slots - unchoked.Count).ToList());
        return new ChokeDecision(unchoked, optimistic);
    }

    // A turn keeps its slot until it has lasted its length. The optimistic unchoke is a turn too, but not a regular one
    // that would go on after the rotation. A free slot goes to the peer that has waited longest, and a peer whose turn
    // is over goes on only when nobody waits.
    private static IEnumerable<ChokeCandidate> InLine(List<ChokeCandidate> willing, PeerConnection? optimistic,
        TimeSpan turn)
    {
        var running = willing.Where(c => c.Unchoked < turn && !ReferenceEquals(c.Peer, optimistic)).ToList();
        var waiting = willing.Where(c => c.Unchoked is null).OrderByDescending(c => c.Waiting);
        var over = willing.Where(c => c.Unchoked is not null).Except(running);
        return running.Concat(waiting).Concat(over);
    }

    // The current optimistic peer goes again only when nobody else can
    private static PeerConnection? PickOptimistic(List<ChokeCandidate> others, PeerConnection? current, Random random)
    {
        var next = others.Where(c => !ReferenceEquals(c.Peer, current)).ToList();
        var pool = next.Count > 0 ? next : others;
        if (pool.Count == 0)
            return null;

        var pick = random.Next(pool.Sum(Weight));
        foreach (var candidate in pool)
        {
            pick -= Weight(candidate);
            if (pick < 0)
                return candidate.Peer;
        }
        throw new UnreachableException("The pick is below the total weight.");
    }

    private static int Weight(ChokeCandidate candidate) => candidate.Newcomer ? NewcomerWeight : 1;
}
