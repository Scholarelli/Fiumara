using System.Diagnostics;

namespace Fiumara.Core;

// Newcomer: we have never unchoked the peer. Unchoked: how long we have been unchoking it, null while we choke it.
// Waiting: how long since it last became interested or was choked by us, whichever came last.
internal readonly record struct ChokeCandidate(PeerConnection Peer, bool Interested, bool Snubbing, long BytesReceived,
    bool Newcomer = false, TimeSpan? Unchoked = null, TimeSpan Waiting = default);

internal sealed record ChokeDecision(IReadOnlySet<PeerConnection> Unchoked, PeerConnection? Optimistic);

internal static class Choker
{
    // BEP 3: new connections are three times as likely as the others to get the optimistic slot. A newcomer has nothing
    // to upload yet, so the optimistic slot is its only way in.
    public const int NewcomerWeight = 3;

    // While we download, the regular slots go to the peers that gave us the most. Once we have everything nobody gives
    // us anything, and the peers take turns of seedingTurn instead.
    public static ChokeDecision Decide(IReadOnlyList<ChokeCandidate> candidates, int slots,
        PeerConnection? optimistic, bool rotateOptimistic, Random random, TimeSpan? seedingTurn = null)
    {
        var interested = candidates.Where(c => c.Interested).ToList();
        var regular = (seedingTurn is { } turn
                ? TakeTurns(interested, slots - 1, optimistic, turn)
                : TitForTat(interested, slots - 1))
            .ToList();
        var others = interested.Where(c => !regular.Contains(c.Peer)).ToList();

        if (rotateOptimistic || optimistic is null || !others.Any(c => ReferenceEquals(c.Peer, optimistic)))
            optimistic = PickOptimistic(others, optimistic, random);

        var unchoked = new HashSet<PeerConnection>(regular, ReferenceEqualityComparer.Instance);
        if (optimistic is not null)
            unchoked.Add(optimistic);
        return new ChokeDecision(unchoked, optimistic);
    }

    private static IEnumerable<PeerConnection> TitForTat(List<ChokeCandidate> interested, int slots) =>
        interested.Where(c => !c.Snubbing).OrderByDescending(c => c.BytesReceived).Take(slots).Select(c => c.Peer);

    // A turn keeps its slot until it has lasted its length. The optimistic unchoke is a turn too, but not a regular one
    // that would go on after the rotation. A free slot goes to the peer that has waited longest, and a peer whose turn
    // is over goes on only when nobody waits.
    private static IEnumerable<PeerConnection> TakeTurns(List<ChokeCandidate> interested, int slots,
        PeerConnection? optimistic, TimeSpan turn)
    {
        var running = interested.Where(c => c.Unchoked < turn && !ReferenceEquals(c.Peer, optimistic)).ToList();
        var waiting = interested.Where(c => c.Unchoked is null).OrderByDescending(c => c.Waiting);
        var over = interested.Where(c => c.Unchoked is not null).Except(running);
        return running.Concat(waiting).Concat(over).Take(slots).Select(c => c.Peer);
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
