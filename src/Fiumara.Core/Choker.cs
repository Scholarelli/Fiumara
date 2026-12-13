using System.Diagnostics;

namespace Fiumara.Core;

// Newcomer: we have never unchoked the peer
internal readonly record struct ChokeCandidate(PeerConnection Peer, bool Interested, bool Snubbing, long BytesReceived,
    bool Newcomer = false);

internal sealed record ChokeDecision(IReadOnlySet<PeerConnection> Unchoked, PeerConnection? Optimistic);

internal static class Choker
{
    // BEP 3: new connections are three times as likely as the others to get the optimistic slot. A newcomer has nothing
    // to upload yet, so the optimistic slot is its only way in.
    public const int NewcomerWeight = 3;

    public static ChokeDecision Decide(IReadOnlyList<ChokeCandidate> candidates, int slots,
        PeerConnection? optimistic, bool rotateOptimistic, Random random)
    {
        var interested = candidates.Where(c => c.Interested).ToList();
        var regular = interested.Where(c => !c.Snubbing).OrderByDescending(c => c.BytesReceived).Take(slots - 1)
            .Select(c => c.Peer).ToList();
        var others = interested.Where(c => !regular.Contains(c.Peer)).ToList();

        if (rotateOptimistic || optimistic is null || !others.Any(c => ReferenceEquals(c.Peer, optimistic)))
            optimistic = PickOptimistic(others, optimistic, random);

        var unchoked = new HashSet<PeerConnection>(regular, ReferenceEqualityComparer.Instance);
        if (optimistic is not null)
            unchoked.Add(optimistic);
        return new ChokeDecision(unchoked, optimistic);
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
