using System.Security.Cryptography;

namespace Fiumara.Core;

// A piece that failed its hash check. The hash covers the whole piece, so it says that somebody lied but not who: we
// remember who sent each block, and ask one peer at a time for the piece until it passes.
internal sealed class SuspectPiece
{
    private readonly List<(PeerConnection Sender, int Offset, int Length, byte[] Hash)> _blocks = [];

    // The only peer we ask for the piece now: null until one starts on it
    public PeerConnection? Source { get; set; }

    public void Remember(Piece failed)
    {
        foreach (var block in failed.Blocks)
        {
            var (offset, length) = ((int)block.Offset, (int)block.Size);
            _blocks.Add((block.Sender!, offset, length, SHA1.HashData(failed.Buffer.AsSpan(offset, length))));
        }
    }

    // The peers that had sent something else than what the verified piece holds
    public IEnumerable<PeerConnection> LiarsAgainst(byte[] verified) =>
        _blocks.Where(b => !SHA1.HashData(verified.AsSpan(b.Offset, b.Length)).AsSpan().SequenceEqual(b.Hash))
            .Select(b => b.Sender);
}
