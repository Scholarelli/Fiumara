using System.Security.Cryptography;

namespace Fiumara.Core;

// The hashes of the blocks of a piece in progress. The torrent does not have them, so in version 2 we ask a peer: until
// they come, the blocks can only be checked all together.
internal sealed class BlockHashes(HashTree tree, int indexInFile, long size)
{
    private readonly HashRequest[] _requests = [.. tree.BlocksOf(indexInFile, size)];
    private readonly Dictionary<int, byte[]> _hashes = [];

    // The peer we asked, or null when we have to ask one
    public PeerConnection? Source { get; set; }

    public IReadOnlyList<HashRequest> Missing => [.. _requests.Where(r => !_hashes.ContainsKey(r.Index))];

    // Null when these are not hashes of this piece, false when they are wrong
    public bool? TryAdd(HashRequest request, byte[] hashes)
    {
        if (!_requests.Any(r => r.IsSame(request)))
            return null;
        if (!tree.Proves(request, hashes))
            return false;

        _hashes[request.Index] = hashes;
        return true;
    }

    // False also when we do not know yet
    public bool Refute(int offset, ReadOnlySpan<byte> block)
    {
        if (_requests.Length == 0)
            return false;

        var (request, index) = Math.DivRem(offset / Piece.BlockSize, _requests[0].Count);
        if (!_hashes.TryGetValue(_requests[request].Index, out var hashes))
            return false;

        Span<byte> hash = stackalloc byte[HashTree.HashLength];
        SHA256.HashData(block, hash);
        return !hash.SequenceEqual(hashes.AsSpan(index * HashTree.HashLength, HashTree.HashLength));
    }
}
