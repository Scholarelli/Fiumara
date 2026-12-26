using System.Numerics;
using System.Security.Cryptography;

namespace Fiumara.Core;

// Hashes of one layer of a tree, counted from the leaves up. The proof is what it takes to reach a layer higher up: the
// hash next to ours in each layer on the way.
public readonly record struct HashRequest(byte[] Root, int Layer, int Index, int Count, int ProofLayers)
{
    // BEP 52: the first layers of the proof are left out, since they come from the hashes themselves
    internal int ProofHashes => Math.Max(0, ProofLayers - (BitOperations.Log2((uint)Count) - 1));

    internal bool IsSame(HashRequest other) =>
        Root.AsSpan().SequenceEqual(other.Root) && other with { Root = Root } == this;
}

// The hashes of one file in version 2 (BEP 52): a tree with a leaf for each block, where every other hash covers the
// two below it. The torrent has the layer with one hash per piece, and we calculate the ones above it.
internal sealed class HashTree
{
    public const int HashLength = SHA256.HashSizeInBytes;

    // BEP 52: nobody should ask for more hashes at once
    public const int MaxHashes = 512;

    // The leaves after the end of the file are zeros, so all the missing hashes of a layer are the same
    private static readonly byte[][] Missing = CreateMissing();

    // From the layer of the pieces up to the root
    private readonly List<byte[]> _layers;

    public byte[] Root => _layers[^1];
    private int Height => PieceLayer + _layers.Count - 1;

    // How many layers above the leaves. A file that fits in a piece has only its root.
    public int PieceLayer { get; }

    public HashTree(long fileLength, long pieceLength, byte[] root, byte[]? pieceHashes)
    {
        var covered = Math.Min(fileLength, pieceLength);
        PieceLayer = covered <= Piece.BlockSize ? 0 : BitOperations.Log2((ulong)(covered - 1) / Piece.BlockSize) + 1;
        if (fileLength <= pieceLength)
            pieceHashes = root;

        var pieces = (fileLength - 1) / pieceLength + 1;
        if (pieceHashes?.Length != pieces * HashLength)
            throw new InvalidDataException("A file of the torrent has the wrong number of hashes.");

        _layers = [pieceHashes];
        while (_layers[^1].Length > HashLength)
            _layers.Add(LayerAbove(_layers[^1], PieceLayer + _layers.Count - 1));
        if (!Root.AsSpan().SequenceEqual(root))
            throw new InvalidDataException("The hashes of the pieces of a file do not lead to its root.");
    }

    public bool Matches(int piece, ReadOnlySpan<byte> data)
    {
        var hashes = HashBlocks(data);
        for (var layer = 0; layer < PieceLayer; layer++)
            hashes = LayerAbove(hashes, layer);
        return hashes.AsSpan().SequenceEqual(_layers[0].AsSpan(piece * HashLength, HashLength));
    }

    public static byte[] HashBlocks(ReadOnlySpan<byte> data)
    {
        var hashes = new byte[(data.Length + Piece.BlockSize - 1) / Piece.BlockSize * HashLength];
        for (var i = 0; i * Piece.BlockSize < data.Length; i++)
        {
            var block = data[(i * Piece.BlockSize)..];
            SHA256.HashData(block[..Math.Min(block.Length, Piece.BlockSize)], hashes.AsSpan(i * HashLength));
        }

        return hashes;
    }

    // The hashes of the blocks of a piece, in as many requests as it takes. A single block has the hash of the piece.
    public IEnumerable<HashRequest> BlocksOf(int piece, long size)
    {
        if (size <= Piece.BlockSize)
            yield break;

        var blocks = 1 << PieceLayer;
        var count = Math.Min(blocks, MaxHashes);
        for (var first = 0; first * (long)Piece.BlockSize < size; first += count)
            yield return new HashRequest(Root, 0, piece * blocks + first, count, count < blocks ? PieceLayer - 1 : 0);
    }

    // Whether the hashes that answer one of the requests above lead to the hash of their piece
    public bool Proves(HashRequest request, ReadOnlySpan<byte> hashes)
    {
        if (hashes.Length != (request.Count + request.ProofHashes) * HashLength)
            return false;

        var node = hashes[..(request.Count * HashLength)].ToArray();
        var layer = 0;
        for (; node.Length > HashLength; layer++)
            node = LayerAbove(node, layer);

        var index = request.Index >> layer;
        for (var proof = hashes[(request.Count * HashLength)..]; proof.Length > 0; proof = proof[HashLength..])
        {
            var beside = proof[..HashLength];
            if (index % 2 == 0) Combine(node, beside, node);
            else Combine(beside, node, node);
            index /= 2;
        }

        return node.AsSpan().SequenceEqual(_layers[0].AsSpan(index * HashLength, HashLength));
    }

    // Whether we can answer: the hashes of the blocks and of the pieces are all that BEP 52 wants us to give
    public bool CanGive(HashRequest request) =>
        (request.Layer == 0 || request.Layer == PieceLayer)
        && request.Count is >= 2 and <= MaxHashes && int.IsPow2(request.Count)
        && request.Index >= 0 && request.Index % request.Count == 0
        && request.Layer + BitOperations.Log2((uint)request.Count) <= Height
        && request.Index < 1L << (Height - request.Layer)
        && request.ProofLayers >= 0 && request.Layer + request.ProofLayers < Height;

    // The pieces whose blocks we have to hash first
    public (int First, int Count) PiecesFor(HashRequest request)
    {
        if (request.Layer == PieceLayer)
            return (0, 0);
        var first = request.Index >> PieceLayer;
        var last = Math.Min((request.Index + request.Count - 1) >> PieceLayer, _layers[0].Length / HashLength - 1);
        return (first, Math.Max(0, last - first + 1));
    }

    // The leaves are those of the pieces above, one piece after the other
    public byte[] Give(HashRequest request, byte[] leaves)
    {
        var firstLeaf = PiecesFor(request).First << PieceLayer;
        var below = new List<byte[]> { leaves };
        for (var layer = 0; layer < PieceLayer; layer++)
            below.Add(LayerAbove(below[layer], layer));

        var answer = new byte[(request.Count + request.ProofHashes) * HashLength];
        for (var i = 0; i < request.Count; i++)
            Hash(request.Layer, request.Index + i).CopyTo(answer.AsSpan(i * HashLength));
        for (var i = 0; i < request.ProofHashes; i++)
        {
            var up = request.ProofLayers - request.ProofHashes + i + 1;
            Hash(request.Layer + up, (request.Index >> up) ^ 1).CopyTo(answer.AsSpan((request.Count + i) * HashLength));
        }

        return answer;

        ReadOnlySpan<byte> Hash(int layer, int index)
        {
            var (hashes, first) = layer < PieceLayer
                ? (below[layer], firstLeaf >> layer)
                : (_layers[layer - PieceLayer], 0);
            var at = (index - first) * HashLength;
            return at < hashes.Length ? hashes.AsSpan(at, HashLength) : Missing[layer];
        }
    }

    private static byte[] LayerAbove(ReadOnlySpan<byte> hashes, int layer)
    {
        var count = hashes.Length / HashLength;
        var above = new byte[(count + 1) / 2 * HashLength];
        for (var i = 0; i < count; i += 2)
        {
            var left = hashes.Slice(i * HashLength, HashLength);
            var right = i + 1 < count ? hashes.Slice((i + 1) * HashLength, HashLength) : Missing[layer];
            Combine(left, right, above.AsSpan(i / 2 * HashLength));
        }

        return above;
    }

    private static void Combine(ReadOnlySpan<byte> left, ReadOnlySpan<byte> right, Span<byte> above)
    {
        Span<byte> pair = stackalloc byte[2 * HashLength];
        left.CopyTo(pair);
        right.CopyTo(pair[HashLength..]);
        SHA256.HashData(pair, above);
    }

    private static byte[][] CreateMissing()
    {
        // More layers than any file can have
        var missing = new byte[64][];
        missing[0] = new byte[HashLength];
        for (var layer = 1; layer < missing.Length; layer++)
            Combine(missing[layer - 1], missing[layer - 1], missing[layer] = new byte[HashLength]);
        return missing;
    }
}
