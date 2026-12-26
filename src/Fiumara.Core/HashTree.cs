using System.Numerics;
using System.Security.Cryptography;

namespace Fiumara.Core;

// The hashes of one file in version 2 (BEP 52): a tree with a leaf for each block, where every other hash covers the
// two below it. The torrent has the layer with one hash per piece, and we calculate the ones above it.
internal sealed class HashTree
{
    public const int HashLength = SHA256.HashSizeInBytes;

    // The leaves after the end of the file are zeros, so all the missing hashes of a layer are the same
    private static readonly byte[][] Missing = CreateMissing();

    // From the layer of the pieces up to the root
    private readonly List<byte[]> _layers;

    public ReadOnlySpan<byte> Root => _layers[^1];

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
        if (!Root.SequenceEqual(root))
            throw new InvalidDataException("The hashes of the pieces of a file do not lead to its root.");
    }

    public bool Matches(int piece, ReadOnlySpan<byte> data)
    {
        var hashes = HashBlocks(data);
        for (var layer = 0; layer < PieceLayer; layer++)
            hashes = LayerAbove(hashes, layer);
        return hashes.AsSpan().SequenceEqual(_layers[0].AsSpan(piece * HashLength, HashLength));
    }

    private static byte[] HashBlocks(ReadOnlySpan<byte> data)
    {
        var hashes = new byte[(data.Length + Piece.BlockSize - 1) / Piece.BlockSize * HashLength];
        for (var i = 0; i * Piece.BlockSize < data.Length; i++)
        {
            var block = data[(i * Piece.BlockSize)..];
            SHA256.HashData(block[..Math.Min(block.Length, Piece.BlockSize)], hashes.AsSpan(i * HashLength));
        }

        return hashes;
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
