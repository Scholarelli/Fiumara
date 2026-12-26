using System.Security.Cryptography;
using BencodeNET.Objects;

namespace Fiumara.Core;

// Reads the part of a torrent that BencodeNET does not know: the files and the hashes of version 2 (BEP 52)
internal static class Version2
{
    private const int SupportedVersion = 2;
    private const long MaxPieceLength = 1 << 30;

    public static TorrentInfo Read(BDictionary torrent, ReadOnlySpan<byte> bytes, IReadOnlyList<Uri> trackers)
    {
        var info = Read<BDictionary>(torrent, "info");
        if (!info.ContainsKey("meta version"))
            throw new InvalidDataException("The torrent has no list of files.");

        var files = ReadFiles(torrent, info);
        var size = files.Sum(f => f.Length);
        if (size == 0)
            throw new InvalidDataException("The torrent has nothing to download.");
        return new TorrentInfo(Read<BString>(info, "name").ToString(), trackers, files, size, InfoHash(info, bytes),
            Read<BNumber>(info, "piece length").Value, []);
    }

    // Trackers and peers use only the first 20 bytes
    private static byte[] InfoHash(BDictionary info, ReadOnlySpan<byte> torrent)
    {
        // The hash is of the bytes in the file. Written again they are the same, unless the file breaks the rules.
        var bytes = info.EncodeAsBytes();
        if (torrent.IndexOf(bytes) < 0)
            throw new InvalidDataException("The info part of the torrent is not written as it should be.");
        return SHA256.HashData(bytes)[..20];
    }

    private static IReadOnlyList<TorrentFile> ReadFiles(BDictionary torrent, BDictionary info)
    {
        var version = Read<BNumber>(info, "meta version").Value;
        if (version != SupportedVersion)
            throw new InvalidDataException($"This is a version {version} torrent, and we support only 1 and 2.");
        var pieceLength = Read<BNumber>(info, "piece length").Value;
        if (pieceLength is < Piece.BlockSize or > MaxPieceLength || !long.IsPow2(pieceLength))
            throw new InvalidDataException($"{pieceLength} is not a valid piece length.");
        var pieceHashes = torrent.TryGetValue("piece layers", out var layers) ? layers as BDictionary : null;

        var files = new List<TorrentFile>();
        long position = 0;
        foreach (var (path, properties) in Walk(Read<BDictionary>(info, "file tree"), ""))
        {
            var length = Read<BNumber>(properties, "length").Value;
            if (path == "" || length < 0)
                throw new InvalidDataException("A file of the torrent has no name or a negative length.");
            if (length == 0)
            {
                files.Add(new TorrentFile(path, 0));
                continue;
            }

            // Every file starts with a piece of its own: the gap before it is the same as padding
            if (position % pieceLength is var used and > 0)
            {
                files.Add(new TorrentFile("", pieceLength - used, IsPadding: true));
                position += pieceLength - used;
            }

            var root = Read<BString>(properties, "pieces root");
            IBObject? hashes = null;
            pieceHashes?.TryGetValue(root, out hashes);
            files.Add(new TorrentFile(path, length)
            {
                Hashes = new HashTree(length, pieceLength, root.Value.ToArray(), (hashes as BString)?.Value.ToArray())
            });
            position += length;
        }

        return files;
    }

    // A folder is a dictionary of names. An empty name marks a file, and holds its properties.
    private static IEnumerable<(string Path, BDictionary Properties)> Walk(BDictionary node, string path)
    {
        foreach (var (name, value) in node)
        {
            if (value is not BDictionary child || name.Length == 0 && node.Count > 1)
                throw new InvalidDataException("The file tree of the torrent makes no sense.");
            if (name.Length == 0)
                yield return (path, child);
            else
                foreach (var file in Walk(child, Path.Combine(path, name.ToString())))
                    yield return file;
        }
    }

    private static T Read<T>(BDictionary from, string key) where T : class, IBObject =>
        from.TryGetValue(key, out var value) && value is T found
            ? found
            : throw new InvalidDataException($"The torrent has no valid '{key}'.");
}
