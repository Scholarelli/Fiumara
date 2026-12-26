namespace Fiumara.Core;

using BencodeNET.Objects;
using BencodeNET.Parsing;
using BencodeNET.Torrents;


// Path is inside the folder of the torrent. Padding (BEP 47) is no real file, only zeros that fill up a piece.
public readonly record struct TorrentFile(string Path, long Length, bool IsPadding = false)
{
    // Only in version 2, and only when the file is not empty
    internal HashTree? Hashes { get; init; }
}

// Pieces has the SHA-1 of every piece, and is empty in version 2, where each file has hashes of its own
public readonly record struct TorrentInfo(
    string Name,
    IReadOnlyList<Uri> AnnounceList,
    IReadOnlyList<TorrentFile> Files,
    long TotalSize,
    IReadOnlyList<byte> InfoHash,
    long PieceLength,
    IReadOnlyList<byte> Pieces)
{
    public bool IsSingleFile => Files.Count == 1;
    public int PieceCount => (int)((TotalSize + PieceLength - 1) / PieceLength);
}

public class TorrentParser
{

    private static readonly BencodeParser Parser = new();


    // Null when there is no tracker to ask. Throws when the torrent makes no sense.
    public TorrentInfo? Parse(ReadOnlySpan<byte> data)
    {
        var bytes = data.ToArray();
        using var stream = new MemoryStream(bytes);
        var result = Parser.Parse<Torrent>(stream);
        if (result == null) return null;

        // For now we flatten the list for simplicity
        var rawTrackers = result.Trackers?.SelectMany(t => t).Distinct().ToList() ?? [];

        if(rawTrackers.Count == 0) return null;

        var announceUris = new List<Uri>();
        foreach (var tracker in rawTrackers)
        {
            if (Uri.TryCreate(tracker, UriKind.Absolute, out var uri))
                announceUris.Add(uri);
        }

        if (announceUris.Count == 0) return null;

        if (result.FileMode is TorrentFileMode.Unknown)
            return Version2.Read(Parser.Parse<BDictionary>(bytes), bytes, announceUris);

        return new TorrentInfo(
            result.DisplayName,
            announceUris,
            ReadFiles(result, bytes),
            result.TotalSize,
            result.OriginalInfoHashBytes,
            result.PieceSize,
            result.Pieces ?? []
        );
    }

    private static IReadOnlyList<TorrentFile> ReadFiles(Torrent torrent, byte[] bytes)
    {
        if (torrent.Files is null)
            return [new TorrentFile(torrent.DisplayName, torrent.TotalSize)];

        // BencodeNET does not give the attributes: we read them from the raw entries, which are in the same order
        var entries = Parser.Parse<BDictionary>(bytes).Get<BDictionary>("info").Get<BList>("files");
        return torrent.Files
            .Zip(entries.Cast<BDictionary>(), (f, entry) => new TorrentFile(f.FullPath, f.FileSize, IsPadding(entry)))
            .ToArray();
    }

    // One letter for each attribute, in any order
    private static bool IsPadding(BDictionary entry) => entry.Get<BString>("attr")?.ToString().Contains('p') ?? false;
}
