namespace Fiumara.Core;

using BencodeNET.Parsing;
using BencodeNET.Torrents;


// Path is where the file goes inside the folder of the torrent
public readonly record struct TorrentFile(string Path, long Length);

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


    public TorrentInfo? Parse(ReadOnlySpan<byte> data)
    {
        using var stream = new MemoryStream(data.ToArray());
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

        return new TorrentInfo(
            result.DisplayName,
            announceUris,
            result.Files?.Select(f => new TorrentFile(f.FullPath, f.FileSize)).ToArray()
                ?? [new TorrentFile(result.DisplayName, result.TotalSize)],
            result.TotalSize,
            result.OriginalInfoHashBytes,
            result.PieceSize,
            result.Pieces ?? []
        );
    }
}