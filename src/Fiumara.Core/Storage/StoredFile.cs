namespace Fiumara.Core.Storage;

// A file of a torrent at its place on disk. Padding has none: it is never written.
internal readonly record struct StoredFile(string FullPath, long Length, bool IsPadding = false)
{
    // The path is the file itself when the torrent has only one, and the folder for all of them when it has more
    public static IReadOnlyList<StoredFile> Place(TorrentInfo torrent, string downloadPath)
    {
        if (torrent.IsSingleFile)
            return [new StoredFile(downloadPath, torrent.Files[0].Length)];

        var folder = Path.EndsInDirectorySeparator(downloadPath)
            ? downloadPath
            : downloadPath + Path.DirectorySeparatorChar;
        // Whatever the case: on Windows and on most Macs it makes no difference to the file
        var taken = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var files = new List<StoredFile>();
        foreach (var file in torrent.Files)
        {
            if (file.IsPadding)
            {
                files.Add(new StoredFile("", file.Length, IsPadding: true));
                continue;
            }

            var path = Path.GetFullPath(Path.Combine(folder, file.Path));
            // The names come from a stranger: "../x" would write outside the folder
            if (!path.StartsWith(folder, StringComparison.Ordinal) || Path.EndsInDirectorySeparator(path))
                throw new InvalidDataException("A file of this torrent would end up outside its folder.");
            if (!taken.Add(path))
                throw new InvalidDataException("Two files of this torrent would end up in the same place.");
            files.Add(new StoredFile(path, file.Length));
        }

        return files;
    }
}
