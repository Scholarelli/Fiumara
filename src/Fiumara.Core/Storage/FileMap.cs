namespace Fiumara.Core.Storage;

internal readonly record struct FilePart(int File, long Offset, int Length);

// To the pieces, the files of a torrent are one long stream of bytes, one file after the other. This finds the parts of
// the files that a range of the stream covers.
internal sealed class FileMap
{
    private readonly long[] _lengths;

    public FileMap(IEnumerable<long> lengths)
    {
        _lengths = [.. lengths];
        foreach (var length in _lengths)
            ArgumentOutOfRangeException.ThrowIfNegative(length);
        TotalLength = _lengths.Sum();
    }

    public long TotalLength { get; }

    public IEnumerable<FilePart> Locate(long position, int length)
    {
        var end = position + length;
        ArgumentOutOfRangeException.ThrowIfNegative(position);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(end, TotalLength);

        long fileStart = 0;
        for (var file = 0; fileStart < end; file++)
        {
            var fileEnd = fileStart + _lengths[file];
            var from = Math.Max(position, fileStart);
            var to = Math.Min(end, fileEnd);
            if (from < to)
                yield return new FilePart(file, from - fileStart, (int)(to - from));
            fileStart = fileEnd;
        }
    }
}
