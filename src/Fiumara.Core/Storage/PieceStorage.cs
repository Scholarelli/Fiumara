using Microsoft.Win32.SafeHandles;

namespace Fiumara.Core.Storage;

// Where verified pieces end up on disk. A piece can cover several files, and only this class knows it.
// Not thread-safe: the event loop uses it during the check, and from then on only the DiskWorker does.
internal sealed class PieceStorage(IReadOnlyList<StoredFile> files, long pieceLength, int maxOpenFiles = 40)
    : IDisposable
{
    private readonly FileMap _map = new(files.Select(f => f.Length));
    // The one unused for longest comes first
    private readonly OrderedDictionary<int, SafeFileHandle> _open = [];
    private bool _disposed;

    // A file is opened at the first write or read, so that building a TorrentHandle touches nothing on disk
    public async Task WritePieceAsync(int pieceIndex, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(pieceIndex);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((long)data.Length, pieceLength, nameof(data));

        foreach (var part in _map.Locate(pieceIndex * pieceLength, data.Length))
        {
            // A positional write: no shared file position to Seek, so writes never depend on each other's order
            if (!files[part.File].IsPadding)
                await RandomAccess.WriteAsync(OpenToWrite(part.File), data[..part.Length], part.Offset,
                    cancellationToken);
            data = data[part.Length..];
        }
    }

    // Fills the whole block
    public async Task ReadBlockAsync(int pieceIndex, int offset, Memory<byte> block,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(pieceIndex);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ArgumentOutOfRangeException.ThrowIfZero(block.Length, nameof(block));
        ArgumentOutOfRangeException.ThrowIfGreaterThan((long)offset + block.Length, pieceLength, nameof(block));

        foreach (var part in _map.Locate(pieceIndex * pieceLength + offset, block.Length))
        {
            var target = block[..part.Length];
            block = block[part.Length..];
            if (files[part.File].IsPadding)
            {
                target.Span.Clear();
                continue;
            }

            var handle = Open(part.File, FileMode.Open);
            var read = 0;
            while (read < target.Length)
            {
                var count = await RandomAccess.ReadAsync(handle, target[read..], part.Offset + read, cancellationToken);
                if (count == 0)
                    throw new EndOfStreamException($"{files[part.File].FullPath} is shorter than it should be.");
                read += count;
            }
        }
    }

    // The pieces an earlier run may have left: the files are long enough to hold them, whatever is inside
    public IEnumerable<int> PiecesOnDisk()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var onDisk = files.Select(LengthOnDisk).ToArray();
        for (var i = 0; i * pieceLength < _map.TotalLength; i++)
        {
            var size = (int)Math.Min(pieceLength, _map.TotalLength - i * pieceLength);
            if (_map.Locate(i * pieceLength, size).All(part => onDisk[part.File] >= part.Offset + part.Length))
                yield return i;
        }
    }

    private static long LengthOnDisk(StoredFile file) =>
        file.IsPadding ? file.Length : File.Exists(file.FullPath) ? new FileInfo(file.FullPath).Length : 0;

    // No piece has a part in them, so no write would ever create them
    public void CreateEmptyFiles()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        foreach (var file in files.Where(f => f.Length == 0 && !f.IsPadding && !File.Exists(f.FullPath)))
        {
            Directory.CreateDirectory(Path.GetDirectoryName(file.FullPath)!);
            File.Create(file.FullPath).Dispose();
        }
    }

    private SafeFileHandle OpenToWrite(int file)
    {
        if (!_open.ContainsKey(file))
            Directory.CreateDirectory(Path.GetDirectoryName(files[file].FullPath)!);
        return Open(file, FileMode.OpenOrCreate);
    }

    // The system limits how many files we can have open, and every connection counts as one
    private SafeFileHandle Open(int file, FileMode mode)
    {
        if (!_open.Remove(file, out var handle))
        {
            if (_open.Count == maxOpenFiles)
            {
                _open.GetAt(0).Value.Dispose();
                _open.RemoveAt(0);
            }

            handle = File.OpenHandle(files[file].FullPath, mode, FileAccess.ReadWrite, FileShare.ReadWrite,
                FileOptions.Asynchronous);
        }

        _open.Add(file, handle);
        return handle;
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        foreach (var handle in _open.Values)
            handle.Dispose();
    }
}
