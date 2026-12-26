using Microsoft.Win32.SafeHandles;

namespace Fiumara.Core.Storage;

// Where verified pieces end up on disk. A piece can cover several files, and only this class knows it.
// Used only from the event loop.
internal sealed class PieceStorage(IReadOnlyList<StoredFile> files, long pieceLength) : IDisposable
{
    private readonly FileMap _map = new(files.Select(f => f.Length));
    private readonly SafeFileHandle?[] _handles = new SafeFileHandle?[files.Count];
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
            await RandomAccess.WriteAsync(OpenToWrite(part.File), data[..part.Length], part.Offset, cancellationToken);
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
            var handle = Open(part.File, FileMode.Open);
            var read = 0;
            while (read < part.Length)
            {
                var count = await RandomAccess.ReadAsync(handle, block[read..part.Length], part.Offset + read,
                    cancellationToken);
                if (count == 0)
                    throw new EndOfStreamException($"{files[part.File].FullPath} ends inside piece {pieceIndex}.");
                read += count;
            }

            block = block[part.Length..];
        }
    }

    // The pieces an earlier run may have left: the files are long enough to hold them, whatever is inside
    public IEnumerable<int> PiecesOnDisk()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var onDisk = files.Select(f => File.Exists(f.FullPath) ? new FileInfo(f.FullPath).Length : 0).ToArray();
        for (var i = 0; i * pieceLength < _map.TotalLength; i++)
        {
            var size = (int)Math.Min(pieceLength, _map.TotalLength - i * pieceLength);
            if (_map.Locate(i * pieceLength, size).All(part => onDisk[part.File] >= part.Offset + part.Length))
                yield return i;
        }
    }

    // No piece has a part in them, so no write would ever create them
    public void CreateEmptyFiles()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        foreach (var file in files.Where(f => f.Length == 0 && !File.Exists(f.FullPath)))
        {
            Directory.CreateDirectory(Path.GetDirectoryName(file.FullPath)!);
            File.Create(file.FullPath).Dispose();
        }
    }

    private SafeFileHandle OpenToWrite(int file)
    {
        if (_handles[file] is null)
            Directory.CreateDirectory(Path.GetDirectoryName(files[file].FullPath)!);
        return Open(file, FileMode.OpenOrCreate);
    }

    private SafeFileHandle Open(int file, FileMode mode) => _handles[file] ??= File.OpenHandle(files[file].FullPath,
        mode, FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.Asynchronous);

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        foreach (var handle in _handles)
            handle?.Dispose();
    }
}
