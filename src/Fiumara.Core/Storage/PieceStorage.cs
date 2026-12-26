using Microsoft.Win32.SafeHandles;

namespace Fiumara.Core.Storage;

// Where verified pieces end up on disk. Currently a single file, where piece i starts at i * pieceLength;
// multi-file torrents will map a piece onto the files it spans here, without the rest of the library noticing.
// Used only from the event loop, except that several pieces can be read at once.
internal sealed class PieceStorage(string path, long pieceLength) : IDisposable
{
    // Lazy because several reads can be the first at once, and only one of them may open the file
    private readonly Lazy<SafeFileHandle> _handle = new(() => File.OpenHandle(path, FileMode.OpenOrCreate,
        FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.Asynchronous));
    private bool _disposed;

    // The file is opened at the first write or read, so that building a TorrentHandle touches nothing on disk
    public async Task WritePieceAsync(int pieceIndex, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(pieceIndex);
        ArgumentOutOfRangeException.ThrowIfGreaterThan((long)data.Length, pieceLength, nameof(data));

        // A positional write: no shared file position to Seek, so writes never depend on each other's order
        await RandomAccess.WriteAsync(Handle, data, pieceIndex * pieceLength, cancellationToken);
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

        var position = pieceIndex * pieceLength + offset;
        var read = 0;
        while (read < block.Length)
        {
            var count = await RandomAccess.ReadAsync(Handle, block[read..], position + read, cancellationToken);
            if (count == 0)
                throw new EndOfStreamException($"The file ends inside the block at offset {offset} of piece {pieceIndex}.");
            read += count;
        }
    }

    // What an earlier run left on disk: 0 when there is no file yet
    public long ExistingLength()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return File.Exists(path) ? new FileInfo(path).Length : 0;
    }

    private SafeFileHandle Handle => _handle.Value;

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        if (_handle.IsValueCreated) _handle.Value.Dispose();
    }
}
