using System.Buffers;
using System.Threading.Channels;
using Fiumara.Core.Events;

namespace Fiumara.Core.Storage;

// The only one that touches the files of a torrent while it runs. The loop leaves a job here and goes on, and the
// outcome comes back as an event.
internal sealed class DiskWorker(PieceStorage storage, ChannelWriter<EngineEvent> events)
{
    private readonly Channel<(Func<Task> Do, bool IsWrite)> _jobs = Channel.CreateUnbounded<(Func<Task>, bool)>();
    private readonly Queue<Func<Task>> _reads = [];
    private readonly Queue<Func<Task>> _writes = [];
    private Task _work = Task.CompletedTask;
    private volatile bool _stopping;

    public void Start() => _work = Task.Run(WorkAsync);

    // The data must not change until PieceWritten comes back
    public void WritePiece(int pieceIndex, ReadOnlyMemory<byte> data) => _jobs.Writer.TryWrite((async () =>
    {
        await storage.WritePieceAsync(pieceIndex, data);
        events.TryWrite(new PieceWritten(pieceIndex));
    }, IsWrite: true));

    public void ReadBlock(PeerConnection peer, BlockRequest request) => _jobs.Writer.TryWrite((async () =>
    {
        var block = MemoryPool<byte>.Shared.Rent(request.Length);
        await storage.ReadBlockAsync(request.PieceIndex, request.Offset, block.Memory[..request.Length]);
        events.TryWrite(new BlockRead(peer, request, block));
    }, IsWrite: false));

    // The hashes of the blocks are not kept anywhere: they are calculated again from the pieces
    public void ReadHashes(PeerConnection peer, HashRequest request, HashTree tree, IReadOnlyList<Piece> pieces) =>
        _jobs.Writer.TryWrite((async () =>
        {
            var leaves = new List<byte>();
            foreach (var piece in pieces)
            {
                using var buffer = MemoryPool<byte>.Shared.Rent((int)piece.Size);
                var data = buffer.Memory[..(int)piece.Size];
                await storage.ReadBlockAsync(piece.Index, 0, data);
                leaves.AddRange(HashTree.HashBlocks(data.Span));
            }

            events.TryWrite(new HashesRead(peer, request, tree.Give(request, [.. leaves])));
        }, IsWrite: false));

    // Finishes the writes, because they are good pieces, and drops the reads: nobody is left to send them to
    public async Task StopAsync()
    {
        _stopping = true;
        _jobs.Writer.TryComplete();
        await _work;
    }

    // One read, then one write: behind a slow disk the writes pile up, and a peer must not wait for all of them
    private async Task WorkAsync()
    {
        try
        {
            while (_reads.Count + _writes.Count > 0 || await _jobs.Reader.WaitToReadAsync())
            {
                while (_jobs.Reader.TryRead(out var job))
                    (job.IsWrite ? _writes : _reads).Enqueue(job.Do);

                if (_reads.TryDequeue(out var read) && !_stopping)
                    await read();
                if (_writes.TryDequeue(out var write))
                    await write();
            }
        }
        catch (Exception e)
        {
            // It ends the torrent, so what is left in the queues has no use
            events.TryWrite(new DiskFailed(e));
        }
    }
}
