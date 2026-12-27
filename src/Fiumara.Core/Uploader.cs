using System.Buffers;
using System.Diagnostics;
using System.Net;
using Fiumara.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

internal sealed partial class Uploader(PieceManager pieces, PieceStorage storage, ILogger<Uploader> logger)
{
    public const int MaxBlockLength = 16 * 1024;
    // What we tell the peers. We keep more, because some ask for more all the same: aria2 for up to 256.
    public const int AnnouncedRequests = 250;
    public const int MaxQueuedRequests = 2 * AnnouncedRequests;
    // A peer that asks for a block in each of many pieces asks for the hashes of each of them too
    public const int MaxQueuedHashRequests = MaxQueuedRequests;
    public const int MaxMessagesInFlight = 4;

    public async Task OnRequestAsync(PeerConnection peer, PeerState state, BlockRequest request)
    {
        if (Validate(request) is { } problem)
        {
            Log.InvalidRequest(logger, peer.Endpoint, request.PieceIndex, request.Offset, request.Length, problem);
            peer.Disconnect(DisconnectReason.Misbehaved);
            return;
        }

        if (!pieces.Has(request.PieceIndex))
        {
            Log.RequestForMissingPiece(logger, peer.Endpoint, request.PieceIndex);
            return;
        }

        if (state.AmChoking)
        {
            Log.RequestWhileChoked(logger, peer.Endpoint, request.PieceIndex, request.Offset);
            return;
        }

        if (state.IncomingRequests.Count >= MaxQueuedRequests || state.IncomingRequests.Contains(request))
        {
            Log.RequestIgnored(logger, peer.Endpoint, request.PieceIndex, request.Offset);
            return;
        }

        state.IncomingRequests.Add(request);
        await ServeAsync(peer, state);
    }

    public void OnCancel(PeerState state, BlockRequest request) => state.IncomingRequests.Remove(request);

    // BEP 52: a peer always gets an answer, and one that we choke can ask too. But the hashes of the blocks are not in
    // memory, and we do not read the disk for a peer that we choke.
    public async Task OnHashRequestAsync(PeerConnection peer, PeerState state, HashRequest request)
    {
        if (state.IncomingHashRequests.Count >= MaxQueuedHashRequests || FindTree(request) is not { } found
            || state.AmChoking && found.Tree.PiecesFor(request).Count > 0)
        {
            Log.HashesRefused(logger, peer.Endpoint, request.Layer, request.Index, request.Count);
            peer.RefuseHashes(request);
            return;
        }

        state.IncomingHashRequests.Enqueue(request);
        await ServeAsync(peer, state);
    }

    public async Task OnBlockSentAsync(PeerConnection peer, PeerState state, int length)
    {
        state.BytesSent += length;
        await OnMessageSentAsync(peer, state);
    }

    public async Task OnMessageSentAsync(PeerConnection peer, PeerState state)
    {
        Debug.Assert(state.MessagesInFlight > 0, $"Peer {peer.Endpoint} sent a message that was never handed to it.");
        state.MessagesInFlight--;
        await ServeAsync(peer, state);
    }

    // Two files with the same content have the same root, and we may have only one of them
    private (HashTree Tree, int FirstPiece)? FindTree(HashRequest request)
    {
        foreach (var (tree, firstPiece) in pieces.TreesOf(request.Root))
        {
            if (!tree.CanGive(request))
                continue;
            var (first, count) = tree.PiecesFor(request);
            if (Enumerable.Range(firstPiece + first, count).All(pieces.Has))
                return (tree, firstPiece);
        }

        return null;
    }

    private async Task ServeHashesAsync(PeerConnection peer, HashRequest request)
    {
        var (tree, firstPiece) = FindTree(request)!.Value;
        var (first, count) = tree.PiecesFor(request);
        var leaves = new List<byte>();
        for (var i = firstPiece + first; i < firstPiece + first + count; i++)
        {
            var size = (int)pieces.GetPiece(i).Size;
            using var piece = MemoryPool<byte>.Shared.Rent(size);
            await storage.ReadBlockAsync(i, 0, piece.Memory[..size]);
            leaves.AddRange(HashTree.HashBlocks(piece.Memory.Span[..size]));
        }

        peer.SendHashes(request, tree.Give(request, [.. leaves]));
        Log.HashesServed(logger, peer.Endpoint, request.Layer, request.Index, request.Count);
    }

    private async Task ServeAsync(PeerConnection peer, PeerState state)
    {
        while (state.MessagesInFlight < MaxMessagesInFlight && state.IncomingHashRequests.TryDequeue(out var hashes))
        {
            await ServeHashesAsync(peer, hashes);
            state.MessagesInFlight++;
        }

        while (state.MessagesInFlight < MaxMessagesInFlight && state.IncomingRequests.Count > 0)
        {
            var request = state.IncomingRequests[0];
            state.IncomingRequests.RemoveAt(0);
            var block = MemoryPool<byte>.Shared.Rent(request.Length);
            await storage.ReadBlockAsync(request.PieceIndex, request.Offset, block.Memory[..request.Length]);
            peer.SendPiece(request.PieceIndex, request.Offset, block, request.Length);
            state.MessagesInFlight++;
            Log.BlockServed(logger, peer.Endpoint, request.PieceIndex, request.Offset, request.Length);
        }
    }

    private string? Validate(BlockRequest request)
    {
        if (request.PieceIndex < 0 || request.PieceIndex >= pieces.PieceCount)
            return "there is no such piece";
        if (request.Length <= 0 || request.Length > MaxBlockLength)
            return $"a block is 1 to {MaxBlockLength} bytes";
        // We never ask for the padding, but other clients do
        var piece = pieces.GetPiece(request.PieceIndex);
        if (request.Offset < 0 || (long)request.Offset + request.Length > piece.Size + piece.Padding)
            return "the block falls outside the piece";
        return null;
    }

    private static partial class Log
    {
        [LoggerMessage(4001, LogLevel.Warning,
            "Peer {Endpoint} requested the block at offset {Offset} of piece {PieceIndex} ({Length} bytes), but {Problem}. Disconnecting.")]
        public static partial void InvalidRequest(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset, int length, string problem);

        [LoggerMessage(4002, LogLevel.Debug,
            "Ignoring the request of peer {Endpoint} for offset {Offset} of piece {PieceIndex}: we are choking it.")]
        public static partial void RequestWhileChoked(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset);

        [LoggerMessage(4003, LogLevel.Debug,
            "Ignoring the request of peer {Endpoint} for offset {Offset} of piece {PieceIndex}: it is already queued or the queue is full.")]
        public static partial void RequestIgnored(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset);

        [LoggerMessage(4004, LogLevel.Trace,
            "Sending the block at offset {Offset} of piece {PieceIndex} ({Length} bytes) to peer {Endpoint}.")]
        public static partial void BlockServed(ILogger logger, IPEndPoint endpoint, int pieceIndex, int offset, int length);

        [LoggerMessage(4005, LogLevel.Trace,
            "Sending {Count} hashes from {Index} of layer {Layer} to peer {Endpoint}.")]
        public static partial void HashesServed(ILogger logger, IPEndPoint endpoint, int layer, int index, int count);

        [LoggerMessage(4006, LogLevel.Debug,
            "Refusing the {Count} hashes from {Index} of layer {Layer} that peer {Endpoint} asked for.")]
        public static partial void HashesRefused(ILogger logger, IPEndPoint endpoint, int layer, int index, int count);

        [LoggerMessage(4007, LogLevel.Debug,
            "Ignoring the request of peer {Endpoint} for piece {PieceIndex}: we do not have it.")]
        public static partial void RequestForMissingPiece(ILogger logger, IPEndPoint endpoint, int pieceIndex);
    }
}
