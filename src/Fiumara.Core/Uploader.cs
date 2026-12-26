using System.Buffers;
using System.Diagnostics;
using System.Net;
using Fiumara.Core.Storage;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

internal sealed partial class Uploader(PieceManager pieces, DiskWorker disk, ILogger<Uploader> logger)
{
    public const int MaxBlockLength = 16 * 1024;
    // What we tell the peers. We keep more, because some ask for more all the same: aria2 for up to 256.
    public const int AnnouncedRequests = 250;
    public const int MaxQueuedRequests = 2 * AnnouncedRequests;
    // A peer that asks for a block in each of many pieces asks for the hashes of each of them too
    public const int MaxQueuedHashRequests = MaxQueuedRequests;
    public const int MaxMessagesInFlight = 4;

    public void OnRequest(PeerConnection peer, PeerState state, BlockRequest request)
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

        if (state.IncomingRequests.Count >= MaxQueuedRequests || state.IncomingRequests.Contains(request)
            || state.BeingRead.Contains(request))
        {
            Log.RequestIgnored(logger, peer.Endpoint, request.PieceIndex, request.Offset);
            return;
        }

        state.IncomingRequests.Add(request);
        Serve(peer, state);
    }

    public void OnCancel(PeerState state, BlockRequest request)
    {
        state.IncomingRequests.Remove(request);
        state.BeingRead.Remove(request);
    }

    // BEP 52: a peer always gets an answer, and one that we choke can ask too. But the hashes of the blocks are not in
    // memory, and we do not read the disk for a peer that we choke.
    public void OnHashRequest(PeerConnection peer, PeerState state, HashRequest request)
    {
        if (state.IncomingHashRequests.Count >= MaxQueuedHashRequests || FindTree(request) is not { } found
            || state.AmChoking && found.Tree.PiecesFor(request).Count > 0)
        {
            Log.HashesRefused(logger, peer.Endpoint, request.Layer, request.Index, request.Count);
            peer.RefuseHashes(request);
            return;
        }

        state.IncomingHashRequests.Enqueue(request);
        Serve(peer, state);
    }

    // While the disk was reading, the peer may have cancelled the request, or we may have choked it
    public void OnBlockRead(PeerConnection peer, PeerState state, BlockRequest request, IMemoryOwner<byte> block)
    {
        if (!state.BeingRead.Remove(request))
        {
            block.Dispose();
            state.MessagesInFlight--;
            Serve(peer, state);
            return;
        }

        peer.SendPiece(request.PieceIndex, request.Offset, block, request.Length);
        Log.BlockServed(logger, peer.Endpoint, request.PieceIndex, request.Offset, request.Length);
    }

    public void OnHashesRead(PeerConnection peer, HashRequest request, byte[] hashes)
    {
        peer.SendHashes(request, hashes);
        Log.HashesServed(logger, peer.Endpoint, request.Layer, request.Index, request.Count);
    }

    public void OnBlockSent(PeerConnection peer, PeerState state, int length)
    {
        state.BytesSent += length;
        OnMessageSent(peer, state);
    }

    public void OnMessageSent(PeerConnection peer, PeerState state)
    {
        Debug.Assert(state.MessagesInFlight > 0, $"Peer {peer.Endpoint} sent a message that was never handed to it.");
        state.MessagesInFlight--;
        Serve(peer, state);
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

    private void Serve(PeerConnection peer, PeerState state)
    {
        while (state.MessagesInFlight < MaxMessagesInFlight && state.IncomingHashRequests.TryDequeue(out var hashes))
        {
            var (tree, firstPiece) = FindTree(hashes)!.Value;
            var (first, count) = tree.PiecesFor(hashes);
            disk.ReadHashes(peer, hashes, tree,
                [.. Enumerable.Range(firstPiece + first, count).Select(pieces.GetPiece)]);
            state.MessagesInFlight++;
        }

        while (state.MessagesInFlight < MaxMessagesInFlight && state.IncomingRequests.Count > 0)
        {
            var request = state.IncomingRequests[0];
            state.IncomingRequests.RemoveAt(0);
            state.BeingRead.Add(request);
            disk.ReadBlock(peer, request);
            state.MessagesInFlight++;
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
