using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Fiumara.Core.Events;
using Fiumara.Core.Protocol;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

// Why a connection ended, as far as we can tell: it decides whether, and when, we call the peer again
public enum DisconnectReason
{
    Lost,           // nobody gave a reason: the peer or the network closed the connection
    Silent,         // it sent nothing, not even a keep-alive, for too long
    Unreachable,    // the call or the handshake failed
    Misbehaved,     // it broke the protocol, or sent or asked for blocks that make no sense: a bug, for all we know
    SentWrongData,  // the hash proves it: the only reason for a ban
    Snubbing,       // it left our requests unanswered for too long
    Idle,           // no block went either way for too long: the connection was of no use to either side
    Self,           // the peer was us
    DuplicatePeerId // the peer is already connected through another address
}

// The second info hash is the one of version 2, for a torrent that has it
public partial class PeerConnection(IPEndPoint endpoint, byte[] infoHash, string peerId,
    ChannelWriter<EngineEvent> engineChannel, int piecesCount, TimeSpan peerTimeout, ILogger<PeerConnection> logger,
    byte[]? infoHashV2 = null) : IDisposable
{
    public IPEndPoint Endpoint => endpoint;

    // Settled once the peer is connected
    public bool SpeaksVersion2 { get; private set; } =
        infoHashV2 is not null && infoHash.AsSpan().SequenceEqual(infoHashV2);
    public bool KnowsExtensions { get; private set; }

    private TcpClient? _tcpClient;
    private NetworkStream?_stream;
    private CancellationTokenSource? _cts;
    private readonly ChannelWriter<EngineEvent>? _engineChannel = engineChannel;
    private readonly ILogger<PeerConnection> _logger = logger;
    private readonly Channel<PeerMessage> _outbox =
        Channel.CreateUnbounded<PeerMessage>(new UnboundedChannelOptions { SingleReader = true });

    public async Task ConnectAsync(TimeSpan connectTimeout, TimeSpan handshakeTimeout,
        CancellationToken externalToken = default)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(externalToken);
        _tcpClient = new TcpClient();
        _stream = await WithinAsync(connectTimeout, "answer to our call", async token =>
        {
            await _tcpClient.ConnectAsync(endpoint.Address, endpoint.Port, token);
            return _tcpClient.GetStream();
        });

        var remotePeerId = await WithinAsync(handshakeTimeout, "handshake", PerformHandshakeAsync);

        Log.Connected(_logger, endpoint);
        Start(remotePeerId);
    }

    // Every wait of the call has a limit of its own: a peer that drops our call never refuses it either, and the system
    // would wait over a minute before giving up
    private async Task<T> WithinAsync<T>(TimeSpan timeout, string awaited, Func<CancellationToken, Task<T>> step)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(_cts!.Token);
        deadline.CancelAfter(timeout);
        try
        {
            return await step(deadline.Token);
        }
        catch (OperationCanceledException) when (!_cts.IsCancellationRequested)
        {
            throw new TimeoutException($"No {awaited} within {timeout}.");
        }
    }

    // A connection the peer opened: the listener has already exchanged the handshakes on it
    public void StartInbound(TcpClient client, byte[] remotePeerId, bool knowsExtensions)
    {
        KnowsExtensions = knowsExtensions;
        _cts = new CancellationTokenSource();
        _tcpClient = client;
        _stream = client.GetStream();

        Log.ConnectedToUs(_logger, endpoint);
        Start(remotePeerId);
    }

    // From the handshake on, both directions speak the same protocol
    private void Start(byte[] remotePeerId)
    {
        var token = _cts!.Token;
        _engineChannel!.TryWrite(new PeerConnected(this, remotePeerId));
        Volatile.Write(ref _lastWrite, Stopwatch.GetTimestamp());
        _ = Task.Run(() => ReceiveMessageAsync(token));
        _ = Task.Run(() => WriteLoopAsync(token), token);
        _ = Task.Run(() => KeepAliveLoopAsync(peerTimeout / 2, token), token);
    }

    private async Task<byte[]> PerformHandshakeAsync(CancellationToken cancellationToken)
    {
        // With the info hash of version 2 we have already said that we know it
        var reserved = PeerMessageCodec.KnowsExtensions;
        if (infoHashV2 is not null && !SpeaksVersion2)
            reserved |= PeerMessageCodec.KnowsVersion2;
        await _stream!.WriteAsync(
            PeerMessageCodec.EncodeHandshake(infoHash, Encoding.ASCII.GetBytes(peerId), reserved), cancellationToken);

        var responseBuffer = new byte[PeerMessageCodec.HandshakeLength];
        await _stream.ReadExactlyAsync(responseBuffer, cancellationToken);

        // A peer that knows version 2 as well may answer with that info hash
        SpeaksVersion2 = PeerMessageCodec.TryDecodeHandshake(responseBuffer, infoHashV2, out var remotePeerId, out _);
        if (!SpeaksVersion2
            && !PeerMessageCodec.TryDecodeHandshake(responseBuffer, infoHash, out remotePeerId, out var error))
            throw new InvalidDataException($"Invalid handshake from peer: {error}");

        KnowsExtensions = (PeerMessageCodec.ReservedBits(responseBuffer) & PeerMessageCodec.KnowsExtensions) != 0;
        return remotePeerId!;
    }

    private async Task ReceiveMessageAsync(CancellationToken cancellationToken)
    {
        // Rearmed before each message: a keep-alive is enough to show the peer is still there
        using var silence = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        try
        {
            var lengthBuffer = new byte[4];
            var blockFrame = new byte[PeerMessageCodec.BlockFrameLength];
            while (!cancellationToken.IsCancellationRequested && _stream is { CanRead: true })
            {
                silence.CancelAfter(peerTimeout);
                await _stream.ReadExactlyAsync(lengthBuffer, silence.Token);
                var messageLength = BinaryPrimitives.ReadUInt32BigEndian(lengthBuffer);
                switch (messageLength)
                {
                    case 0:
                        continue;
                    case > PeerMessageCodec.MaxFrameLength:
                        Log.FrameTooLarge(_logger, endpoint, messageLength, PeerMessageCodec.MaxFrameLength);
                        Disconnect(DisconnectReason.Misbehaved);
                        return;
                }

                // The codec copies what it keeps, so each message can overwrite the one before
                var frame = messageLength <= blockFrame.Length
                    ? blockFrame.AsMemory(0, (int)messageLength)
                    : new byte[messageLength];
                await _stream.ReadExactlyAsync(frame, silence.Token);

                if (!PeerMessageCodec.TryDecode(frame.Span, out var decodedMessage, out var error))
                {
                    Log.MalformedMessage(_logger, endpoint, error);
                    Disconnect(DisconnectReason.Misbehaved);
                    return;
                }

                EngineEvent? engineEvent = decodedMessage switch
                {
                    PeerMessage.Choke => new ChokeStateChanged(this, true),
                    PeerMessage.Unchoke => new ChokeStateChanged(this, false),
                    PeerMessage.Interested => new InterestedStateChanged(this, true),
                    PeerMessage.NotInterested => new InterestedStateChanged(this, false),
                    PeerMessage.Have have => OnHave(have.PieceIndex),
                    // Only the first message can be one (BEP 3), but aria2 sends another instead of many haves
                    PeerMessage.Bitfield bitfield => OnBitfield(bitfield.Bits),
                    PeerMessage.Piece piece =>
                        new BlockReceived(this, piece.PieceIndex, piece.Offset, piece.Block, piece.Length),
                    PeerMessage.Request request =>
                        new RequestReceived(this, new BlockRequest(request.PieceIndex, request.Offset, request.Length)),
                    PeerMessage.Cancel cancel =>
                        new CancelReceived(this, new BlockRequest(cancel.PieceIndex, cancel.Offset, cancel.Length)),
                    PeerMessage.HashesWanted m => new HashesRequested(this, m.Wanted),
                    PeerMessage.Hashes m => new HashesReceived(this, m.Wanted, m.Values),
                    PeerMessage.HashesRefused m => new HashesRefused(this, m.Wanted),
                    PeerMessage.Extended { Id: 0 } handshake => OnExtendedHandshake(handshake.Payload),
                    // We offer no extension yet: nobody has a reason to send us one of its messages
                    PeerMessage.KeepAlive or PeerMessage.Unknown or PeerMessage.Extended => null,
                    _ => throw new UnreachableException($"Unhandled message {decodedMessage}")
                };

                if (engineEvent is not null)
                    _engineChannel!.TryWrite(engineEvent);
            }
        }
        catch (EndOfStreamException)
        {
            Log.ClosedByPeer(_logger, endpoint);
        }
        catch (IOException e)
        {
            Log.ConnectionLost(_logger, endpoint, e.Message);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            Log.Silent(_logger, endpoint, peerTimeout);
            Disconnect(DisconnectReason.Silent);
        }
        catch (Exception e) when (e is OperationCanceledException or ObjectDisposedException)
        {
        }
        catch (Exception e)
        {
            Log.ReceiveFailed(_logger, endpoint, e);
        }
        finally
        {
            _engineChannel!.TryWrite(new PeerDisconnected(this));
        }
    }

    private EngineEvent? OnBitfield(byte[] bits)
    {
        if (!PeerMessageCodec.TryExpandBitfield(bits, piecesCount, out var pieces, out var error))
        {
            Log.InvalidBitfield(_logger, endpoint, error);
            Disconnect(DisconnectReason.Misbehaved);
            return null;
        }

        return new BitfieldReceived(this, pieces);
    }

    private EngineEvent? OnHave(int pieceIndex)
    {
        // The codec already guarantees pieceIndex >= 0: only the upper bound depends on the torrent
        if (pieceIndex >= piecesCount)
        {
            Log.HaveOutOfRange(_logger, endpoint, pieceIndex, piecesCount);
            Disconnect(DisconnectReason.Misbehaved);
            return null;
        }

        return new HaveReceived(this, pieceIndex);
    }

    // Not a reason to disconnect: without it we only miss the extensions of the peer
    private ExtendedHandshakeReceived? OnExtendedHandshake(byte[] payload)
    {
        if (ExtendedHandshake.TryDecode(payload, out var handshake))
            return new ExtendedHandshakeReceived(this, handshake);

        Log.InvalidExtendedHandshake(_logger, endpoint);
        return null;
    }

    public void SendHave(int pieceIndex) => Send(new PeerMessage.Have(pieceIndex));

    public void RequestBlock(int pieceIndex, int offset, int size) =>
        Send(new PeerMessage.Request(pieceIndex, offset, size));

    public void CancelBlock(int pieceIndex, int offset, int size) =>
        Send(new PeerMessage.Cancel(pieceIndex, offset, size));

    public void SendInterested(bool interested) =>
        Send(interested ? new PeerMessage.Interested() : new PeerMessage.NotInterested());

    public void SendChoke(bool choke) => Send(choke ? new PeerMessage.Choke() : new PeerMessage.Unchoke());

    public void SendBitfield(bool[] pieces) => Send(new PeerMessage.Bitfield(PeerMessageCodec.PackBitfield(pieces)));

    internal void SendExtendedHandshake(ExtendedHandshake handshake) =>
        Send(new PeerMessage.Extended(0, handshake.Encode()));

    // The write loop gives the block back
    public void SendPiece(int pieceIndex, int offset, IMemoryOwner<byte> block, int length) =>
        Send(new PeerMessage.Piece(pieceIndex, offset, block, length));

    public void RequestHashes(HashRequest request) => Send(new PeerMessage.HashesWanted(request));

    public void SendHashes(HashRequest request, byte[] hashes) => Send(new PeerMessage.Hashes(request, hashes));

    public void RefuseHashes(HashRequest request) => Send(new PeerMessage.HashesRefused(request));

    private void Send(PeerMessage message) => _outbox.Writer.TryWrite(message);

    private async Task WriteLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            var output = new ArrayBufferWriter<byte>();
            await foreach (var message in _outbox.Reader.ReadAllAsync(cancellationToken))
            {
                output.ResetWrittenCount();
                PeerMessageCodec.Encode(message, output);
                (message as PeerMessage.Piece)?.Block.Dispose();
                await _stream!.WriteAsync(output.WrittenMemory, cancellationToken);
                Volatile.Write(ref _lastWrite, Stopwatch.GetTimestamp());
                if (message is PeerMessage.Piece piece)
                    _engineChannel!.TryWrite(new BlockSent(this, piece.Length));
                else if (message is PeerMessage.Hashes)
                    _engineChannel!.TryWrite(new HashesSent(this));
            }
        }
        catch (Exception e) when (e is OperationCanceledException or ObjectDisposedException)
        {
        }
        catch (Exception e)
        {
            Log.WriteFailed(_logger, endpoint, e.Message);
            Disconnect(DisconnectReason.Lost);
        }
    }

    private long _lastWrite;

    // Called with half the time we give the peer to show it is still there: a peer with the same rule never drops us
    private async Task KeepAliveLoopAsync(TimeSpan interval, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                var quiet = Stopwatch.GetElapsedTime(Volatile.Read(ref _lastWrite));
                if (quiet >= interval)
                {
                    Send(new PeerMessage.KeepAlive());
                    quiet = TimeSpan.Zero;
                }
                await Task.Delay(interval - quiet, cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    // The receive loop, the write loop and the engine can all disconnect the peer at once: the first reason given wins,
    // and Lost is no reason at all, so any other replaces it
    private int _disconnectReason = (int)DisconnectReason.Lost;
    public DisconnectReason DisconnectReason => (DisconnectReason)Volatile.Read(ref _disconnectReason);

    private int _disposed;
    public void Disconnect(DisconnectReason reason)
    {
        Interlocked.CompareExchange(ref _disconnectReason, (int)reason, (int)DisconnectReason.Lost);
        if(Volatile.Read(ref _disposed) == 1)
            return;
        _outbox.Writer.TryComplete();
        try { _cts?.Cancel(); }
        catch (ObjectDisposedException) { }

    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
        _outbox.Writer.TryComplete();
        _cts?.Cancel();
        _cts?.Dispose();
        _tcpClient?.Dispose();
        _stream?.Dispose();
    }

    private static partial class Log
    {
        [LoggerMessage(3001, LogLevel.Information, "Connected to peer {Endpoint}.")]
        public static partial void Connected(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(3002, LogLevel.Warning,
            "Peer {Endpoint} announced a {Length}-byte message, more than the {MaxLength} allowed. Disconnecting.")]
        public static partial void FrameTooLarge(ILogger logger, IPEndPoint endpoint, uint length, int maxLength);

        [LoggerMessage(3003, LogLevel.Warning, "Peer {Endpoint} sent a malformed message: {Error} Disconnecting.")]
        public static partial void MalformedMessage(ILogger logger, IPEndPoint endpoint, string error);

        [LoggerMessage(3005, LogLevel.Information, "Peer {Endpoint} closed the connection.")]
        public static partial void ClosedByPeer(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(3006, LogLevel.Information, "Lost the connection to peer {Endpoint}: {Reason}")]
        public static partial void ConnectionLost(ILogger logger, IPEndPoint endpoint, string reason);

        [LoggerMessage(3007, LogLevel.Error, "Receiving from peer {Endpoint} failed.")]
        public static partial void ReceiveFailed(ILogger logger, IPEndPoint endpoint, Exception exception);

        [LoggerMessage(3008, LogLevel.Warning, "Peer {Endpoint} sent an invalid bitfield: {Error} Disconnecting.")]
        public static partial void InvalidBitfield(ILogger logger, IPEndPoint endpoint, string error);

        [LoggerMessage(3009, LogLevel.Warning,
            "Peer {Endpoint} announced piece {PieceIndex}, but the torrent has {PieceCount} pieces. Disconnecting.")]
        public static partial void HaveOutOfRange(ILogger logger, IPEndPoint endpoint, int pieceIndex, int pieceCount);

        [LoggerMessage(3010, LogLevel.Information, "Writing to peer {Endpoint} failed: {Reason}")]
        public static partial void WriteFailed(ILogger logger, IPEndPoint endpoint, string reason);

        [LoggerMessage(3011, LogLevel.Information, "Peer {Endpoint} connected to us.")]
        public static partial void ConnectedToUs(ILogger logger, IPEndPoint endpoint);

        [LoggerMessage(3012, LogLevel.Information, "Peer {Endpoint} sent nothing for {Timeout}. Disconnecting.")]
        public static partial void Silent(ILogger logger, IPEndPoint endpoint, TimeSpan timeout);

        [LoggerMessage(3013, LogLevel.Debug, "Ignoring the extended handshake of peer {Endpoint}: we cannot read it.")]
        public static partial void InvalidExtendedHandshake(ILogger logger, IPEndPoint endpoint);
    }
}