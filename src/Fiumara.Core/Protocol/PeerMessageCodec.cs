using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.Resources;

namespace Fiumara.Core.Protocol;

internal static class PeerMessageCodec
{
    // a peer announcing more is broken or malicious, and must be refused before allocating anything
    internal const int MaxFrameLength = 1024 * 1024;

    // A block after its id, piece index and offset: only the bitfield of a huge torrent is longer
    internal const int BlockFrameLength = 9 + 16 * 1024;

    internal const int HandshakeLength = 68;

    // Everything before the peer id: protocol name, reserved bytes and info hash
    internal const int HandshakeHeaderLength = 48;
    internal const int PeerIdLength = HandshakeLength - HandshakeHeaderLength;

    // Preceded on the wire by its own length, 19
    private static ReadOnlySpan<byte> ProtocolName => "BitTorrent protocol"u8;

    private const byte ChokeId = 0;
    private const byte UnchokeId = 1;
    private const byte InterestedId = 2;
    private const byte NotInterestedId = 3;
    private const byte HaveId = 4;
    private const byte BitfieldId = 5;
    private const byte RequestId = 6;
    private const byte PieceId = 7;
    private const byte CancelId = 8;
    private const byte ExtendedId = 20;
    private const byte HashRequestId = 21;
    private const byte HashesId = 22;
    private const byte HashRejectId = 23;

    // The root of the file and four fields
    private const int HashRequestLength = HashTree.HashLength + 4 * 4;

    private static readonly Dictionary<byte, int> FixedPayloadLength = new()
    {
        [ChokeId] = 0, [UnchokeId] = 0, [InterestedId] = 0, [NotInterestedId] = 0,
        [HaveId] = 4,
        [RequestId] = 12, [CancelId] = 12,
        [HashRequestId] = HashRequestLength, [HashRejectId] = HashRequestLength
    };

    // The whole message, 4-byte length prefix included, ready to be written on the socket
    internal static void Encode(PeerMessage message, IBufferWriter<byte> output)
    {
        switch (message)
        {
            case PeerMessage.KeepAlive: output.Write<byte>([0, 0, 0, 0]); break;
            case PeerMessage.Choke: Frame(output, ChokeId); break;
            case PeerMessage.Unchoke: Frame(output, UnchokeId); break;
            case PeerMessage.Interested: Frame(output, InterestedId); break;
            case PeerMessage.NotInterested: Frame(output, NotInterestedId); break;
            case PeerMessage.Have m: Frame(output, HaveId, [m.PieceIndex]); break;
            case PeerMessage.Bitfield m: Frame(output, BitfieldId, [], m.Bits); break;
            case PeerMessage.Request m: Frame(output, RequestId, [m.PieceIndex, m.Offset, m.Length]); break;
            case PeerMessage.Piece m:
                Frame(output, PieceId, [m.PieceIndex, m.Offset], m.Block.Memory.Span[..m.Length]);
                break;
            case PeerMessage.Cancel m: Frame(output, CancelId, [m.PieceIndex, m.Offset, m.Length]); break;
            case PeerMessage.Extended m: Frame(output, ExtendedId, [], [m.Id, .. m.Payload]); break;
            case PeerMessage.HashesWanted m: Frame(output, HashRequestId, [], Pack(m.Wanted)); break;
            case PeerMessage.Hashes m: Frame(output, HashesId, [], [.. Pack(m.Wanted), .. m.Values]); break;
            case PeerMessage.HashesRefused m: Frame(output, HashRejectId, [], Pack(m.Wanted)); break;
            default: throw new ArgumentException($"{message.GetType().Name} cannot be encoded.", nameof(message));
        }
    }

    // Decodes what follows the length prefix (id + payload)
    // Only the shape is checked: whether a piece index exists is for whoever knows the torrent.
    internal static bool TryDecode(ReadOnlySpan<byte> frame,
        [NotNullWhen(true)] out PeerMessage? message, [NotNullWhen(false)] out string? error)
    {
        message = null;
        error = null;

        if (frame.IsEmpty)
        {
            message = new PeerMessage.KeepAlive();
            return true;
        }

        byte id = frame[0];
        var payload = frame[1..];

        if (FixedPayloadLength.TryGetValue(id, out int expected) && payload.Length != expected)
        {
            error = $"Message {id} has a {payload.Length}-byte payload, expected {expected}.";
            return false;
        }

        if (id == PieceId && payload.Length < 8)
        {
            error = $"Piece message has a {payload.Length}-byte payload, expected at least 8.";
            return false;
        }

        if (id == ExtendedId && payload.IsEmpty)
        {
            error = "Extended message without an id of its own.";
            return false;
        }

        if (id == HashesId && (payload.Length < HashRequestLength || payload.Length % HashTree.HashLength != 16))
        {
            error = $"Hashes message has a {payload.Length}-byte payload, which is not a whole number of hashes.";
            return false;
        }

        // Protocol integers are unsigned: one that does not fit an int is malformed
        int fields = id switch
        {
            HaveId => 1, PieceId => 2, RequestId or CancelId => 3,
            HashRequestId or HashesId or HashRejectId => 4, _ => 0
        };
        var numbers = fields == 4 ? payload[HashTree.HashLength..] : payload;
        for (int i = 0; i < fields; i++)
        {
            if ((numbers[i * 4] & 0x80) != 0)
            {
                error = $"Message {id} has a field larger than {int.MaxValue}.";
                return false;
            }
        }

        message = id switch
        {
            ChokeId => new PeerMessage.Choke(),
            UnchokeId => new PeerMessage.Unchoke(),
            InterestedId => new PeerMessage.Interested(),
            NotInterestedId => new PeerMessage.NotInterested(),
            HaveId => new PeerMessage.Have(ReadField(payload, 0)),
            BitfieldId => new PeerMessage.Bitfield(payload.ToArray()),
            RequestId => new PeerMessage.Request(ReadField(payload, 0), ReadField(payload, 1), ReadField(payload, 2)),
            PieceId => new PeerMessage.Piece(ReadField(payload, 0), ReadField(payload, 1), Rent(payload[8..]),
                payload.Length - 8),
            CancelId => new PeerMessage.Cancel(ReadField(payload, 0), ReadField(payload, 1), ReadField(payload, 2)),
            ExtendedId => new PeerMessage.Extended(payload[0], payload[1..].ToArray()),
            HashRequestId => new PeerMessage.HashesWanted(Unpack(payload)),
            HashesId => new PeerMessage.Hashes(Unpack(payload), payload[HashRequestLength..].ToArray()),
            HashRejectId => new PeerMessage.HashesRefused(Unpack(payload)),
            _ => new PeerMessage.Unknown(id)
        };
        return true;
    }

    // One bool per piece from a bitfield payload, checking its length and its padding against the torrent's piece count
    internal static bool TryExpandBitfield(byte[] bits, int pieceCount,
        [NotNullWhen(true)] out bool[]? pieces, [NotNullWhen(false)] out string? error)
    {
        pieces = null;
        error = null;

        // One bit per piece, rounded up to whole bytes: (n + 7) / 8 is an integer ceiling division
        int expectedLength = (pieceCount + 7) / 8;
        if (bits.Length != expectedLength)
        {
            error = $"Bitfield of {bits.Length} bytes, expected {expectedLength}.";
            return false;
        }

        // The bits after the last piece are padding and must be zero
        int spareBits = expectedLength * 8 - pieceCount;
        if (spareBits > 0 && (bits[^1] & ((1 << spareBits) - 1)) != 0)
        {
            error = "Bitfield has spare bits set.";
            return false;
        }

        pieces = new bool[pieceCount];
        for (int i = 0; i < pieceCount; i++)
        {
            // i >> 3 is the byte, i & 7 the bit inside it
            // the most significant bit is the lowest piece index
            pieces[i] = (bits[i >> 3] & (0x80 >> (i & 7))) != 0;
        }
        return true;
    }

    internal static byte[] PackBitfield(bool[] pieces)
    {

        if (pieces.Length == 0)
        {
            throw new ArgumentException("Bitfield has no pieces.", nameof(pieces));
        }

        int expectedLength = (pieces.Length + 7) / 8;
        var bits = new byte[expectedLength];

        for (int i = 0; i < pieces.Length; i++)
        {
            if (pieces[i])
                bits[i >> 3] |= (byte)(0x80 >> (i & 7));
        }

        return bits;
    }

    // BEP 10: the peer understands the extended messages
    internal const ulong KnowsExtensions = 1 << 20;

    // BEP 52: a peer that calls with the info hash of version 1 says here that it knows version 2 too
    internal const ulong KnowsVersion2 = 0x10;

    internal static ulong ReservedBits(ReadOnlySpan<byte> handshake) =>
        BinaryPrimitives.ReadUInt64BigEndian(handshake[20..]);

    internal static byte[] EncodeHandshake(byte[] infoHash, byte[] peerId, ulong reserved = 0)
    {
        if (infoHash.Length != 20)
            throw new ArgumentException("The info hash must be 20 bytes.", nameof(infoHash));
        if (peerId.Length != 20)
            throw new ArgumentException("The peer id must be 20 bytes.", nameof(peerId));

        var bytes = new byte[HandshakeLength];
        bytes[0] = (byte)ProtocolName.Length;
        ProtocolName.CopyTo(bytes.AsSpan(1));
        BinaryPrimitives.WriteUInt64BigEndian(bytes.AsSpan(20), reserved);
        infoHash.CopyTo(bytes, 28);
        peerId.CopyTo(bytes, 48);
        return bytes;
    }

    // Checks the shape and returns the info hash, whatever torrent it names: deciding whether it is one of ours is up
    // to the caller. BEP 3 lets the side that was called answer as soon as it has read this much, before the peer id.
    internal static bool TryDecodeHandshakeHeader(ReadOnlySpan<byte> bytes, [NotNullWhen(true)] out byte[]? infoHash,
        [NotNullWhen(false)] out string? error)
    {
        infoHash = null;
        error = null;

        if (bytes.Length != HandshakeHeaderLength)
        {
            error = $"Handshake header of {bytes.Length} bytes, expected {HandshakeHeaderLength}.";
            return false;
        }

        if (bytes[0] != ProtocolName.Length || !bytes.Slice(1, ProtocolName.Length).SequenceEqual(ProtocolName))
        {
            error = "Not a BitTorrent handshake.";
            return false;
        }

        infoHash = bytes.Slice(28, 20).ToArray();
        return true;
    }

    // Checks the shape and that the peer answered for our torrent.
    // The peer id is returned unchecked: compact tracker responses do not say which one to expect.
    internal static bool TryDecodeHandshake(ReadOnlySpan<byte> bytes, ReadOnlySpan<byte> expectedInfoHash,
        [NotNullWhen(true)] out byte[]? peerId, [NotNullWhen(false)] out string? error)
    {
        peerId = null;

        if (bytes.Length != HandshakeLength)
        {
            error = $"Handshake of {bytes.Length} bytes, expected {HandshakeLength}.";
            return false;
        }

        if (!TryDecodeHandshakeHeader(bytes[..HandshakeHeaderLength], out var infoHash, out error))
            return false;

        if (!infoHash.AsSpan().SequenceEqual(expectedInfoHash))
        {
            error = "The peer answered for a different torrent.";
            return false;
        }

        peerId = bytes[HandshakeHeaderLength..].ToArray();
        return true;
    }

    private static void Frame(IBufferWriter<byte> output, byte id, ReadOnlySpan<int> fields = default,
        ReadOnlySpan<byte> data = default)
    {
        int payloadLength = fields.Length * 4 + data.Length;
        var frame = output.GetSpan(5 + payloadLength);
        BinaryPrimitives.WriteInt32BigEndian(frame, 1 + payloadLength);
        frame[4] = id;
        for (int i = 0; i < fields.Length; i++)
            BinaryPrimitives.WriteInt32BigEndian(frame[(5 + i * 4)..], fields[i]);
        data.CopyTo(frame[(5 + fields.Length * 4)..]);
        output.Advance(5 + payloadLength);
    }

    private static byte[] Pack(HashRequest request)
    {
        var bytes = new byte[HashRequestLength];
        request.Root.CopyTo(bytes, 0);
        int[] fields = [request.Layer, request.Index, request.Count, request.ProofLayers];
        for (int i = 0; i < fields.Length; i++)
            BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(HashTree.HashLength + i * 4), fields[i]);
        return bytes;
    }

    private static HashRequest Unpack(ReadOnlySpan<byte> payload)
    {
        var fields = payload[HashTree.HashLength..];
        return new HashRequest(payload[..HashTree.HashLength].ToArray(), ReadField(fields, 0), ReadField(fields, 1),
            ReadField(fields, 2), ReadField(fields, 3));
    }

    private static IMemoryOwner<byte> Rent(ReadOnlySpan<byte> data)
    {
        var block = MemoryPool<byte>.Shared.Rent(data.Length);
        data.CopyTo(block.Memory.Span);
        return block;
    }

    private static int ReadField(ReadOnlySpan<byte> payload, int field) =>
        BinaryPrimitives.ReadInt32BigEndian(payload[(field * 4)..]);
}
