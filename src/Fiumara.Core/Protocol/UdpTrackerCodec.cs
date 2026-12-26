using System.Buffers.Binary;
using System.Text;

namespace Fiumara.Core.Protocol;

// The packets of a UDP tracker (BEP 15). An answer may be longer than expected: the rest is for extensions.
internal static class UdpTrackerCodec
{
    private const long ProtocolId = 0x41727101980;
    private const int ConnectAction = 0, AnnounceAction = 1, ErrorAction = 3;
    private const int ConnectAnswerLength = 16, AnnounceAnswerLength = 20;

    internal static byte[] EncodeConnect(int transactionId)
    {
        var packet = new byte[16];
        BinaryPrimitives.WriteInt64BigEndian(packet, ProtocolId);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(8), ConnectAction);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(12), transactionId);
        return packet;
    }

    // The bytes left at zero are our IP address: the tracker reads it from the packet
    internal static byte[] EncodeAnnounce(long connectionId, int transactionId, ReadOnlySpan<byte> infoHash,
        ReadOnlySpan<byte> peerId, int key, AnnounceRequest request)
    {
        if (infoHash.Length != 20)
            throw new ArgumentException("The info hash must be 20 bytes.", nameof(infoHash));
        if (peerId.Length != 20)
            throw new ArgumentException("The peer id must be 20 bytes.", nameof(peerId));

        var packet = new byte[98];
        BinaryPrimitives.WriteInt64BigEndian(packet, connectionId);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(8), AnnounceAction);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(12), transactionId);
        infoHash.CopyTo(packet.AsSpan(16));
        peerId.CopyTo(packet.AsSpan(36));
        BinaryPrimitives.WriteInt64BigEndian(packet.AsSpan(56), request.Downloaded);
        BinaryPrimitives.WriteInt64BigEndian(packet.AsSpan(64), request.Left);
        BinaryPrimitives.WriteInt64BigEndian(packet.AsSpan(72), request.Uploaded);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(80), Encode(request.Event));
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(88), key);
        BinaryPrimitives.WriteInt32BigEndian(packet.AsSpan(92), -1); // as many peers as the tracker likes
        BinaryPrimitives.WriteUInt16BigEndian(packet.AsSpan(96), (ushort)request.Port);
        return packet;
    }

    // Not the order of our enum
    private static int Encode(AnnounceEvent announceEvent) => announceEvent switch
    {
        AnnounceEvent.None => 0,
        AnnounceEvent.Completed => 1,
        AnnounceEvent.Started => 2,
        AnnounceEvent.Stopped => 3,
        _ => throw new ArgumentOutOfRangeException(nameof(announceEvent), announceEvent, null)
    };

    internal static bool IsAnswerTo(int transactionId, ReadOnlySpan<byte> packet) =>
        packet.Length >= 8 && BinaryPrimitives.ReadInt32BigEndian(packet[4..]) == transactionId;

    // The connection id
    internal static long DecodeConnect(ReadOnlySpan<byte> packet)
    {
        Check(packet, ConnectAction, ConnectAnswerLength);
        return BinaryPrimitives.ReadInt64BigEndian(packet[8..]);
    }

    internal static AnnounceResponse DecodeAnnounce(ReadOnlySpan<byte> packet)
    {
        Check(packet, AnnounceAction, AnnounceAnswerLength);
        var interval = BinaryPrimitives.ReadInt32BigEndian(packet[8..]);
        var peers = packet[AnnounceAnswerLength..];
        return new AnnounceResponse(CompactPeers.Decode(peers[..(peers.Length - peers.Length % CompactPeers.PeerLength)]),
            TimeSpan.FromSeconds(interval));
    }

    private static void Check(ReadOnlySpan<byte> packet, int expectedAction, int minimumLength)
    {
        var action = BinaryPrimitives.ReadInt32BigEndian(packet);
        if (action == ErrorAction)
            throw new Exception($"Tracker failure: {Encoding.UTF8.GetString(packet[8..])}");
        if (action != expectedAction || packet.Length < minimumLength)
            throw new InvalidDataException(
                $"The tracker answered with action {action} in {packet.Length} bytes, instead of {expectedAction} in at least {minimumLength}.");
    }
}
