using System.Buffers.Binary;
using System.Net;

namespace Fiumara.Core.Protocol;

// The list of peers a tracker gives (BEP 23): four bytes of address and two of port each
internal static class CompactPeers
{
    internal const int PeerLength = 6;

    internal static IReadOnlyList<IPEndPoint> Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length % PeerLength != 0)
            throw new InvalidDataException(
                $"The tracker's peer list is {bytes.Length} bytes, not a multiple of {PeerLength}.");

        var peers = new List<IPEndPoint>(bytes.Length / PeerLength);
        for (var i = 0; i < bytes.Length; i += PeerLength)
            peers.Add(new IPEndPoint(new IPAddress(bytes.Slice(i, 4)), BinaryPrimitives.ReadUInt16BigEndian(bytes[(i + 4)..])));
        return peers;
    }
}
