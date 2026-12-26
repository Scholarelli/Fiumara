using System.Buffers;
using System.Net;
using System.Net.Sockets;
using Fiumara.Core.Protocol;

namespace Fiumara.Core.Events;


public abstract record EngineEvent;

public record Tick() : EngineEvent;
internal sealed record StopRequested : EngineEvent;
internal sealed record TickerFailed(Exception Error) : EngineEvent;

// A peer connected to us and the handshakes are done: the socket is the torrent's to adopt or to close
internal sealed record PeerArrived(TcpClient Client, IPEndPoint Endpoint, byte[] RemotePeerId, bool KnowsExtensions)
    : EngineEvent;

// The tracker's answer to an announce, or why there is none
internal sealed record TrackerAnswered(AnnounceEvent Event, AnnounceResponse Response) : EngineEvent;
internal sealed record AnnounceFailed(AnnounceEvent Event, string Reason) : EngineEvent;

public abstract record PeerEvent(PeerConnection Peer) : EngineEvent;

public record PeerConnected(PeerConnection Peer, byte[] RemotePeerId) : PeerEvent(Peer);
internal sealed record ExtendedHandshakeReceived(PeerConnection Peer, ExtendedHandshake Handshake) : PeerEvent(Peer);
public record BitfieldReceived(PeerConnection Peer, bool[] BitField) : PeerEvent(Peer);
public record HaveReceived(PeerConnection Peer, int PieceIndex) : PeerEvent(Peer);
public record ChokeStateChanged(PeerConnection Peer, bool IsChoked) : PeerEvent(Peer);
// The event loop gives the block back
public record BlockReceived(PeerConnection Peer, int PieceIndex, int Offset, IMemoryOwner<byte> Block, int Length) : PeerEvent(Peer);
public record PeerDisconnected(PeerConnection Peer) : PeerEvent(Peer);
public record InterestedStateChanged(PeerConnection Peer, bool IsInterested) : PeerEvent(Peer);
public record RequestReceived(PeerConnection Peer, BlockRequest Request) : PeerEvent(Peer);
public record CancelReceived(PeerConnection Peer, BlockRequest Request) : PeerEvent(Peer);
public record BlockSent(PeerConnection Peer, int Length) : PeerEvent(Peer);