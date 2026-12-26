using System.Buffers;
using System.Net;
using System.Net.Sockets;
using Fiumara.Core.Protocol;

namespace Fiumara.Core.Events;


public abstract record EngineEvent;

public record Tick() : EngineEvent;
internal sealed record StopRequested : EngineEvent;
internal sealed record TickerFailed(Exception Error) : EngineEvent;

// What the disk has done for us, or the error that stopped it
internal sealed record PieceWritten(int PieceIndex) : EngineEvent;
internal sealed record DiskFailed(Exception Error) : EngineEvent;

// A peer connected to us and the handshakes are done: the socket is the torrent's to adopt or to close. A hybrid has
// two info hashes, and this is the one we agreed on.
internal sealed record PeerArrived(
    TcpClient Client, IPEndPoint Endpoint, byte[] RemotePeerId, byte[] InfoHash, bool KnowsExtensions)
    : EngineEvent;

// The tracker's answer to an announce, or why there is none
internal sealed record TrackerAnswered(AnnounceRequest Request, AnnounceResponse Response) : EngineEvent;
internal sealed record AnnounceFailed(AnnounceRequest Request, string Reason) : EngineEvent;

// The choker of the session asks each torrent for its peers, then tells them all which ones have a slot. Between two
// rounds it only wants to give out the free slots.
internal sealed record PeersWanted(TaskCompletionSource<IReadOnlyList<ChokeCandidate>> Answer, bool ForRound)
    : EngineEvent;
internal sealed record SlotsGiven(ChokeDecision Decision) : EngineEvent;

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
public record HashesRequested(PeerConnection Peer, HashRequest Request) : PeerEvent(Peer);
public record HashesReceived(PeerConnection Peer, HashRequest Request, byte[] Hashes) : PeerEvent(Peer);
public record HashesRefused(PeerConnection Peer, HashRequest Request) : PeerEvent(Peer);
public record HashesSent(PeerConnection Peer) : PeerEvent(Peer);
// From the disk, for the peer that asked. The event loop sends the block on, or gives it back.
internal sealed record BlockRead(PeerConnection Peer, BlockRequest Request, IMemoryOwner<byte> Block) : PeerEvent(Peer);
internal sealed record HashesRead(PeerConnection Peer, HashRequest Request, byte[] Hashes) : PeerEvent(Peer);
