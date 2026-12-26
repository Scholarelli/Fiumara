using System.Net;
using System.Runtime.CompilerServices;

namespace Fiumara.Core;


public interface ISwarmOptions
{
    int MaxOutboundPeers { get; }
    int MaxInboundPeers { get; }
    TimeSpan ConnectTimeout { get; }
    TimeSpan HandshakeTimeout { get; }
    TimeSpan PeerTimeout { get; }
    TimeSpan SnubTimeout { get; }
    TimeSpan IdleTimeout { get; }
}

public interface IChokerOptions
{
    int UnchokeSlots { get; }
    TimeSpan RechokeInterval { get; }
    TimeSpan OptimisticUnchokeInterval { get; }
    TimeSpan SeedingTurn { get; }
}

// Behaviour the host (CLI, tests, a future web UI) can change; the defaults are what the engine always did.
// Protocol constants (block size, message ids, handshake layout) are not settings and stay in the code.
public record FiumaraOptions : ISwarmOptions, IChokerOptions
{
    public static FiumaraOptions Default { get; } = new();

    // Connections we open to the peers the tracker gives, kept at the same time
    public int MaxOutboundPeers { get; init; } = 15;

    // Connections peers open to us, kept at the same time
    public int MaxInboundPeers { get; init; } = 15;

    // Block requests kept in flight per peer: as many as it answers in about a second, within these limits. It gets the
    // minimum until we know its speed, and in the endgame. Above the maximum other clients may ignore them, as we do.
    public int MinPipelineSize { get; init; } = 3;
    public int MaxPipelineSize { get; init; } = Uploader.AnnouncedRequests;

    // Verified pieces that may wait for the disk, in bytes: past this, no other piece is started until it catches up
    public long MaxBytesBeingWritten { get; init; } = 16 * 1024 * 1024;

    // How long a block request may stay unanswered before the block is handed to another peer
    public TimeSpan RequestTimeout { get; init; } = RequestsRegister.DefaultTimeout;

    // How often the engine checks for expired requests and restarts idle peers
    public TimeSpan TickPeriod { get; init; } = TimeSpan.FromMilliseconds(500);

    // How long a peer we call has to answer the call
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(15);
    public TimeSpan HandshakeTimeout { get; init; } = TimeSpan.FromSeconds(5);

    // How long a peer may send nothing at all, not even a keep-alive, before we drop it
    public TimeSpan PeerTimeout { get; init; } = TimeSpan.FromMinutes(2);

    public TimeSpan SnubTimeout { get; init; } = TimeSpan.FromMinutes(1);

    // How long a connection may go without a block either way, sent or received, before we drop it
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromMinutes(10);

    // Peers we upload to at the same time, whichever torrents they are on
    public int UnchokeSlots { get; init; } = 4;
    public TimeSpan RechokeInterval { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan OptimisticUnchokeInterval { get; init; } = TimeSpan.FromSeconds(30);

    // How long a peer that gives us nothing keeps a regular slot before the next one in line gets it: on the torrents we
    // seed, all of them
    public TimeSpan SeedingTurn { get; init; } = TimeSpan.FromSeconds(30);

    // Where we listen for peers. The port is the one announce    d to the tracker, and 0 lets the system choose it.
    public IPAddress ListenAddress { get; init; } = IPAddress.Any;
    public int ListenPort { get; init; } = 6881;

    // How long to wait before asking the trackers again, once all of them have failed
    public TimeSpan TrackerRetryInterval { get; init; } = TimeSpan.FromMinutes(5);

    // How long stopping waits for the tracker to hear that we are leaving: a tracker that does not answer must not
    // hold up the shutdown
    public TimeSpan TrackerStoppedTimeout { get; init; } = TimeSpan.FromSeconds(5);

    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxOutboundPeers);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxInboundPeers);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MinPipelineSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxPipelineSize, MinPipelineSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxBytesBeingWritten);
        ThrowIfNotPositive(RequestTimeout);
        ThrowIfNotPositive(TickPeriod);
        ThrowIfNotPositive(ConnectTimeout);
        ThrowIfNotPositive(HandshakeTimeout);
        ThrowIfNotPositive(PeerTimeout);
        ThrowIfNotPositive(SnubTimeout);
        ThrowIfNotPositive(IdleTimeout);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(UnchokeSlots);
        ThrowIfNotPositive(RechokeInterval);
        ThrowIfNotPositive(OptimisticUnchokeInterval);
        ThrowIfNotPositive(SeedingTurn);
        ArgumentNullException.ThrowIfNull(ListenAddress);
        ArgumentOutOfRangeException.ThrowIfNegative(ListenPort);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(ListenPort, 65535);
        ThrowIfNotPositive(TrackerRetryInterval);
        ThrowIfNotPositive(TrackerStoppedTimeout);
    }

    private static void ThrowIfNotPositive(TimeSpan value, [CallerArgumentExpression(nameof(value))] string? name = null)
    {
        if (value <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(name, value, "Must be positive.");
    }
}
