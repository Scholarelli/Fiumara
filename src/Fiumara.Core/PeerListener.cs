using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using Fiumara.Core.Events;
using Fiumara.Core.Protocol;
using Microsoft.Extensions.Logging;

namespace Fiumara.Core;

// Accepts the connections peers open to us and reads their handshake just far enough to know which torrent they want,
// then hands the socket to that torrent's event loop. It runs outside every loop, like the ticker: it never touches a
// torrent's state, it only posts events. Every handshake is a task of its own, so route is called from many threads.
internal sealed partial class PeerListener(
    IPEndPoint endpoint,
    byte[] peerId,
    Func<byte[], bool, (ChannelWriter<EngineEvent> Torrent, byte[] InfoHash)?> route,
    TimeSpan handshakeTimeout,
    ILogger<PeerListener> logger) : IDisposable
{
    private readonly TcpListener _listener = new(endpoint);
    private readonly CancellationTokenSource _stopping = new();

    // The port actually bound, the one to announce: with port 0 the system chooses it
    public int Port { get; private set; }

    // Throws a SocketException when the port cannot be bound, for instance because another program is using it
    public void Start()
    {
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        Log.Listening(logger, _listener.LocalEndpoint);
        _ = AcceptLoopAsync(_stopping.Token);
    }

    private async Task AcceptLoopAsync(CancellationToken stopping)
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync(stopping);
                _ = HandshakeAsync(client, stopping);
            }
        }
        catch (Exception) when (stopping.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            Log.AcceptFailed(logger, e);
        }
    }

    // BEP 3: the peer that calls speaks first, and we answer as soon as we know which torrent it wants. Its peer id
    // comes after: a peer may send it only once it has our handshake, and waiting for it first would stall both sides.
    private async Task HandshakeAsync(TcpClient client, CancellationToken stopping)
    {
        IPEndPoint? remote = null;
        try
        {
            remote = (IPEndPoint)client.Client.RemoteEndPoint!;
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stopping);
            timeout.CancelAfter(handshakeTimeout);
            var stream = client.GetStream();

            var header = new byte[PeerMessageCodec.HandshakeHeaderLength];
            await stream.ReadExactlyAsync(header, timeout.Token);
            if (!PeerMessageCodec.TryDecodeHandshakeHeader(header, out var infoHash, out var error))
            {
                Log.InvalidHandshake(logger, remote, error);
                client.Dispose();
                return;
            }

            var knowsVersion2 = (PeerMessageCodec.ReservedBits(header) & PeerMessageCodec.KnowsVersion2) != 0;
            if (route(infoHash, knowsVersion2) is not { } found)
            {
                Log.UnknownTorrent(logger, remote, Convert.ToHexString(infoHash));
                client.Dispose();
                return;
            }

            await stream.WriteAsync(
                PeerMessageCodec.EncodeHandshake(found.InfoHash, peerId, PeerMessageCodec.KnowsExtensions),
                timeout.Token);
            var remotePeerId = new byte[PeerMessageCodec.PeerIdLength];
            await stream.ReadExactlyAsync(remotePeerId, timeout.Token);

            var knowsExtensions = (PeerMessageCodec.ReservedBits(header) & PeerMessageCodec.KnowsExtensions) != 0;
            // From here on the socket belongs to the torrent, unless the torrent has stopped in the meantime
            if (!found.Torrent.TryWrite(new PeerArrived(client, remote, remotePeerId, found.InfoHash, knowsExtensions)))
                client.Dispose();
        }
        catch (OperationCanceledException) when (!stopping.IsCancellationRequested)
        {
            Log.HandshakeTimedOut(logger, remote, handshakeTimeout);
            client.Dispose();
        }
        catch (Exception e)
        {
            if (!stopping.IsCancellationRequested)
                Log.HandshakeFailed(logger, remote, e.Message);
            client.Dispose();
        }
    }

    // Stops accepting and abandons the handshakes in progress. The sockets already handed to a torrent are its own.
    public void Dispose()
    {
        _stopping.Cancel();
        _listener.Stop();
    }

    private static partial class Log
    {
        [LoggerMessage(5001, LogLevel.Information, "Listening for peers on {Endpoint}.")]
        public static partial void Listening(ILogger logger, EndPoint endpoint);

        [LoggerMessage(5002, LogLevel.Error, "Accepting connections failed: no more peers can connect to us.")]
        public static partial void AcceptFailed(ILogger logger, Exception exception);

        [LoggerMessage(5003, LogLevel.Debug, "Peer {Endpoint} sent an invalid handshake: {Error} Disconnecting.")]
        public static partial void InvalidHandshake(ILogger logger, IPEndPoint? endpoint, string error);

        [LoggerMessage(5004, LogLevel.Debug,
            "Peer {Endpoint} asked for torrent {InfoHash}, which is not running here. Disconnecting.")]
        public static partial void UnknownTorrent(ILogger logger, IPEndPoint? endpoint, string infoHash);

        [LoggerMessage(5005, LogLevel.Debug, "Peer {Endpoint} did not complete its handshake within {Timeout}. Disconnecting.")]
        public static partial void HandshakeTimedOut(ILogger logger, IPEndPoint? endpoint, TimeSpan timeout);

        [LoggerMessage(5006, LogLevel.Debug, "The handshake with peer {Endpoint} failed: {Reason}")]
        public static partial void HandshakeFailed(ILogger logger, IPEndPoint? endpoint, string reason);
    }
}
