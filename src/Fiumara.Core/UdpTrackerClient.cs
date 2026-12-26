using System.Net;
using System.Net.Sockets;
using System.Text;
using Fiumara.Core.Protocol;

namespace Fiumara.Core;

// Announces to a UDP tracker (BEP 15), sending again the packets that get no answer
internal sealed class UdpTrackerClient(string peerId, TimeSpan? resendAfter = null)
{
    // BEP 15 would insist for two hours. We give up after two of these, as soon as over HTTP.
    private readonly TimeSpan _resendAfter = resendAfter ?? TimeSpan.FromSeconds(15);
    private readonly byte[] _peerId = Encoding.ASCII.GetBytes(peerId);

    private readonly int _key = NewId();

    public async Task<AnnounceResponse> AnnounceAsync(Uri tracker, IReadOnlyList<byte> infoHash, AnnounceRequest request,
        CancellationToken cancellationToken = default)
    {
        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        giveUp.CancelAfter(2 * _resendAfter);
        try
        {
            using var socket = new UdpClient(AddressFamily.InterNetwork);
            // Once connected, it drops the packets of anybody else
            socket.Connect(await ResolveAsync(tracker, giveUp.Token));

            // Not worth keeping: it lasts a minute, the shortest wait between two announces
            var id = NewId();
            var connectionId = UdpTrackerCodec.DecodeConnect(
                await AskAsync(socket, UdpTrackerCodec.EncodeConnect(id), id, giveUp.Token));

            id = NewId();
            return UdpTrackerCodec.DecodeAnnounce(await AskAsync(socket,
                UdpTrackerCodec.EncodeAnnounce(connectionId, id, [.. infoHash], _peerId, _key, request), id, giveUp.Token));
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The tracker did not answer within {2 * _resendAfter}.");
        }
    }

    private async Task<byte[]> AskAsync(UdpClient socket, byte[] question, int transactionId, CancellationToken giveUp)
    {
        while (true)
        {
            await socket.SendAsync(question, giveUp);
            using var resend = CancellationTokenSource.CreateLinkedTokenSource(giveUp);
            resend.CancelAfter(_resendAfter);
            try
            {
                while (true)
                {
                    var answer = (await socket.ReceiveAsync(resend.Token)).Buffer;
                    // Otherwise it is a late answer to something else
                    if (UdpTrackerCodec.IsAnswerTo(transactionId, answer))
                        return answer;
                }
            }
            catch (OperationCanceledException) when (!giveUp.IsCancellationRequested)
            {
            }
        }
    }

    private static async Task<IPEndPoint> ResolveAsync(Uri tracker, CancellationToken cancellationToken)
    {
        if (tracker.Port <= 0)
            throw new InvalidDataException("The address of the tracker has no port.");

        // Over IPv6 the tracker would give IPv6 peers, which we cannot read yet
        var addresses = await Dns.GetHostAddressesAsync(tracker.IdnHost, AddressFamily.InterNetwork, cancellationToken);
        return addresses is [var address, ..]
            ? new IPEndPoint(address, tracker.Port)
            : throw new InvalidDataException("The tracker has no IPv4 address.");
    }

    private static int NewId() => Random.Shared.Next(int.MinValue, int.MaxValue);
}
