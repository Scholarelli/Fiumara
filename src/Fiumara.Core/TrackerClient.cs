using System.Net;
using System.Web;
using BencodeNET.Objects;
using BencodeNET.Parsing;

namespace Fiumara.Core;

// A regular announce carries no event
public enum AnnounceEvent
{
    None,
    Started,
    Completed,
    Stopped
}

// Where peers can reach us, and our transfer since the started event: Left is what we still lack, whatever its origin
public readonly record struct AnnounceRequest(Uri Tracker, AnnounceEvent Event, int Port, long Uploaded,
    long Downloaded, long Left);

// The peers the tracker gives us, and how long it wants us to wait before the next regular announce
public readonly record struct AnnounceResponse(IReadOnlyList<IPEndPoint> Peers, TimeSpan Interval);

public class TrackerClient(string PeerId)
{
    private static readonly BencodeParser Parser = new();

    // A tracker that does not answer within this time has failed the announce
    private readonly HttpClient _httpClient = new() { Timeout = TimeSpan.FromSeconds(30) };
    private readonly string _peerid = PeerId;

    // Throws when the tracker cannot be reached, refuses the announce or answers something we cannot read
    public async Task<AnnounceResponse> AnnounceAsync(TorrentInfo torrent, AnnounceRequest request,
        CancellationToken cancellationToken = default)
    {
        return ParseResponse(await GetTrackerResponseAsync(torrent, request, cancellationToken));
    }

    private async Task<byte[]> GetTrackerResponseAsync(TorrentInfo parsed, AnnounceRequest request,
        CancellationToken cancellationToken)
    {
        var queryParams = new Dictionary<string, string>
        {
            ["info_hash"] = HttpUtility.UrlEncode(parsed.InfoHash.ToArray()), // Encoded exactly once
            ["peer_id"] = _peerid,
            ["port"] = request.Port.ToString(),
            ["uploaded"] = request.Uploaded.ToString(),
            ["downloaded"] = request.Downloaded.ToString(),
            ["left"] = request.Left.ToString(),
            ["compact"] = "1"
        };
        if (request.Event is not AnnounceEvent.None)
            queryParams["event"] = request.Event.ToString().ToLowerInvariant();

        var uri = new UriBuilder(request.Tracker);
        // A private tracker may keep the user's key here
        if (uri.Query.Length > 1)
            uri.Query += "&";
        uri.Query += string.Join("&", queryParams.Select(kvp => $"{kvp.Key}={kvp.Value}"));
        var response = await _httpClient.GetAsync(uri.Uri, cancellationToken);

        response.EnsureSuccessStatusCode();

        return await response.Content.ReadAsByteArrayAsync(cancellationToken);
    }

    private static AnnounceResponse ParseResponse(byte[] response)
    {
        var dict = Parser.Parse<BDictionary>(response);

        if(dict.TryGetValue("failure reason", out var value))
            throw new Exception($"Tracker failure: {value}");

        if (!dict.TryGetValue("interval", out var intervalValue) || intervalValue is not BNumber interval)
            throw new InvalidDataException("The tracker's answer has no interval.");

        // A tracker with nobody to give may leave the list out
        var peersBString = dict.TryGetValue("peers", out var peersValue) && peersValue is BString peers
            ? peers.Value
            : ReadOnlyMemory<byte>.Empty;
        if (peersBString.Length % 6 != 0)
            throw new InvalidDataException($"The tracker's peer list is {peersBString.Length} bytes, not a multiple of 6.");

        var endpoints = new List<IPEndPoint>();

        for(int i = 0; i < peersBString.Length; i += 6)
        {
            var ipBytes = peersBString.Span.Slice(i, 4);
            var portBytes = peersBString.Span.Slice(i + 4, 2);

            var ipAddress = new IPAddress(ipBytes);
            var port = (portBytes[0] << 8) | portBytes[1];

            endpoints.Add(new IPEndPoint(ipAddress, port));
        }
        return new AnnounceResponse(endpoints, TimeSpan.FromSeconds(interval.Value));
    }
}
