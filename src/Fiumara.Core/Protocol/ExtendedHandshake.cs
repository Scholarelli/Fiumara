using System.Diagnostics.CodeAnalysis;
using BencodeNET.Objects;

namespace Fiumara.Core.Protocol;

// What a peer says of itself once both sides know the extension protocol (BEP 10). Every field may be missing.
internal sealed class ExtendedHandshake
{
    private const int MaxTextLength = 64;

    // By name, the id its sender wants on the messages of each extension. 0 turns the extension off.
    public IReadOnlyDictionary<string, byte> Extensions { get; init; } = new Dictionary<string, byte>();
    public string? Client { get; init; }
    public int? ListenPort { get; init; }

    // How many requests its sender keeps in line before it ignores the next ones
    public int? MaxRequests { get; init; }

    public byte[] Encode()
    {
        var extensions = new BDictionary();
        foreach (var (name, id) in Extensions)
            extensions[name] = new BNumber(id);

        var fields = new BDictionary { ["m"] = extensions };
        if (Client is not null) fields["v"] = new BString(Client);
        if (ListenPort is { } port) fields["p"] = new BNumber(port);
        if (MaxRequests is { } requests) fields["reqq"] = new BNumber(requests);
        return fields.EncodeAsBytes();
    }

    // A field of the wrong type counts as missing
    public static bool TryDecode(ReadOnlySpan<byte> payload, [NotNullWhen(true)] out ExtendedHandshake? handshake)
    {
        handshake = null;
        if (!SafeBencode.TryParseDictionary(payload, out var fields)) return false;

        var extensions = new Dictionary<string, byte>();
        foreach (var (name, value) in fields.Get<BDictionary>("m") ?? [])
            if (value is BNumber { Value: >= 0 and <= byte.MaxValue } id)
                extensions[Printable(name)] = (byte)id.Value;

        handshake = new ExtendedHandshake
        {
            Extensions = extensions,
            Client = fields.Get<BString>("v") is { } client ? Printable(client) : null,
            ListenPort = fields.Get<BNumber>("p") is { Value: > 0 and <= ushort.MaxValue } port ? (int)port.Value : null,
            MaxRequests = fields.Get<BNumber>("reqq") is { } requests
                ? (int)Math.Clamp(requests.Value, 0, int.MaxValue)
                : null
        };
        return true;
    }

    // It ends up in our log: no line breaks, and not too long
    private static string Printable(BString text) =>
        new([.. text.ToString().Where(c => !char.IsControl(c)).Take(MaxTextLength)]);
}
