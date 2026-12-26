using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using BencodeNET.Exceptions;
using BencodeNET.Objects;
using BencodeNET.Parsing;

namespace Fiumara.Core.Protocol;

// For what strangers send us. BencodeNET calls itself at every level, so 4 KB of open lists are enough to end the whole
// process with a stack overflow.
internal static class SafeBencode
{
    private const int MaxDepth = 32;
    private static readonly BencodeParser Parser = new();

    public static bool TryParseDictionary(ReadOnlySpan<byte> bytes, [NotNullWhen(true)] out BDictionary? dictionary)
    {
        dictionary = null;
        if (!IsWellFormed(bytes)) return false;
        try
        {
            dictionary = Parser.Parse(bytes.ToArray()) as BDictionary;
        }
        catch (BencodeException)
        {
            // Well formed, but with a key twice, or one that is not a string
        }

        return dictionary is not null;
    }

    // One whole value, not too deep. What comes after it is ignored.
    private static bool IsWellFormed(ReadOnlySpan<byte> bytes)
    {
        var depth = 0;
        for (var i = 0; i < bytes.Length; i++)
        {
            switch (bytes[i])
            {
                case (byte)'d' or (byte)'l':
                    if (++depth > MaxDepth) return false;
                    continue;
                case (byte)'e':
                    depth--;
                    break;
                case (byte)'i':
                    var end = bytes[i..].IndexOf((byte)'e');
                    if (end < 0) return false;
                    i += end;
                    break;
                default:
                    var colon = bytes[i..].IndexOf((byte)':');
                    if (colon < 0 || !int.TryParse(bytes.Slice(i, colon), NumberStyles.None,
                            CultureInfo.InvariantCulture, out var length) || length >= bytes.Length - i - colon)
                        return false;
                    i += colon + length;
                    break;
            }

            if (depth <= 0) return depth == 0;
        }

        return false;
    }
}
