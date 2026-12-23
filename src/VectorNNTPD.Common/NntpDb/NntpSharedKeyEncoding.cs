using System.Diagnostics.CodeAnalysis;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// Decodes centrally stored 32-byte AES-256 keys from <c>nntpsharedconfig</c> text.
    /// </summary>
    /// <remarks>
    /// Accepts 64 hex characters or Base64 of exactly 32 bytes. Failure messages never include the supplied secret.
    /// </remarks>
    internal static class NntpSharedKeyEncoding
    {
        /// <summary>Required AES-256 key length in bytes.</summary>
        internal const int KeyLength = 32;

        /// <summary>Attempts to decode <paramref name="text"/> into a 32-byte AES-256 key.</summary>
        /// <param name="text">Column text.</param>
        /// <param name="key">Decoded key when the text is valid.</param>
        /// <returns><see langword="true"/> when <paramref name="text"/> encodes exactly 32 bytes.</returns>
        internal static bool TryDecode(string? text, [NotNullWhen(true)] out byte[]? key)
        {
            key = null;
            if (string.IsNullOrWhiteSpace(text))
            {
                return false;
            }

            var trimmed = text.Trim();
            if (trimmed.Length == KeyLength * 2)
            {
                try
                {
                    var hex = Convert.FromHexString(trimmed);
                    if (hex.Length == KeyLength)
                    {
                        key = hex;
                        return true;
                    }
                }
                catch (FormatException)
                {
                    return false;
                }
            }

            Span<byte> buffer = stackalloc byte[KeyLength];
            if (Convert.TryFromBase64String(trimmed, buffer, out var written) && written == KeyLength)
            {
                key = buffer.ToArray();
                return true;
            }

            return false;
        }

        /// <summary>Validates a centrally stored AES-256 key column.</summary>
        /// <param name="value">Raw column value.</param>
        /// <param name="column">Unqualified column name used in the exception. The value is never included.</param>
        /// <returns>The trimmed column value.</returns>
        /// <exception cref="InvalidOperationException">The value is missing or is not a 32-byte AES-256 key.</exception>
        internal static string Require(string? value, string column)
        {
            if (!TryDecode(value, out var key))
            {
                throw new InvalidOperationException(
                    $"nntpsharedconfig.{column} must be a 32-byte AES-256 key encoded as 64 hex characters or Base64.");
            }

            System.Security.Cryptography.CryptographicOperations.ZeroMemory(key);
            return value!.Trim();
        }
    }
}
