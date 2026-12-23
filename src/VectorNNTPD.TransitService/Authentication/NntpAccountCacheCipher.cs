using System.Security.Cryptography;
using VectorNNTPD.TransitService.Configuration;

namespace VectorNNTPD.TransitService.Authentication
{
    /// <summary>
    /// AES-256-GCM envelope for Redis account-cache values.
    /// </summary>
    /// <remarks>
    /// Layout: envelope version <c>3</c>, 12-byte nonce, 16-byte authentication tag, then ciphertext.
    /// The envelope version and the Redis key are authenticated as associated data.
    /// Legacy plaintext codec versions 1 and 2 are rejected.
    /// </remarks>
    internal sealed class NntpAccountCacheCipher : VectorNNTPD.TransitService.NntpDb.INntpCentralKeyConsumer
    {
        /// <inheritdoc />
        void VectorNNTPD.TransitService.NntpDb.INntpCentralKeyConsumer.ApplyCentralKeys(string xtraceKey, string accountCacheEncryptionKey) =>
            ApplyCentralKey(accountCacheEncryptionKey);

        /// <summary>Envelope version that identifies an AES-GCM account-cache value.</summary>
        internal const byte EnvelopeVersion = 3;

        internal const int NonceLength = 12;
        internal const int TagLength = 16;
        private const int HeaderLength = 1 + NonceLength + TagLength;

        private byte[]? _key;

        internal NntpAccountCacheCipher(byte[] key)
        {
            ArgumentNullException.ThrowIfNull(key);
            if (key.Length != XTraceKeyParser.KeyLength)
            {
                throw new ArgumentException("Account-cache encryption key must be 32 bytes.", nameof(key));
            }

            _key = key.ToArray();
        }

        private NntpAccountCacheCipher()
        {
        }

        /// <summary>Creates a cipher that receives its key from <c>nntpsharedconfig</c> before use.</summary>
        internal static NntpAccountCacheCipher CreateUnbound() => new();

        /// <summary>Creates a cipher from an encoded central account-cache key.</summary>
        internal static NntpAccountCacheCipher FromConfiguration(string? configuredKey)
        {
            if (!XTraceKeyParser.TryDecode(configuredKey, out var key))
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.accountcacheencryptionkey must be a 32-byte AES-256 key encoded as 64 hex characters or Base64.");
            }

            try
            {
                return new NntpAccountCacheCipher(key);
            }
            finally
            {
                CryptographicOperations.ZeroMemory(key);
            }
        }

        /// <summary>Atomically replaces the active account-cache key with <paramref name="configuredKey"/>.</summary>
        internal void ApplyCentralKey(string configuredKey)
        {
            if (!XTraceKeyParser.TryDecode(configuredKey, out var key))
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.accountcacheencryptionkey must be a 32-byte AES-256 key encoded as 64 hex characters or Base64.");
            }

            Volatile.Write(ref _key, key);
        }

        private byte[] RequireKey() =>
            Volatile.Read(ref _key)
            ?? throw new InvalidOperationException("nntpsharedconfig.accountcacheencryptionkey has not been loaded.");

        /// <summary>Encrypts <paramref name="plaintext"/> for <paramref name="redisKey"/>.</summary>
        internal byte[] Encrypt(ReadOnlySpan<byte> redisKey, ReadOnlySpan<byte> plaintext)
        {
            var envelope = new byte[HeaderLength + plaintext.Length];
            envelope[0] = EnvelopeVersion;
            var nonce = envelope.AsSpan(1, NonceLength);
            RandomNumberGenerator.Fill(nonce);
            var tag = envelope.AsSpan(1 + NonceLength, TagLength);
            var ciphertext = envelope.AsSpan(HeaderLength);
            var associated = AssociatedData(redisKey);
            using var aes = new AesGcm(RequireKey(), TagLength);
            aes.Encrypt(nonce, plaintext, ciphertext, tag, associated);
            return envelope;
        }

        /// <summary>
        /// Decrypts an authenticated envelope. Returns <see langword="false"/> for plaintext, tampered, or malformed values.
        /// </summary>
        internal bool TryDecrypt(ReadOnlySpan<byte> redisKey, ReadOnlySpan<byte> envelope, out byte[]? plaintext)
        {
            plaintext = null;
            if (envelope.Length <= HeaderLength || envelope[0] != EnvelopeVersion)
            {
                return false;
            }

            var nonce = envelope.Slice(1, NonceLength);
            var tag = envelope.Slice(1 + NonceLength, TagLength);
            var ciphertext = envelope[HeaderLength..];
            var buffer = new byte[ciphertext.Length];
            var associated = AssociatedData(redisKey);
            try
            {
                using var aes = new AesGcm(RequireKey(), TagLength);
                aes.Decrypt(nonce, ciphertext, tag, buffer, associated);
                plaintext = buffer;
                return true;
            }
            catch (CryptographicException)
            {
                CryptographicOperations.ZeroMemory(buffer);
                return false;
            }
        }

        private static byte[] AssociatedData(ReadOnlySpan<byte> redisKey)
        {
            var associated = new byte[1 + redisKey.Length];
            associated[0] = EnvelopeVersion;
            redisKey.CopyTo(associated.AsSpan(1));
            return associated;
        }
    }
}
