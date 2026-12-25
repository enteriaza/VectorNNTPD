using Blake3;
using VectorNNTPD.Common.Articles;

namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>BLAKE3 identity helpers for numbering memberships.</summary>
    internal static class NumberingIdentity
    {
        /// <summary>Domain-separation prefix for newsgroup hashes, including the trailing NUL.</summary>
        private static readonly byte[] GroupDomain = "VNNTP-NG-v1\0"u8.ToArray();

        /// <summary>Hashes exact Message-ID octets. Must equal <see cref="ArticleId"/>.</summary>
        /// <param name="messageIdOctets">Canonical Message-ID octets, including brackets.</param>
        /// <param name="destination">32-byte destination.</param>
        /// <exception cref="ArgumentException">Thrown when <paramref name="destination"/> is shorter than 32 bytes.</exception>
        /// <remarks>
        /// The digest is BLAKE3 of the exact octets. Bytes are not trimmed, case-folded, or converted
        /// to a string. The result is the same 32-byte identity as <see cref="ArticleId.FromMessageId"/>.
        /// </remarks>
        internal static void HashMessageId(ReadOnlySpan<byte> messageIdOctets, Span<byte> destination)
        {
            if (destination.Length < NumberingLimits.HashLength)
            {
                throw new ArgumentException("Message-ID hash destination must be 32 bytes.", nameof(destination));
            }

            ArticleId.FromMessageId(messageIdOctets).CopyTo(destination);
        }

        /// <summary>Hashes canonical newsgroup octets with the numbering domain prefix.</summary>
        /// <param name="groupOctets">Canonical newsgroup octets.</param>
        /// <param name="destination">32-byte destination.</param>
        /// <exception cref="ArgumentException">Thrown when <paramref name="destination"/> is shorter than 32 bytes.</exception>
        /// <remarks>
        /// The digest is BLAKE3 of <c>VNNTP-NG-v1\0</c> followed by the exact group octets.
        /// Group octets are not recanonicalised here.
        /// </remarks>
        internal static void HashGroup(ReadOnlySpan<byte> groupOctets, Span<byte> destination)
        {
            if (destination.Length < NumberingLimits.HashLength)
            {
                throw new ArgumentException("Group hash destination must be 32 bytes.", nameof(destination));
            }

            var hasher = Hasher.New();
            hasher.Update(GroupDomain);
            hasher.Update(groupOctets);
            hasher.Finalize(destination);
        }

        /// <summary>Writes GroupHash || MessageIdHash into a 64-byte identity key.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <param name="messageIdHash">32-byte Message-ID hash.</param>
        /// <param name="destination">64-byte destination.</param>
        /// <exception cref="ArgumentException">
        /// Thrown when either hash is not 32 bytes or <paramref name="destination"/> is shorter than 64 bytes.
        /// </exception>
        internal static void WriteIdentity(ReadOnlySpan<byte> groupHash, ReadOnlySpan<byte> messageIdHash, Span<byte> destination)
        {
            if (groupHash.Length != NumberingLimits.HashLength
                || messageIdHash.Length != NumberingLimits.HashLength
                || destination.Length < NumberingLimits.IdentityLength)
            {
                throw new ArgumentException("Identity fields must be 32-byte hashes and a 64-byte destination.");
            }

            groupHash.CopyTo(destination);
            messageIdHash.CopyTo(destination[NumberingLimits.HashLength..]);
        }
    }
}
