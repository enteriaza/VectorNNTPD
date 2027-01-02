using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Deterministic Message-ID hash and virtual-bucket selection.
    /// </summary>
    /// <remarks>
    /// The fingerprint and <c>bucketId</c> are lookup aids. Exact Message-ID octets remain identity.
    /// Hash collisions select the same bucket and never merge identities.
    /// </remarks>
    public static class LocatorHash
    {
        /// <summary>
        /// Hashes the exact Message-ID octets with the existing OverviewDB fingerprint.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets, including angle brackets.</param>
        /// <returns>XxHash3 seed-0 fingerprint from <see cref="Fingerprint.Compute"/>.</returns>
        public static ulong ComputeFingerprint(ReadOnlySpan<byte> messageId) => Fingerprint.Compute(messageId);

        /// <summary>
        /// Selects the virtual bucket from the low 16 bits of the fingerprint.
        /// </summary>
        /// <param name="fingerprint">Fingerprint returned by <see cref="ComputeFingerprint"/>.</param>
        /// <returns>Bucket identity in the range 0 through 65,535.</returns>
        public static ushort BucketId(ulong fingerprint) => (ushort)(fingerprint & 0xFFFF);

        /// <summary>
        /// Selects the virtual bucket for the exact Message-ID octets.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets, including angle brackets.</param>
        /// <returns>Bucket identity in the range 0 through 65,535.</returns>
        public static ushort BucketId(ReadOnlySpan<byte> messageId) => BucketId(ComputeFingerprint(messageId));
    }
}
