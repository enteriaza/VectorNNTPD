using System.IO.Hashing;

namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Deterministic Message-ID fingerprint. The fingerprint is a candidate, not identity.
    /// </summary>
    public static class Fingerprint
    {
        /// <summary>
        /// Hashes the exact Message-ID octets with XxHash3 and seed 0.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets, including angle brackets.</param>
        /// <returns>The 64-bit fingerprint stored little-endian in an identity entry.</returns>
        public static ulong Compute(ReadOnlySpan<byte> messageId) => XxHash3.HashToUInt64(messageId);
    }
}
