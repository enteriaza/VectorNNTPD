using System.IO.Hashing;
using System.Runtime.Intrinsics.X86;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// IEEE CRC-32 (ISO 3309 / ITU-T V.42 / Ethernet) over payload octets for segment records.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is <strong>not</strong> CRC-32C (Castagnoli). SSE4.2 <c>CRC32</c> instructions use a different
    /// polynomial and must not be used for record checksums.
    /// </para>
    /// <para>
    /// Computation delegates to <see cref="Crc32"/> (<c>System.IO.Hashing</c>), which already selects a
    /// PCLMULQDQ / carry-less-multiply vectorized folding path (<c>UpdateVectorizedCore</c>) on supported
    /// little-endian hardware, with a portable scalar fallback otherwise. A custom reimplementation is not
    /// maintained here: measured microbenchmarks on this workload match or lose to the runtime path.
    /// </para>
    /// </remarks>
    internal static class IeeeCrc32
    {
        /// <summary>
        /// True when the process reports PCLMULQDQ (x64) — the primary accelerate path used by
        /// <see cref="Crc32"/> vectorization on Intel/AMD. Does not imply ARM PMULL by itself.
        /// </summary>
        public static bool IsPclmulqdqSupported => Pclmulqdq.IsSupported;

        /// <summary>True when SSE4.2 is present (informative only; not used for IEEE CRC-32).</summary>
        public static bool IsSse42Supported => Sse42.IsSupported;

        /// <summary>
        /// Human-readable dispatch summary for benches/logs (no secrets).
        /// </summary>
        public static string DescribeAcceleration()
        {
            // .NET chooses vectorized vs scalar internally; we only report CPU features that enable it.
            if (Pclmulqdq.IsSupported)
            {
                return "System.IO.Hashing.Crc32 (IEEE) via runtime UpdateVectorizedCore; PCLMULQDQ=supported";
            }

            return "System.IO.Hashing.Crc32 (IEEE); PCLMULQDQ=unsupported (portable/scalar runtime path)";
        }

        /// <summary>Computes the IEEE CRC-32 of <paramref name="source"/> (same as record payload CRC).</summary>
        public static uint HashToUInt32(ReadOnlySpan<byte> source) => Crc32.HashToUInt32(source);

        /// <summary>
        /// Copies <paramref name="source"/> into <paramref name="destination"/> then returns the IEEE CRC-32
        /// of the stored bytes (destination coverage matches the segment record).
        /// </summary>
        public static uint CopyThenHash(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            if (destination.Length < source.Length)
            {
                throw new ArgumentException("Destination shorter than source.", nameof(destination));
            }

            source.CopyTo(destination);
            return Crc32.HashToUInt32(destination[..source.Length]);
        }

        /// <summary>
        /// Computes IEEE CRC-32 over <paramref name="source"/> then copies into <paramref name="destination"/>.
        /// Bytes stored are identical to <paramref name="source"/>; CRC matches <see cref="HashToUInt32"/>.
        /// </summary>
        /// <remarks>
        /// Measured as a fusion alternative: CRC touches the (typically hotter) source span; copy remains a
        /// separate pass. Does not beat <see cref="CopyThenHash"/> enough on 750 KiB to prefer by default.
        /// </remarks>
        public static uint HashThenCopy(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            if (destination.Length < source.Length)
            {
                throw new ArgumentException("Destination shorter than source.", nameof(destination));
            }

            var crc = Crc32.HashToUInt32(source);
            source.CopyTo(destination);
            return crc;
        }
    }
}
