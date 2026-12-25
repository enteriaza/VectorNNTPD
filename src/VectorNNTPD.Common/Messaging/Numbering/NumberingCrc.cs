namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>CRC-32C helpers for numbering frames and checkpoint records.</summary>
    internal static class NumberingCrc
    {
        /// <summary>Computes Castagnoli CRC-32C.</summary>
        /// <param name="bytes">Bytes to hash.</param>
        /// <returns>CRC-32C value.</returns>
        internal static uint Compute(ReadOnlySpan<byte> bytes) => Crc32C.Compute(bytes);

        /// <summary>Writes a little-endian CRC-32C trailer over the preceding bytes.</summary>
        /// <param name="frame">Complete frame buffer whose last four bytes receive the CRC.</param>
        /// <remarks>
        /// The trailer is the CRC of every preceding byte. Callers must size <paramref name="frame"/>
        /// to include the <see cref="NumberingLimits.CrcLength"/> trailer before this write.
        /// </remarks>
        internal static void WriteTrailer(Span<byte> frame)
        {
            var crc = Compute(frame[..^NumberingLimits.CrcLength]);
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(frame[^NumberingLimits.CrcLength..], crc);
        }

        /// <summary>Validates the little-endian CRC-32C trailer.</summary>
        /// <param name="frame">Complete frame including the trailer.</param>
        /// <returns><see langword="true"/> when the trailer matches.</returns>
        /// <remarks>A buffer shorter than <see cref="NumberingLimits.CrcLength"/> does not match.</remarks>
        internal static bool TrailerMatches(ReadOnlySpan<byte> frame)
        {
            if (frame.Length < NumberingLimits.CrcLength)
            {
                return false;
            }

            var expected = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(frame[^NumberingLimits.CrcLength..]);
            return Compute(frame[..^NumberingLimits.CrcLength]) == expected;
        }
    }
}
