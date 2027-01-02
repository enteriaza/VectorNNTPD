namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>Common v2 batch header used by NMIB, NMRB, NMOB, and NMCB.</summary>
    /// <remarks>
    /// Layout is little-endian: magic (4), version <see cref="NumberingLimits.FrameVersion"/> (2),
    /// flags (2, must be 0), record count (4), batch sequence (8). Records follow the 20-byte header.
    /// The CRC-32C trailer covers the complete body including this header.
    /// </remarks>
    internal static class BatchEnvelope
    {
        /// <summary>Writes magic, version 2, zero flags, record count, and batch sequence.</summary>
        /// <param name="destination">Buffer whose first <see cref="NumberingLimits.BatchHeaderLength"/> bytes receive the header.</param>
        /// <param name="magic">Four-byte frame magic copied to offset 0.</param>
        /// <param name="recordCount">Non-zero count of records that follow the header.</param>
        /// <param name="batchSequence">Producer or publisher batch sequence written at offset 12.</param>
        internal static void WriteHeader(Span<byte> destination, ReadOnlySpan<byte> magic, uint recordCount, ulong batchSequence)
        {
            magic.CopyTo(destination);
            NumberingBinary.WriteUInt16(destination[4..], NumberingLimits.FrameVersion);
            NumberingBinary.WriteUInt16(destination[6..], 0);
            NumberingBinary.WriteUInt32(destination[8..], recordCount);
            NumberingBinary.WriteUInt64(destination[12..], batchSequence);
        }

        /// <summary>Validates delivered length, magic, version, flags, and CRC. Does not parse records.</summary>
        /// <param name="body">Complete AMQP body, including the trailing CRC-32C.</param>
        /// <param name="maxBodyBytes">Caller-configured maximum body length. Exceeding it is invalid before parsing.</param>
        /// <param name="magic">Expected four-byte magic for this batch type.</param>
        /// <param name="recordCount">Declared record count when the header is valid; otherwise 0.</param>
        /// <param name="batchSequence">Declared batch sequence when the header is valid; otherwise 0.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns><see langword="true"/> when the envelope is valid and records may be parsed.</returns>
        /// <remarks>
        /// Record count 0 is invalid. This method does not require the declared record count to match
        /// the records that follow; leftover or truncated records are detected by the codec.
        /// </remarks>
        internal static bool TryReadHeader(
            ReadOnlySpan<byte> body,
            int maxBodyBytes,
            ReadOnlySpan<byte> magic,
            out uint recordCount,
            out ulong batchSequence,
            out string error)
        {
            recordCount = 0;
            batchSequence = 0;
            error = string.Empty;
            if (body.Length > maxBodyBytes)
            {
                error = "Batch body exceeds the configured maximum.";
                return false;
            }

            if (body.Length < NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength)
            {
                error = "Batch body is truncated.";
                return false;
            }

            if (!body[..4].SequenceEqual(magic))
            {
                error = "Batch magic is invalid.";
                return false;
            }

            if (NumberingBinary.ReadUInt16(body[4..]) != NumberingLimits.FrameVersion)
            {
                error = "Batch version is invalid.";
                return false;
            }

            if (NumberingBinary.ReadUInt16(body[6..]) != 0)
            {
                error = "Batch flags must be zero.";
                return false;
            }

            recordCount = NumberingBinary.ReadUInt32(body[8..]);
            if (recordCount == 0)
            {
                error = "Batch record count must be non-zero.";
                return false;
            }

            batchSequence = NumberingBinary.ReadUInt64(body[12..]);
            if (!NumberingCrc.TrailerMatches(body))
            {
                error = "Batch CRC-32C is invalid.";
                return false;
            }

            return true;
        }
    }
}
