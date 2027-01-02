using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Encodes and decodes version 1 OVLL locator segment headers.
    /// </summary>
    /// <remarks>
    /// Locator segments are a distinct format family from partition <c>OVLG</c> overview frames.
    /// The header stores shard identity, not partition identity.
    /// </remarks>
    public static class LocatorLogCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVLL"u8;

        /// <summary>Encodes a 64-byte locator segment header.</summary>
        /// <param name="header">Header values.</param>
        /// <param name="destination">Destination of at least 64 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeHeader(LocatorSegmentHeader header, Span<byte> destination)
        {
            ArgumentNullException.ThrowIfNull(header);
            if (destination.Length < LocatorLimits.SegmentHeaderBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            destination[..LocatorLimits.SegmentHeaderBytes].Clear();
            Magic.CopyTo(destination);
            LittleEndian.WriteUInt16(destination, 4, LocatorLimits.FormatVersion);
            LittleEndian.WriteUInt64(destination, 8, header.ShardId);
            LittleEndian.WriteUInt64(destination, 16, header.SegmentId);
            LittleEndian.WriteUInt64(destination, 24, header.FirstLogSeq);
            LittleEndian.WriteUInt64(destination, 32, header.CreatedUnix);
            LittleEndian.WriteUInt32(destination, 40, ComputeHeaderCrc(destination[..LocatorLimits.SegmentHeaderBytes]));
            return ContractError.None;
        }

        /// <summary>Decodes and checks a 64-byte locator segment header.</summary>
        /// <param name="source">Header bytes.</param>
        /// <param name="header">Decoded header on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeHeader(ReadOnlySpan<byte> source, out LocatorSegmentHeader? header)
        {
            header = null;
            if (source.Length < LocatorLimits.SegmentHeaderBytes)
            {
                return ContractError.Truncated;
            }

            var raw = source[..LocatorLimits.SegmentHeaderBytes];
            if (!raw[..4].SequenceEqual(Magic))
            {
                return ContractError.InvalidMagic;
            }

            if (LittleEndian.ReadUInt16(raw, 4) != LocatorLimits.FormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            if (LittleEndian.ReadUInt16(raw, 6) != 0 || !raw[44..].SequenceEqual(stackalloc byte[20]))
            {
                return ContractError.InvalidField;
            }

            if (ComputeHeaderCrc(raw) != LittleEndian.ReadUInt32(raw, 40))
            {
                return ContractError.ChecksumMismatch;
            }

            header = new LocatorSegmentHeader
            {
                ShardId = LittleEndian.ReadUInt64(raw, 8),
                SegmentId = LittleEndian.ReadUInt64(raw, 16),
                FirstLogSeq = LittleEndian.ReadUInt64(raw, 24),
                CreatedUnix = LittleEndian.ReadUInt64(raw, 32),
            };
            return ContractError.None;
        }

        private static uint ComputeHeaderCrc(ReadOnlySpan<byte> header)
        {
            Span<byte> copy = stackalloc byte[LocatorLimits.SegmentHeaderBytes];
            header.CopyTo(copy);
            copy[40] = 0;
            copy[41] = 0;
            copy[42] = 0;
            copy[43] = 0;
            return Crc32C.Compute(copy);
        }
    }
}
