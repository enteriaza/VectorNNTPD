using System.Buffers.Binary;
using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Encodes and decodes the CRC-protected <c>state.ovls</c> sidecar.
    /// </summary>
    /// <remarks>
    /// Stage 2 records shard identity and the last committed locator log sequence.
    /// Rebuild and movement completion metadata remain a later-stage concern.
    /// </remarks>
    internal static class LocatorShardStateCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVLS"u8;

        /// <summary>Sidecar file name.</summary>
        internal const string FileName = "state.ovls";

        /// <summary>Encodes one sidecar record.</summary>
        /// <param name="state">Sidecar values.</param>
        /// <returns>Encoded bytes including CRC-32C.</returns>
        internal static byte[] Encode(LocatorShardState state)
        {
            ArgumentNullException.ThrowIfNull(state);
            var bytes = new byte[LocatorLimits.SidecarBytes];
            Magic.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), LocatorLimits.FormatVersion);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(6), state.ShardId);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(14), state.LastCommittedLogSeq);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(22), Crc32C.Compute(bytes.AsSpan(0, 22)));
            return bytes;
        }

        /// <summary>Decodes and checks one sidecar record.</summary>
        /// <param name="source">Sidecar bytes.</param>
        /// <returns>Decoded sidecar.</returns>
        /// <exception cref="LocatorShardException">Thrown when the sidecar is truncated, unsupported, or corrupt.</exception>
        internal static LocatorShardState Decode(ReadOnlySpan<byte> source)
        {
            if (source.Length != LocatorLimits.SidecarBytes)
            {
                throw new LocatorShardException("Locator sidecar is truncated or has trailing bytes.");
            }

            if (!source[..4].SequenceEqual(Magic))
            {
                throw new LocatorShardException("Locator sidecar magic is invalid.");
            }

            if (BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(4, 2)) != LocatorLimits.FormatVersion)
            {
                throw new LocatorShardException("Locator sidecar version is unsupported.");
            }

            var crc = BinaryPrimitives.ReadUInt32LittleEndian(source[22..]);
            if (Crc32C.Compute(source[..22]) != crc)
            {
                throw new LocatorShardException("Locator sidecar checksum does not match.");
            }

            return new LocatorShardState
            {
                ShardId = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(6, 8)),
                LastCommittedLogSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(14, 8)),
            };
        }
    }
}
