using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Checkpoint
{
    /// <summary>One NMCK checkpoint record.</summary>
    /// <remarks>
    /// The encoded frame is little-endian: magic <c>NMCK</c>, format version 1, flags 0, 32-byte group hash,
    /// group-octet length, group octets, then eight <c>u64</c> counters, and a CRC-32C trailer.
    /// Identity history is not stored here. Recovery treats the record as trustworthy only after
    /// <see cref="NumberingRecovery"/> compares it with durable <c>reserved_high</c>.
    /// </remarks>
    internal sealed class CheckpointRecord
    {
        /// <summary>BLAKE3 group identity stored in the record.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>Exact UTF-8 group octets stored in the record.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>Next article number the allocator would assign after this snapshot.</summary>
        internal required ulong NextArticle { get; init; }

        /// <summary>Durable reservation high-water captured with this snapshot.</summary>
        internal required ulong ReservedHigh { get; init; }

        /// <summary>Highest article number allocated in this group at snapshot time.</summary>
        internal required ulong AllocatedHigh { get; init; }

        /// <summary>Next per-group allocation generation after this snapshot.</summary>
        internal required ulong NextAllocationGeneration { get; init; }

        /// <summary>Owner-generation fencing token captured with this snapshot.</summary>
        internal required ulong OwnerGeneration { get; init; }

        /// <summary>Highest article number treated as available in this group at snapshot time.</summary>
        internal required ulong AvailableHigh { get; init; }

        /// <summary>Availability version captured with this snapshot.</summary>
        internal required ulong AvailabilityVersion { get; init; }

        /// <summary>UTC Unix-millisecond timestamp written when the snapshot was taken.</summary>
        internal required ulong CheckpointUnixMs { get; init; }

        /// <summary>Creates a record from current allocator state.</summary>
        /// <param name="state">Allocator counters to persist. The caller supplies a consistent snapshot.</param>
        /// <param name="unixMs">UTC Unix-millisecond timestamp stored as <see cref="CheckpointUnixMs"/>.</param>
        /// <returns>A checkpoint record whose counters match <paramref name="state"/>.</returns>
        internal static CheckpointRecord FromState(GroupAllocatorState state, ulong unixMs) =>
            new()
            {
                GroupHash = state.GroupHash,
                GroupOctets = state.GroupOctets,
                NextArticle = state.NextArticle,
                ReservedHigh = state.ReservedHigh,
                AllocatedHigh = state.AllocatedHigh,
                NextAllocationGeneration = state.NextAllocationGeneration,
                OwnerGeneration = state.OwnerGeneration,
                AvailableHigh = state.AvailableHigh,
                AvailabilityVersion = state.AvailabilityVersion,
                CheckpointUnixMs = unixMs,
            };

        /// <summary>Encodes this record, including CRC-32C.</summary>
        /// <returns>A complete NMCK v1 frame whose length is 110 plus the group-octet count.</returns>
        internal byte[] Encode()
        {
            var frame = new byte[4 + 2 + 2 + 32 + 2 + GroupOctets.Length + (8 * 8) + 4];
            "NMCK"u8.CopyTo(frame);
            NumberingBinary.WriteUInt16(frame.AsSpan(4), 1);
            NumberingBinary.WriteUInt16(frame.AsSpan(6), 0);
            GroupHash.CopyTo(frame.AsSpan(8));
            NumberingBinary.WriteUInt16(frame.AsSpan(40), (ushort)GroupOctets.Length);
            GroupOctets.CopyTo(frame.AsSpan(42));
            var offset = 42 + GroupOctets.Length;
            NumberingBinary.WriteUInt64(frame.AsSpan(offset), NextArticle);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 8), ReservedHigh);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 16), AllocatedHigh);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 24), NextAllocationGeneration);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 32), OwnerGeneration);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 40), AvailableHigh);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 48), AvailabilityVersion);
            NumberingBinary.WriteUInt64(frame.AsSpan(offset + 56), CheckpointUnixMs);
            NumberingCrc.WriteTrailer(frame);
            return frame;
        }

        /// <summary>Tries to decode one record at <paramref name="offset"/>.</summary>
        /// <param name="buffer">Partition bytes being loaded sequentially.</param>
        /// <param name="offset">
        /// Byte offset of the candidate record. Advanced by the decoded frame length only when this method returns
        /// <see langword="true"/>.
        /// </param>
        /// <param name="record">Decoded record, or <see langword="null"/> when decoding fails.</param>
        /// <param name="truncated">
        /// <see langword="true"/> when the remaining bytes are shorter than a complete frame. A truncated trailing
        /// record is discarded by the partition loader. A complete malformed frame leaves this flag
        /// <see langword="false"/>.
        /// </param>
        /// <returns>
        /// <see langword="true"/> when magic, version 1, flags 0, group length, and CRC-32C all match and the frame is
        /// complete. <see langword="false"/> at end of buffer, on truncation, or on a complete invalid frame.
        /// </returns>
        internal static bool TryDecode(ReadOnlySpan<byte> buffer, ref int offset, out CheckpointRecord? record, out bool truncated)
        {
            record = null;
            truncated = false;
            if (offset == buffer.Length)
            {
                return false;
            }

            if (buffer.Length - offset < 46)
            {
                truncated = true;
                return false;
            }

            if (!buffer.Slice(offset, 4).SequenceEqual("NMCK"u8)
                || NumberingBinary.ReadUInt16(buffer[(offset + 4)..]) != 1
                || NumberingBinary.ReadUInt16(buffer[(offset + 6)..]) != 0)
            {
                return false;
            }

            var groupLength = NumberingBinary.ReadUInt16(buffer[(offset + 40)..]);
            var length = 42 + groupLength + 64 + 4;
            if (groupLength is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets)
            {
                return false;
            }

            if (offset + length > buffer.Length)
            {
                truncated = true;
                return false;
            }

            var slice = buffer.Slice(offset, length);
            if (!NumberingCrc.TrailerMatches(slice))
            {
                return false;
            }

            var payload = 42 + groupLength;
            record = new CheckpointRecord
            {
                GroupHash = slice.Slice(8, 32).ToArray(),
                GroupOctets = slice.Slice(42, groupLength).ToArray(),
                NextArticle = NumberingBinary.ReadUInt64(slice[payload..]),
                ReservedHigh = NumberingBinary.ReadUInt64(slice[(payload + 8)..]),
                AllocatedHigh = NumberingBinary.ReadUInt64(slice[(payload + 16)..]),
                NextAllocationGeneration = NumberingBinary.ReadUInt64(slice[(payload + 24)..]),
                OwnerGeneration = NumberingBinary.ReadUInt64(slice[(payload + 32)..]),
                AvailableHigh = NumberingBinary.ReadUInt64(slice[(payload + 40)..]),
                AvailabilityVersion = NumberingBinary.ReadUInt64(slice[(payload + 48)..]),
                CheckpointUnixMs = NumberingBinary.ReadUInt64(slice[(payload + 56)..]),
            };
            offset += length;
            return true;
        }
    }
}
