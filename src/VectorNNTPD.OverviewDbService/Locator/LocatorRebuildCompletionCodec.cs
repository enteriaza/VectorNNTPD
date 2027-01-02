using System.Buffers.Binary;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// CRC-protected rebuild-completion sidecar written only after staging verification.
    /// </summary>
    /// <remarks>
    /// Presence of this file is never sufficient to mark a shard Open. Restart must re-verify
    /// inventory, ownership, generation, and recovered locator contents before publication.
    /// </remarks>
    internal static class LocatorRebuildCompletionCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVLC"u8;

        /// <summary>Sidecar file name.</summary>
        internal const string FileName = "rebuild.ovlc";

        /// <summary>Encoded sidecar length.</summary>
        internal const int EncodedBytes = 62;

        /// <summary>Writes the completion sidecar atomically.</summary>
        /// <param name="directory">Shard or staging directory.</param>
        /// <param name="state">Completion values.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void Write(string directory, LocatorRebuildCompletion state, IDurableStorage storage)
        {
            DurableFileStore.WriteAtomic(Path.Combine(directory, FileName), Encode(state), storage);
        }

        /// <summary>Reads the completion sidecar, or returns null when it is absent.</summary>
        /// <param name="directory">Shard directory.</param>
        /// <returns>Decoded sidecar, or null.</returns>
        internal static LocatorRebuildCompletion? TryRead(string directory)
        {
            var bytes = DurableFileStore.TryRead(Path.Combine(directory, FileName));
            return bytes is null ? null : Decode(bytes);
        }

        /// <summary>Encodes one completion sidecar.</summary>
        /// <param name="state">Completion values.</param>
        /// <returns>Encoded bytes including CRC-32C.</returns>
        internal static byte[] Encode(LocatorRebuildCompletion state)
        {
            ArgumentNullException.ThrowIfNull(state);
            if (state.InventoryFingerprint.Length != 32)
            {
                throw new LocatorShardException("Rebuild inventory fingerprint is invalid.");
            }

            var bytes = new byte[EncodedBytes];
            Magic.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), LocatorLimits.FormatVersion);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(6), state.ShardId);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(14), state.Generation);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(22), (uint)state.MembershipCount);
            state.InventoryFingerprint.CopyTo(bytes.AsSpan(26, 32));
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(58), Crc32C.Compute(bytes.AsSpan(0, 58)));
            return bytes;
        }

        /// <summary>Decodes and checks one completion sidecar.</summary>
        /// <param name="source">Sidecar bytes.</param>
        /// <returns>Decoded sidecar.</returns>
        internal static LocatorRebuildCompletion Decode(ReadOnlySpan<byte> source)
        {
            if (source.Length != EncodedBytes)
            {
                throw new LocatorShardException("Rebuild completion sidecar is truncated or has trailing bytes.");
            }

            if (!source[..4].SequenceEqual(Magic))
            {
                throw new LocatorShardException("Rebuild completion sidecar magic is invalid.");
            }

            if (BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(4, 2)) != LocatorLimits.FormatVersion)
            {
                throw new LocatorShardException("Rebuild completion sidecar version is unsupported.");
            }

            var crc = BinaryPrimitives.ReadUInt32LittleEndian(source[58..]);
            if (Crc32C.Compute(source[..58]) != crc)
            {
                throw new LocatorShardException("Rebuild completion sidecar checksum does not match.");
            }

            return new LocatorRebuildCompletion
            {
                ShardId = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(6, 8)),
                Generation = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(14, 8)),
                MembershipCount = (int)BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(22, 4)),
                InventoryFingerprint = source.Slice(26, 32).ToArray(),
            };
        }
    }

    /// <summary>Durable rebuild-completion metadata. It is not lookup authority by itself.</summary>
    internal sealed class LocatorRebuildCompletion
    {
        /// <summary>Physical shard identity.</summary>
        public required ulong ShardId { get; init; }

        /// <summary>Ownership generation observed at completion.</summary>
        public required ulong Generation { get; init; }

        /// <summary>Unique reconstructed membership count.</summary>
        public required int MembershipCount { get; init; }

        /// <summary>SHA-256 of the verified inventory and bucket map.</summary>
        public required byte[] InventoryFingerprint { get; init; }
    }
}
