using System.Buffers.Binary;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>
    /// Durable per-group reservation high-water sidecar used to detect a rewound SQLite allocator.
    /// </summary>
    /// <remarks>
    /// The file lives beside <c>allocator.sqlite</c> as <c>allocator.hwm</c>. It is updated after every
    /// committed reservation. On open, SQLite <c>reserved_high</c> must be at least the recorded watermark
    /// for every group in the sidecar. A missing sidecar is allowed for a fresh directory. The sidecar is
    /// not reconstructed from MySQL <c>nntpgroups.count_high</c>.
    /// </remarks>
    internal static class AllocatorHighWater
    {
        /// <summary>Sidecar magic <c>NMHW</c>.</summary>
        private static ReadOnlySpan<byte> Magic => "NMHW"u8;

        /// <summary>Current sidecar format version.</summary>
        private const ushort FormatVersion = 1;

        /// <summary>File name of the reservation high-water sidecar.</summary>
        internal const string FileName = "allocator.hwm";

        /// <summary>Writes the current reservation watermarks durably.</summary>
        /// <param name="path">Absolute sidecar path.</param>
        /// <param name="rows">Allocator rows whose <c>reserved_high</c> values must be recorded.</param>
        internal static void Write(string path, IReadOnlyList<AllocatorCheckpoint> rows)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(path);
            ArgumentNullException.ThrowIfNull(rows);
            var size = 4 + 2 + 4 + NumberingLimits.CrcLength;
            foreach (var row in rows)
            {
                size += 2 + row.GroupOctets.Length + 8;
            }

            var buffer = new byte[size];
            Magic.CopyTo(buffer);
            NumberingBinary.WriteUInt16(buffer.AsSpan(4), FormatVersion);
            NumberingBinary.WriteUInt32(buffer.AsSpan(6), (uint)rows.Count);
            var offset = 10;
            foreach (var row in rows)
            {
                NumberingBinary.WriteUInt16(buffer.AsSpan(offset), (ushort)row.GroupOctets.Length);
                offset += 2;
                row.GroupOctets.CopyTo(buffer.AsSpan(offset));
                offset += row.GroupOctets.Length;
                BinaryPrimitives.WriteUInt64BigEndian(buffer.AsSpan(offset), row.ReservedHigh);
                offset += 8;
            }

            NumberingCrc.WriteTrailer(buffer);
            var temporary = path + ".tmp";
            DurableFile.WriteAllBytesAndFlush(temporary, buffer);
            DurableFile.ReplaceAtomically(temporary, path);
        }

        /// <summary>
        /// Loads sidecar watermarks, or an empty map when the file is absent.
        /// </summary>
        /// <param name="path">Absolute sidecar path.</param>
        /// <returns>Reserved high-water values keyed by exact group octets.</returns>
        /// <exception cref="InvalidOperationException">The sidecar exists but is truncated, corrupt, or an unsupported version.</exception>
        internal static Dictionary<string, ulong> Load(string path)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(path);
            if (!File.Exists(path))
            {
                return new Dictionary<string, ulong>(StringComparer.Ordinal);
            }

            var bytes = File.ReadAllBytes(path);
            if (bytes.Length < 10 + NumberingLimits.CrcLength
                || !bytes.AsSpan(0, 4).SequenceEqual(Magic)
                || NumberingBinary.ReadUInt16(bytes.AsSpan(4)) != FormatVersion
                || !NumberingCrc.TrailerMatches(bytes))
            {
                throw new InvalidOperationException("Numbering allocator high-water sidecar is missing, truncated, or corrupt.");
            }

            var count = NumberingBinary.ReadUInt32(bytes.AsSpan(6));
            var offset = 10;
            var map = new Dictionary<string, ulong>((int)count, StringComparer.Ordinal);
            for (var i = 0; i < count; i++)
            {
                if (offset + 2 > bytes.Length - NumberingLimits.CrcLength)
                {
                    throw new InvalidOperationException("Numbering allocator high-water sidecar is truncated.");
                }

                var nameLength = NumberingBinary.ReadUInt16(bytes.AsSpan(offset));
                offset += 2;
                if (nameLength == 0 || offset + nameLength + 8 > bytes.Length - NumberingLimits.CrcLength)
                {
                    throw new InvalidOperationException("Numbering allocator high-water sidecar contains a malformed group record.");
                }

                var name = Convert.ToHexString(bytes.AsSpan(offset, nameLength));
                offset += nameLength;
                var reserved = BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(offset, 8));
                offset += 8;
                map[name] = reserved;
            }

            if (offset != bytes.Length - NumberingLimits.CrcLength)
            {
                throw new InvalidOperationException("Numbering allocator high-water sidecar has trailing bytes.");
            }

            return map;
        }

        /// <summary>
        /// Fails closed when SQLite reservation watermarks are lower than the sidecar.
        /// </summary>
        /// <param name="sidecarPath">Absolute sidecar path.</param>
        /// <param name="rows">Current SQLite allocator rows.</param>
        /// <exception cref="InvalidOperationException">A recorded group is missing or its SQLite <c>reserved_high</c> moved backwards.</exception>
        internal static void VerifySqliteNotRewound(string sidecarPath, IReadOnlyList<AllocatorCheckpoint> rows)
        {
            var recorded = Load(sidecarPath);
            if (recorded.Count == 0)
            {
                return;
            }

            var current = new Dictionary<string, ulong>(StringComparer.Ordinal);
            foreach (var row in rows)
            {
                current[Convert.ToHexString(row.GroupOctets)] = row.ReservedHigh;
            }

            foreach (var pair in recorded)
            {
                if (!current.TryGetValue(pair.Key, out var reserved) || reserved < pair.Value)
                {
                    throw new InvalidOperationException(
                        "SQLite reservation high-water is behind the durable allocator sidecar. "
                        + "The database may have been restored from a stale copy. NumberingService refuses to allocate.");
                }
            }
        }
    }
}
