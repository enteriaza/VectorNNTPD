using System.Buffers.Binary;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Parses ATA SMART READ DATA / THRESHOLDS / RETURN STATUS structures.</summary>
    /// <remarks>
    /// Attribute semantics are not universal across vendors; raw values are preserved.
    /// Missing attributes are omitted (never invented as zero).
    /// </remarks>
    public static class AtaSmartParser
    {
        /// <summary>ATA SMART data page length.</summary>
        public const int SmartPageLength = 512;

        /// <summary>Well-known attribute IDs.</summary>
        public static class AttributeIds
        {
            /// <summary>Reallocated sector count.</summary>
            public const byte ReallocatedSectorCount = 5;

            /// <summary>Spin retry count.</summary>
            public const byte SpinRetryCount = 10;

            /// <summary>Power-on hours.</summary>
            public const byte PowerOnHours = 9;

            /// <summary>Power cycle count.</summary>
            public const byte PowerCycleCount = 12;

            /// <summary>Reported uncorrectable errors.</summary>
            public const byte ReportedUncorrectable = 187;

            /// <summary>Command timeout.</summary>
            public const byte CommandTimeout = 188;

            /// <summary>Temperature (common).</summary>
            public const byte Temperature = 194;

            /// <summary>Reallocation event count.</summary>
            public const byte ReallocationEventCount = 196;

            /// <summary>Current pending sector count.</summary>
            public const byte CurrentPendingSector = 197;

            /// <summary>Offline uncorrectable.</summary>
            public const byte OfflineUncorrectable = 198;

            /// <summary>UDMA CRC error count.</summary>
            public const byte UdmaCrcErrorCount = 199;

            /// <summary>Start/stop count.</summary>
            public const byte StartStopCount = 4;
        }

        /// <summary>Validates the ATA SMART checksum (sum of all 512 bytes == 0).</summary>
        public static bool IsChecksumValid(ReadOnlySpan<byte> page)
        {
            if (page.Length < SmartPageLength)
            {
                return false;
            }

            byte sum = 0;
            for (var i = 0; i < SmartPageLength; i++)
            {
                sum += page[i];
            }

            return sum == 0;
        }

        /// <summary>Parses SMART READ DATA attribute table (bytes 2..361).</summary>
        public static IReadOnlyList<SmartAttribute> ParseAttributes(
            ReadOnlySpan<byte> dataPage,
            ReadOnlySpan<byte> thresholdPage,
            bool requireChecksum = true)
        {
            if (dataPage.Length < SmartPageLength)
            {
                throw new InvalidDataException("SMART data page truncated.");
            }

            if (requireChecksum && !IsChecksumValid(dataPage))
            {
                throw new InvalidDataException("SMART data page checksum invalid.");
            }

            Dictionary<byte, byte>? thresholds = null;
            if (thresholdPage.Length >= SmartPageLength)
            {
                if (requireChecksum && !IsChecksumValid(thresholdPage))
                {
                    throw new InvalidDataException("SMART threshold page checksum invalid.");
                }

                thresholds = ParseThresholdMap(thresholdPage);
            }

            var list = new List<SmartAttribute>(30);
            var seen = new HashSet<byte>();
            // 30 attribute entries × 12 bytes starting at offset 2.
            for (var i = 0; i < 30; i++)
            {
                var offset = 2 + (i * 12);
                var id = dataPage[offset];
                if (id == 0)
                {
                    continue;
                }

                if (!seen.Add(id))
                {
                    // Duplicate IDs: keep first; still surface via parse without inventing data.
                    continue;
                }

                var flags = BinaryPrimitives.ReadUInt16LittleEndian(dataPage.Slice(offset + 1, 2));
                var current = dataPage[offset + 3];
                var worst = dataPage[offset + 4];
                var raw = ReadRaw48(dataPage.Slice(offset + 5, 6));
                byte? threshold = null;
                if (thresholds is not null && thresholds.TryGetValue(id, out var thr))
                {
                    threshold = thr;
                }

                list.Add(new SmartAttribute(
                    id,
                    current,
                    worst,
                    threshold,
                    raw,
                    flags,
                    NameFor(id)));
            }

            return list;
        }

        /// <summary>
        /// Interprets SMART RETURN STATUS cylinder registers.
        /// Classic pass: CylLow=0x4F CylHigh=0xC2; fail: 0xF4 / 0x2C.
        /// </summary>
        public static bool? InterpretReturnStatus(byte cylinderLow, byte cylinderHigh)
        {
            if (cylinderLow == 0x4F && cylinderHigh == 0xC2)
            {
                return true;
            }

            if (cylinderLow == 0xF4 && cylinderHigh == 0x2C)
            {
                return false;
            }

            return null;
        }

        /// <summary>
        /// Parses SCSI descriptor sense for ATA Status Return descriptor (0x09):
        /// LBA Mid/High hold SMART RETURN STATUS cylinders.
        /// </summary>
        /// <remarks>
        /// Callers must pass only the driver-returned sense length (for example SG_IO
        /// <c>sb_len_wr</c>), not an assumed full allocation. Truncated or invalid descriptor
        /// lengths fail closed without reading past the span.
        /// </remarks>
        public static bool TryExtractAtaCylindersFromSense(
            ReadOnlySpan<byte> sense,
            out byte cylinderLow,
            out byte cylinderHigh)
        {
            cylinderLow = 0;
            cylinderHigh = 0;
            if (sense.IsEmpty || sense.Length < 8)
            {
                return false;
            }

            var responseCode = sense[0] & 0x7F;
            if (responseCode is not (0x72 or 0x73))
            {
                return false;
            }

            // Descriptor-format additional sense length (byte 7); do not assume the full buffer.
            var declared = 8 + sense[7];
            var limit = Math.Min(sense.Length, declared);
            var index = 8;
            while (index + 1 < limit)
            {
                var descType = sense[index];
                var descLen = sense[index + 1];
                var descEnd = index + 2 + descLen;
                if (descLen == 0 || descEnd > limit)
                {
                    // Truncated or invalid descriptor — fail closed.
                    break;
                }

                // ATA Status Return descriptor (SAT): type 0x09, additional length typically 0x0C.
                // Cylinder low/high are at descriptor offsets 9 and 11 (need index+11 inclusive).
                if (descType == 0x09 && descLen >= 12 && index + 12 <= limit)
                {
                    cylinderLow = sense[index + 9];
                    cylinderHigh = sense[index + 11];
                    return true;
                }

                index = descEnd;
            }

            return false;
        }

        /// <summary>Builds a page with a valid checksum for tests.</summary>
        public static byte[] SealChecksum(Span<byte> page)
        {
            if (page.Length < SmartPageLength)
            {
                throw new ArgumentException("Page must be at least 512 bytes.", nameof(page));
            }

            byte sum = 0;
            for (var i = 0; i < SmartPageLength - 1; i++)
            {
                sum += page[i];
            }

            page[SmartPageLength - 1] = (byte)(0 - sum);
            return page.Slice(0, SmartPageLength).ToArray();
        }

        /// <summary>Parses the ATA SMART thresholds page into id→threshold.</summary>
        /// <param name="thresholdPage">512-byte thresholds page.</param>
        /// <returns>Map of attribute id to threshold byte.</returns>
        private static Dictionary<byte, byte> ParseThresholdMap(ReadOnlySpan<byte> thresholdPage)
        {
            var map = new Dictionary<byte, byte>();
            for (var i = 0; i < 30; i++)
            {
                var offset = 2 + (i * 12);
                var id = thresholdPage[offset];
                if (id == 0)
                {
                    continue;
                }

                map[id] = thresholdPage[offset + 1];
            }

            return map;
        }

        /// <summary>Reads a little-endian 48-bit raw attribute value.</summary>
        /// <param name="raw6">Six raw bytes.</param>
        /// <returns>Raw value as ulong.</returns>
        private static ulong ReadRaw48(ReadOnlySpan<byte> raw6)
        {
            ulong value = 0;
            for (var i = 0; i < 6; i++)
            {
                value |= (ulong)raw6[i] << (8 * i);
            }

            return value;
        }

        /// <summary>Well-known ATA attribute name for recognized ids.</summary>
        /// <param name="id">Attribute id.</param>
        /// <returns>Name when known; otherwise null.</returns>
        private static string? NameFor(byte id) => id switch
        {
            AttributeIds.StartStopCount => "StartStopCount",
            AttributeIds.ReallocatedSectorCount => "ReallocatedSectorCount",
            AttributeIds.PowerOnHours => "PowerOnHours",
            AttributeIds.SpinRetryCount => "SpinRetryCount",
            AttributeIds.PowerCycleCount => "PowerCycleCount",
            AttributeIds.ReportedUncorrectable => "ReportedUncorrectable",
            AttributeIds.CommandTimeout => "CommandTimeout",
            AttributeIds.Temperature => "Temperature",
            AttributeIds.ReallocationEventCount => "ReallocationEventCount",
            AttributeIds.CurrentPendingSector => "CurrentPendingSector",
            AttributeIds.OfflineUncorrectable => "OfflineUncorrectable",
            AttributeIds.UdmaCrcErrorCount => "UdmaCrcErrorCount",
            _ => null,
        };
    }
}
