using System.Buffers.Binary;
using System.Numerics;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Parses NVMe SMART / Health Information Log Page (LID 0x02, 512 bytes).</summary>
    public static class NvmeSmartParser
    {
        /// <summary>NVMe SMART log page length.</summary>
        public const int LogPageLength = 512;

        /// <summary>Parsed NVMe health fields.</summary>
        public sealed class NvmeSmartFields
        {
            /// <summary>Critical Warning bitfield.</summary>
            public byte CriticalWarning { get; init; }

            /// <summary>Composite temperature in Kelvin (NVMe raw).</summary>
            public ushort CompositeTemperatureKelvin { get; init; }

            /// <summary>Composite temperature in Celsius.</summary>
            public int CompositeTemperatureCelsius => CompositeTemperatureKelvin - 273;

            /// <summary>Available spare percent.</summary>
            public byte AvailableSpare { get; init; }

            /// <summary>Available spare threshold.</summary>
            public byte AvailableSpareThreshold { get; init; }

            /// <summary>Percentage used.</summary>
            public byte PercentageUsed { get; init; }

            /// <summary>Data units read (NVMe 1000× 512B units semantics preserved as raw counter).</summary>
            public BigInteger DataUnitsRead { get; init; }

            /// <summary>Data units written.</summary>
            public BigInteger DataUnitsWritten { get; init; }

            /// <summary>Host read commands.</summary>
            public BigInteger HostReadCommands { get; init; }

            /// <summary>Host write commands.</summary>
            public BigInteger HostWriteCommands { get; init; }

            /// <summary>Controller busy time (minutes).</summary>
            public BigInteger ControllerBusyTime { get; init; }

            /// <summary>Power cycles.</summary>
            public BigInteger PowerCycles { get; init; }

            /// <summary>Power-on hours.</summary>
            public BigInteger PowerOnHours { get; init; }

            /// <summary>Unsafe shutdowns.</summary>
            public BigInteger UnsafeShutdowns { get; init; }

            /// <summary>Media and data integrity errors.</summary>
            public BigInteger MediaAndDataIntegrityErrors { get; init; }

            /// <summary>Error information log entries.</summary>
            public BigInteger NumberOfErrorInformationLogEntries { get; init; }

            /// <summary>Warning composite temperature time (minutes).</summary>
            public uint WarningCompositeTemperatureTime { get; init; }

            /// <summary>Critical composite temperature time (minutes).</summary>
            public uint CriticalCompositeTemperatureTime { get; init; }
        }

        /// <summary>Parses a 512-byte NVMe SMART log page (little-endian).</summary>
        public static NvmeSmartFields Parse(ReadOnlySpan<byte> page)
        {
            if (page.Length < LogPageLength)
            {
                throw new InvalidDataException("NVMe SMART log page truncated.");
            }

            return new NvmeSmartFields
            {
                CriticalWarning = page[0],
                CompositeTemperatureKelvin = BinaryPrimitives.ReadUInt16LittleEndian(page.Slice(1, 2)),
                AvailableSpare = page[3],
                AvailableSpareThreshold = page[4],
                PercentageUsed = page[5],
                DataUnitsRead = ReadUInt128(page.Slice(32, 16)),
                DataUnitsWritten = ReadUInt128(page.Slice(48, 16)),
                HostReadCommands = ReadUInt128(page.Slice(64, 16)),
                HostWriteCommands = ReadUInt128(page.Slice(80, 16)),
                ControllerBusyTime = ReadUInt128(page.Slice(96, 16)),
                PowerCycles = ReadUInt128(page.Slice(112, 16)),
                PowerOnHours = ReadUInt128(page.Slice(128, 16)),
                UnsafeShutdowns = ReadUInt128(page.Slice(144, 16)),
                MediaAndDataIntegrityErrors = ReadUInt128(page.Slice(160, 16)),
                NumberOfErrorInformationLogEntries = ReadUInt128(page.Slice(176, 16)),
                WarningCompositeTemperatureTime = BinaryPrimitives.ReadUInt32LittleEndian(page.Slice(192, 4)),
                CriticalCompositeTemperatureTime = BinaryPrimitives.ReadUInt32LittleEndian(page.Slice(196, 4)),
            };
        }

        /// <summary>Converts a 128-bit little-endian counter without truncating to 32-bit.</summary>
        public static BigInteger ReadUInt128(ReadOnlySpan<byte> bytes16)
        {
            if (bytes16.Length < 16)
            {
                throw new ArgumentException("Expected 16 bytes.", nameof(bytes16));
            }

            // BigInteger(byte[]) expects little-endian two's complement; force unsigned via trailing 0.
            Span<byte> padded = stackalloc byte[17];
            bytes16.CopyTo(padded);
            padded[16] = 0;
            return new BigInteger(padded);
        }

        /// <summary>Critical warning bits of interest (NVMe Base Spec).</summary>
        public static class CriticalWarningBits
        {
            /// <summary>Available spare below threshold.</summary>
            public const byte AvailableSpareBelowThreshold = 1 << 0;

            /// <summary>Temperature above/below threshold.</summary>
            public const byte TemperatureThreshold = 1 << 1;

            /// <summary>NVM subsystem reliability degraded.</summary>
            public const byte ReliabilityDegraded = 1 << 2;

            /// <summary>Media in read-only.</summary>
            public const byte MediaReadOnly = 1 << 3;

            /// <summary>Volatile memory backup failed.</summary>
            public const byte VolatileMemoryBackupFailed = 1 << 4;
        }
    }
}
