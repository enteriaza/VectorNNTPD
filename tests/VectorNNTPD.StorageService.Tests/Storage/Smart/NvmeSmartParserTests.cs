using System.Buffers.Binary;
using System.Numerics;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses NVMe SMART/health log parsing used by the native collector.
    /// </summary>
    public sealed class NvmeSmartParserTests
    {
        /// <summary>
        /// Verifies parse healthy page.
        /// </summary>
        [Fact]
        public void Parse_HealthyPage()
        {
            var page = new byte[512];
            page[0] = 0;
            BinaryPrimitives.WriteUInt16LittleEndian(page.AsSpan(1, 2), 300); // 27°C
            page[3] = 100;
            page[4] = 10;
            page[5] = 5;
            WriteU128(page.AsSpan(160, 16), 0);

            var fields = NvmeSmartParser.Parse(page);
            Assert.Equal(0, fields.CriticalWarning);
            Assert.Equal(27, fields.CompositeTemperatureCelsius);
            Assert.Equal(100, fields.AvailableSpare);
            Assert.Equal(5, fields.PercentageUsed);
            Assert.Equal(BigInteger.Zero, fields.MediaAndDataIntegrityErrors);
        }
        /// <summary>
        /// Verifies parse large counters not truncated.
        /// </summary>
        [Fact]
        public void Parse_LargeCounters_NotTruncated()
        {
            var page = new byte[512];
            BinaryPrimitives.WriteUInt16LittleEndian(page.AsSpan(1, 2), 273);
            // 2^64 + 5
            var value = BigInteger.One << 64;
            value += 5;
            WriteU128(page.AsSpan(32, 16), value);
            var fields = NvmeSmartParser.Parse(page);
            Assert.Equal(value, fields.DataUnitsRead);
        }
        /// <summary>
        /// Verifies parse truncated throws.
        /// </summary>
        [Fact]
        public void Parse_Truncated_Throws()
        {
            Assert.Throws<InvalidDataException>(() => NvmeSmartParser.Parse(new byte[64]));
        }

        /// <summary>
        /// Verifies write u128.
        /// </summary>
        /// <param name="dest">The dest argument.</param>
        /// <param name="value">The value argument.</param>
        private static void WriteU128(Span<byte> dest, BigInteger value)
        {
            var bytes = value.ToByteArray(isUnsigned: true, isBigEndian: false);
            bytes.AsSpan(0, Math.Min(16, bytes.Length)).CopyTo(dest);
        }
    }
}
