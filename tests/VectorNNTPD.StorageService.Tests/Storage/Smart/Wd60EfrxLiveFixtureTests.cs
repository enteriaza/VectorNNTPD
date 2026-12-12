using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regression fixtures captured from live Windows ATA pass-through against a WDC WD60EFRX
    /// (PhysicalDrive0) on 2026-12-11. Binary pages are read-only evidence, not scripted invent.
    /// </summary>
    public sealed class Wd60EfrxLiveFixtureTests
    {
        /// <summary>
        /// Verifies live captured smart read data parses healthy attributes.
        /// </summary>
        [Fact]
        public void LiveCaptured_SmartReadData_ParsesHealthyAttributes()
        {
            var data = LoadFixture("wd60efrx-smart-read-data.bin");
            var thresholds = LoadFixture("wd60efrx-smart-read-thresholds.bin");
            Assert.Equal(512, data.Length);
            Assert.True(AtaSmartParser.IsChecksumValid(data));
            Assert.True(AtaSmartParser.IsChecksumValid(thresholds));

            var attrs = AtaSmartParser.ParseAttributes(data, thresholds);
            Assert.Contains(attrs, a => a.Id == 5 && a.Raw == 0 && a.Name == "ReallocatedSectorCount");
            Assert.Contains(attrs, a => a.Id == 197 && a.Raw == 0 && a.Name == "CurrentPendingSector");
            Assert.Contains(attrs, a => a.Id == 198 && a.Raw == 0 && a.Name == "OfflineUncorrectable");
            Assert.Contains(attrs, a => a.Id == 199 && a.Raw == 0 && a.Name == "UdmaCrcErrorCount");
            Assert.Contains(attrs, a => a.Id == 9 && a.Raw == 71677 && a.Name == "PowerOnHours");
            Assert.Contains(attrs, a => a.Id == 194 && (a.Raw & 0xFF) == 31 && a.Name == "Temperature");

            var evaluator = new SmartHealthEvaluator(Options.Create(new StorageSmartOptions()));
            var snap = evaluator.EvaluateAta(attrs, overallHealthPassed: true, DateTimeOffset.UtcNow, null, data);
            Assert.Equal(SmartHealthState.Healthy, snap.Health);
            Assert.Equal(SmartConditionCategory.None, snap.ConditionCategory);
            Assert.Equal(31, snap.TemperatureCelsius);
        }
        /// <summary>
        /// Verifies live captured return status signature is pass.
        /// </summary>
        [Fact]
        public void LiveCaptured_ReturnStatusSignature_IsPass()
        {
            // Captured live: cyl 0x4F/0xC2 with ATA status 0x50 after IOCTL_ATA_PASS_THROUGH.
            Assert.True(AtaSmartParser.InterpretReturnStatus(0x4F, 0xC2));
        }

        /// <summary>
        /// Supports LoadFixture for the surrounding StorageService test.
        /// </summary>
        /// <param name="fileName">SQLite database file name.</param>
        private static byte[] LoadFixture(string fileName)
        {
            var path = Path.Combine(AppContext.BaseDirectory, "Storage", "Smart", "Fixtures", fileName);
            Assert.True(File.Exists(path), "Missing fixture: " + path);
            return File.ReadAllBytes(path);
        }
    }
}
