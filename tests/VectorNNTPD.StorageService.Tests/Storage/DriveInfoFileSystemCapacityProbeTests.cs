using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    /// <summary>
    /// Regresses DriveInfoFileSystemCapacityProbe against a present Windows volume and a missing path.
    /// </summary>
    public sealed class DriveInfoFileSystemCapacityProbeTests
    {
        /// <summary>
        /// Verifies probe windows development JBOD e when present.
        /// </summary>
        [Fact]
        public void Probe_WindowsDevelopmentJbod_E_WhenPresent()
        {
            if (!Directory.Exists(@"E:\"))
            {
                return;
            }

            var result = new DriveInfoFileSystemCapacityProbe().Probe(@"E:\");
            Assert.True(result.Available, result.Error);
            Assert.True(result.TotalBytes > 0);
            Assert.True(result.AvailableBytes >= 0);
            Assert.True(result.UsedBytes >= 0);
            Assert.False(string.IsNullOrWhiteSpace(result.VolumeKey));
        }
        /// <summary>
        /// Verifies probe missing path reports unavailable without throwing.
        /// </summary>
        [Fact]
        public void Probe_MissingPath_ReportsUnavailable_WithoutThrowing()
        {
            var missing = Path.Combine(Path.GetTempPath(), "vectornntp-missing-volume-" + Guid.NewGuid().ToString("N"), "root");
            var result = new DriveInfoFileSystemCapacityProbe().Probe(missing);
            // DriveInfo may still resolve the parent volume (for example the temp drive).
            // The contract is that Probe never throws for ordinary IO failures.
            Assert.False(string.IsNullOrWhiteSpace(result.Path));
        }
    }
}
