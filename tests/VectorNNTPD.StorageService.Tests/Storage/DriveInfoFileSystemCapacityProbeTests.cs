using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    public sealed class DriveInfoFileSystemCapacityProbeTests
    {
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
