using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    /// <summary>
    /// Regresses Healthy-JBOD aggregation and hot logical-capacity clipping used for cache.broadcast advertisements.
    /// </summary>
    public sealed class StorageCapacityAggregatorTests
    {
        /// <summary>
        /// Verifies aggregate JBOD sums available paths only.
        /// </summary>
        [Fact]
        public void AggregateJbod_SumsAvailablePaths_Only()
        {
            var snapshot = StorageCapacityAggregator.AggregateJbod(
            [
                new JbodSpoolCapacityStatus(@"E:\", true, 100, 40, 60, "E:", true, null),
                new JbodSpoolCapacityStatus("/mnt/a", false, 0, 0, 0, string.Empty, false, "missing"),
                new JbodSpoolCapacityStatus("/mnt/b", true, 200, 50, 150, "/mnt/b", true, null),
            ]);

            Assert.Equal(300, snapshot.TotalBytes);
            Assert.Equal(90, snapshot.UsedBytes);
            Assert.Equal(210, snapshot.AvailableBytes);
        }
        /// <summary>
        /// Verifies aggregate JBOD deduplicates same volume key.
        /// </summary>
        [Fact]
        public void AggregateJbod_DeduplicatesSameVolumeKey()
        {
            var snapshot = StorageCapacityAggregator.AggregateJbod(
            [
                new JbodSpoolCapacityStatus(@"E:\a", true, 100, 10, 90, "E:", true, null),
                new JbodSpoolCapacityStatus(@"E:\b", true, 100, 10, 90, "E:", true, null),
            ]);

            Assert.Equal(100, snapshot.TotalBytes);
            Assert.Equal(10, snapshot.UsedBytes);
            Assert.Equal(90, snapshot.AvailableBytes);
        }
        /// <summary>
        /// Verifies aggregate JBOD overflow throws.
        /// </summary>
        [Fact]
        public void AggregateJbod_Overflow_Throws()
        {
            Assert.Throws<OverflowException>(() => StorageCapacityAggregator.AggregateJbod(
            [
                new JbodSpoolCapacityStatus("a", true, long.MaxValue, 1, long.MaxValue - 1, "a", true, null),
                new JbodSpoolCapacityStatus("b", true, 1, 0, 1, "b", true, null),
            ]));
        }
        /// <summary>
        /// Verifies build hot status uses min of configured max and physical available.
        /// </summary>
        [Fact]
        public void BuildHotStatus_UsesMinOfConfiguredMaxAndPhysicalAvailable()
        {
            var hot = StorageCapacityAggregator.BuildHotStatus(
                @"C:\hot",
                configuredMaxBytes: 1_000,
                new FileSystemCapacity(@"C:\hot", true, 10_000, 4_000, 6_000, "C:", null));

            Assert.True(hot.PathAvailable);
            Assert.Equal(1_000, hot.ConfiguredMaxBytes);
            Assert.Equal(10_000, hot.PhysicalTotalBytes);
            Assert.Equal(4_000, hot.PhysicalAvailableBytes);
            Assert.Equal(1_000, hot.LogicalAvailableBytes);
        }
        /// <summary>
        /// Verifies build hot status unavailable path does not advertise physical capacity.
        /// </summary>
        [Fact]
        public void BuildHotStatus_UnavailablePath_DoesNotAdvertisePhysicalCapacity()
        {
            var hot = StorageCapacityAggregator.BuildHotStatus(
                @"Z:\missing",
                configuredMaxBytes: 1_000,
                new FileSystemCapacity(@"Z:\missing", false, 0, 0, 0, string.Empty, "not ready"));

            Assert.False(hot.PathAvailable);
            Assert.Equal(0, hot.LogicalAvailableBytes);
            Assert.Equal("not ready", hot.Error);
        }
    }
}
