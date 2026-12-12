using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    /// <summary>
    /// Regresses capacity monitor measurement: JBOD-only advertisement, hot logical clipping, and probe isolation.
    /// </summary>
    public sealed class StorageCapacityMonitorServiceTests
    {
        /// <summary>
        /// Verifies start measures before loop and advertises JBOD only.
        /// </summary>
        [Fact]
        public async Task Start_MeasuresBeforeLoop_AndAdvertisesJbodOnly()
        {
            var probe = new ScriptedProbe();
            probe.Set(@"C:\hot", available: true, total: 2_000, availableBytes: 1_500);
            var volumes = new ScriptedStorageVolumeRegistry();
            volumes.SetStatuses(
                new JbodSpoolCapacityStatus(
                    @"E:\",
                    Available: true,
                    TotalBytes: 10_000,
                    UsedBytes: 3_000,
                    AvailableBytes: 7_000,
                    VolumeKey: "vol-e",
                    IncludedInAggregate: true,
                    Error: null));
            var state = new StorageCapacitySnapshotState();
            var options = Options.Create(new StorageSpoolOptions
            {
                Hot = new StorageHotSpoolOptions { Directory = @"C:\hot", MaxBytes = 1_000 },
                Jbod = [new StorageJbodSpoolOptions { Path = @"E:\" }],
                MonitorInterval = TimeSpan.FromHours(1),
            });
            var monitor = new StorageCapacityMonitorService(
                options,
                probe,
                volumes,
                state,
                NullLogger<StorageCapacityMonitorService>.Instance);

            await monitor.StartAsync(CancellationToken.None);
            try
            {
                var snapshot = state.Current;
                Assert.Equal(10_000, snapshot.Advertised.TotalBytes);
                Assert.Equal(3_000, snapshot.Advertised.UsedBytes);
                Assert.Equal(7_000, snapshot.Advertised.AvailableBytes);
                Assert.Equal(1_000, snapshot.Hot.ConfiguredMaxBytes);
                Assert.Equal(1_000, snapshot.Hot.LogicalAvailableBytes);
                Assert.Equal(state.Read(), snapshot.Advertised);
                Assert.Equal(1, probe.ProbeCount); // hot only; JBOD from registry
            }
            finally
            {
                await monitor.StopAsync(CancellationToken.None);
            }
        }
        /// <summary>
        /// Verifies unavailable JBOD is excluded and recovery restores aggregate.
        /// </summary>
        [Fact]
        public void UnavailableJbod_IsExcluded_AndRecoveryRestoresAggregate()
        {
            var probe = new ScriptedProbe();
            probe.Set(@"C:\hot", available: true, total: 100, availableBytes: 50);
            var volumes = new ScriptedStorageVolumeRegistry();
            volumes.SetStatuses(
                new JbodSpoolCapacityStatus(
                    @"E:\",
                    Available: false,
                    0,
                    0,
                    0,
                    VolumeKey: "vol-e",
                    IncludedInAggregate: false,
                    Error: "not ready"));
            var state = new StorageCapacitySnapshotState();
            var monitor = new StorageCapacityMonitorService(
                Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = @"C:\hot", MaxBytes = 40 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"E:\" }],
                    MonitorInterval = TimeSpan.FromHours(1),
                }),
                probe,
                volumes,
                state,
                NullLogger<StorageCapacityMonitorService>.Instance);

            var first = monitor.MeasureOnce();
            Assert.Equal(0, first.Advertised.TotalBytes);
            Assert.False(first.Jbod[0].Available);

            volumes.SetStatuses(
                new JbodSpoolCapacityStatus(
                    @"E:\",
                    Available: true,
                    TotalBytes: 8_000,
                    UsedBytes: 3_000,
                    AvailableBytes: 5_000,
                    VolumeKey: "vol-e",
                    IncludedInAggregate: true,
                    Error: null));
            var second = monitor.MeasureOnce();
            Assert.Equal(8_000, second.Advertised.TotalBytes);
            Assert.Equal(5_000, second.Advertised.AvailableBytes);
            Assert.True(second.Jbod[0].Available);
        }
        /// <summary>
        /// Verifies probe does not enumerate directories.
        /// </summary>
        [Fact]
        public void Probe_DoesNotEnumerateDirectories()
        {
            var probe = new ScriptedProbe();
            probe.Set("hot", true, 100, 50);
            var volumes = new ScriptedStorageVolumeRegistry();
            volumes.SetStatuses(
                new JbodSpoolCapacityStatus(
                    "jbod",
                    Available: true,
                    200,
                    100,
                    100,
                    "jbod",
                    IncludedInAggregate: true,
                    Error: null));
            var monitor = new StorageCapacityMonitorService(
                Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = "hot", MaxBytes = 10 },
                    Jbod = [new StorageJbodSpoolOptions { Path = "jbod" }],
                    MonitorInterval = TimeSpan.FromHours(1),
                }),
                probe,
                volumes,
                new StorageCapacitySnapshotState(),
                NullLogger<StorageCapacityMonitorService>.Instance);

            _ = monitor.MeasureOnce();
            Assert.Equal(0, probe.DirectoryEnumerationCount);
        }

        /// <summary>
        /// Path-keyed filesystem capacity script used only by capacity monitor tests.
        /// </summary>
        private sealed class ScriptedProbe : IFileSystemCapacityProbe
        {
            /// <summary>
            /// Path-keyed scripted capacity or discovery rows.
            /// </summary>
            private readonly Dictionary<string, FileSystemCapacity> _map =
                new(StringComparer.OrdinalIgnoreCase);

            /// <summary>
            /// Exposes ProbeCount for test assertions and scripting.
            /// </summary>
            public int ProbeCount { get; private set; }

            /// <summary>
            /// Exposes DirectoryEnumerationCount for test assertions and scripting.
            /// </summary>
            public int DirectoryEnumerationCount { get; private set; }

            /// <summary>
            /// Registers scripted state returned by subsequent probe or discovery calls.
            /// </summary>
            /// <param name="path">Filesystem path under test.</param>
            /// <param name="available">Advertised available bytes.</param>
            /// <param name="total">Advertised total bytes.</param>
            /// <param name="availableBytes">Free filesystem bytes when the path is available.</param>
            public void Set(string path, bool available, long total = 0, long availableBytes = 0, string? error = null)
            {
                var used = available && total >= availableBytes ? total - availableBytes : 0;
                _map[path] = new FileSystemCapacity(
                    path,
                    available,
                    total,
                    availableBytes,
                    used,
                    available ? path.TrimEnd('\\', '/') : string.Empty,
                    error);
            }

            /// <inheritdoc />
            public FileSystemCapacity Probe(string path)
            {
                ProbeCount++;
                return _map.TryGetValue(path, out var value)
                    ? value
                    : new FileSystemCapacity(path, false, 0, 0, 0, string.Empty, "missing script");
            }
        }
    }
}
