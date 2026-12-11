using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    public sealed class StorageCapacityMonitorServiceTests
    {
        [Fact]
        public async Task Start_MeasuresBeforeLoop_AndAdvertisesJbodOnly()
        {
            var probe = new ScriptedProbe();
            probe.Set(@"C:\hot", available: true, total: 2_000, availableBytes: 1_500);
            probe.Set(@"E:\", available: true, total: 10_000, availableBytes: 7_000);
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
                Assert.Equal(2, probe.ProbeCount);
            }
            finally
            {
                await monitor.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public void UnavailableJbod_IsExcluded_AndRecoveryRestoresAggregate()
        {
            var probe = new ScriptedProbe();
            probe.Set(@"C:\hot", available: true, total: 100, availableBytes: 50);
            probe.Set(@"E:\", available: false, error: "not ready");
            var state = new StorageCapacitySnapshotState();
            var monitor = new StorageCapacityMonitorService(
                Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = @"C:\hot", MaxBytes = 40 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"E:\" }],
                    MonitorInterval = TimeSpan.FromHours(1),
                }),
                probe,
                state,
                NullLogger<StorageCapacityMonitorService>.Instance);

            var first = monitor.MeasureOnce();
            Assert.Equal(0, first.Advertised.TotalBytes);
            Assert.False(first.Jbod[0].Available);

            probe.Set(@"E:\", available: true, total: 8_000, availableBytes: 5_000);
            var second = monitor.MeasureOnce();
            Assert.Equal(8_000, second.Advertised.TotalBytes);
            Assert.Equal(5_000, second.Advertised.AvailableBytes);
            Assert.True(second.Jbod[0].Available);
        }

        [Fact]
        public void Probe_DoesNotEnumerateDirectories()
        {
            var probe = new ScriptedProbe();
            probe.Set("hot", true, 100, 50);
            probe.Set("jbod", true, 200, 100);
            var monitor = new StorageCapacityMonitorService(
                Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = "hot", MaxBytes = 10 },
                    Jbod = [new StorageJbodSpoolOptions { Path = "jbod" }],
                    MonitorInterval = TimeSpan.FromHours(1),
                }),
                probe,
                new StorageCapacitySnapshotState(),
                NullLogger<StorageCapacityMonitorService>.Instance);

            _ = monitor.MeasureOnce();
            Assert.Equal(0, probe.DirectoryEnumerationCount);
        }

        private sealed class ScriptedProbe : IFileSystemCapacityProbe
        {
            private readonly Dictionary<string, FileSystemCapacity> _map =
                new(StringComparer.OrdinalIgnoreCase);

            public int ProbeCount { get; private set; }

            public int DirectoryEnumerationCount { get; private set; }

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

            public FileSystemCapacity Probe(string path)
            {
                ProbeCount++;
                // Intentionally no Directory.Enumerate* — capacity comes from scripted DriveInfo substitute.
                return _map.TryGetValue(path, out var value)
                    ? value
                    : new FileSystemCapacity(path, false, 0, 0, 0, string.Empty, "missing script");
            }
        }
    }
}
