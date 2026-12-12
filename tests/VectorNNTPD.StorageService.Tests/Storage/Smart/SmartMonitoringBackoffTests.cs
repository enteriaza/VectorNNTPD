using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    public sealed class SmartMonitoringBackoffTests
    {
        [Fact]
        public async Task Backoff_SkipsCollection_UntilEligible_ThenResetsOnSuccess()
        {
            var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-11T12:00:00Z"));
            var collector = new CountingCollector();
            await using var harness = await MonitoringHarness.CreateAsync(time, collector, devices:
            [
                Device("serial:disk-a", @"\\.\PhysicalDrive0"),
            ]);

            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(1, collector.Calls);
            Assert.Equal(1, collector.Failures);

            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(1, collector.Calls); // skipped — still within initial backoff

            time.Advance(TimeSpan.FromSeconds(30));
            collector.SucceedNext = true;
            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(2, collector.Calls);
            Assert.Equal(1, collector.Successes);

            collector.SucceedNext = false;
            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(3, collector.Calls);
            time.Advance(TimeSpan.FromSeconds(29));
            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(3, collector.Calls); // fresh sequence after success → initial 30s again
        }

        [Fact]
        public async Task Backoff_IsPerDevice_AndReplacementKeyIsFresh()
        {
            var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-11T12:00:00Z"));
            var collector = new CountingCollector();
            var discovery = new MutableDiscovery(
            [
                Device("serial:disk-a", @"\\.\PhysicalDrive0"),
                Device("serial:disk-b", @"\\.\PhysicalDrive1"),
            ]);
            await using var harness = await MonitoringHarness.CreateAsync(time, collector, discovery);

            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(2, collector.Calls);

            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(2, collector.Calls); // both backing off

            discovery.SetDevices([Device("serial:disk-b", @"\\.\PhysicalDrive1")]);
            time.Advance(TimeSpan.FromSeconds(30));
            collector.SucceedNext = true;
            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(3, collector.Calls);
            Assert.Equal("serial:disk-b", collector.LastDurableKey);

            discovery.SetDevices([Device("serial:disk-new", @"\\.\PhysicalDrive0")]);
            collector.SucceedNext = false;
            await harness.Service.PollOnceAsync(CancellationToken.None);
            Assert.Equal(4, collector.Calls);
            Assert.Equal("serial:disk-new", collector.LastDurableKey);
        }

        [Fact]
        public async Task Cancellation_StopsInFlightPoll()
        {
            var time = new FakeTimeProvider();
            var collector = new CountingCollector { BlockUntilCancelled = true };
            await using var harness = await MonitoringHarness.CreateAsync(
                time,
                collector,
                devices: [Device("serial:disk-a", @"\\.\PhysicalDrive0")]);

            using var cts = new CancellationTokenSource();
            var poll = harness.Service.PollOnceAsync(cts.Token);
            await collector.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await poll);
        }

        [Fact]
        public async Task NoOverlappingCollection_ForSameDevice()
        {
            var time = new FakeTimeProvider();
            var collector = new CountingCollector { HoldGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
            await using var harness = await MonitoringHarness.CreateAsync(
                time,
                collector,
                devices: [Device("serial:disk-a", @"\\.\PhysicalDrive0")]);

            var first = harness.Service.PollOnceAsync(CancellationToken.None);
            await collector.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var second = harness.Service.PollOnceAsync(CancellationToken.None);
            await Task.Delay(50);
            Assert.Equal(1, collector.Calls);
            collector.HoldGate.SetResult();
            await first;
            await second;
            Assert.Equal(1, collector.Calls); // second poll saw in-flight and skipped
        }

        private static SmartDevice Device(string durableKey, string path) =>
            new(
                new SmartDeviceIdentity(
                    durableKey,
                    null,
                    durableKey.Replace("serial:", string.Empty, StringComparison.Ordinal),
                    "model",
                    null,
                    path,
                    SmartDeviceProtocol.Ata,
                    SmartIdentityConfidence.Strong),
                SupportsSmart: true,
                CorrelatedVolumeId: null,
                CorrelatedGeneration: null);

        private sealed class CountingCollector : ISmartDeviceCollector
        {
            public int Calls;
            public int Failures;
            public int Successes;
            public bool SucceedNext;
            public bool BlockUntilCancelled;
            public TaskCompletionSource? HoldGate;
            public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public string? LastDurableKey;

            public async Task<SmartCollectionResult> CollectAsync(
                SmartDevice device,
                SmartHealthSnapshot? previousSnapshot,
                TimeSpan timeout,
                CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref Calls);
                LastDurableKey = device.Identity.DurableKey;
                Entered.TrySetResult();
                if (HoldGate is not null)
                {
                    await HoldGate.Task.WaitAsync(cancellationToken);
                }

                if (BlockUntilCancelled)
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                }

                cancellationToken.ThrowIfCancellationRequested();
                if (SucceedNext)
                {
                    Interlocked.Increment(ref Successes);
                    return new SmartCollectionResult
                    {
                        Identity = device.Identity,
                        Status = SmartCollectionStatus.Succeeded,
                        Duration = TimeSpan.FromMilliseconds(1),
                        CompletedAtUtc = DateTimeOffset.UtcNow,
                        Snapshot = new SmartHealthSnapshot
                        {
                            Health = SmartHealthState.Healthy,
                            Protocol = SmartDeviceProtocol.Ata,
                            CollectedAtUtc = DateTimeOffset.UtcNow,
                        },
                    };
                }

                Interlocked.Increment(ref Failures);
                return new SmartCollectionResult
                {
                    Identity = device.Identity,
                    Status = SmartCollectionStatus.TransportError,
                    Duration = TimeSpan.FromMilliseconds(1),
                    CompletedAtUtc = DateTimeOffset.UtcNow,
                    ErrorDetail = "synthetic transport failure",
                };
            }
        }

        private sealed class MutableDiscovery : ISmartDeviceDiscovery
        {
            private IReadOnlyList<SmartDevice> _devices;

            public MutableDiscovery(IReadOnlyList<SmartDevice> devices) => _devices = devices;

            public string PlatformName => "test";

            public void SetDevices(IReadOnlyList<SmartDevice> devices) => _devices = devices;

            public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken) => _devices;
        }

        private sealed class FixedDiscovery(IReadOnlyList<SmartDevice> devices) : ISmartDeviceDiscovery
        {
            public string PlatformName => "test";

            public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken) => devices;
        }

        private sealed class MonitoringHarness : IAsyncDisposable
        {
            private readonly string _inventory;
            private readonly string _history;

            private MonitoringHarness(
                string inventory,
                string history,
                SmartMonitoringService service)
            {
                _inventory = inventory;
                _history = history;
                Service = service;
            }

            public SmartMonitoringService Service { get; }

            public static Task<MonitoringHarness> CreateAsync(
                TimeProvider time,
                ISmartDeviceCollector collector,
                IReadOnlyList<SmartDevice> devices) =>
                CreateAsync(time, collector, new FixedDiscovery(devices));

            public static Task<MonitoringHarness> CreateAsync(
                TimeProvider time,
                ISmartDeviceCollector collector,
                ISmartDeviceDiscovery discovery)
            {
                var inventory = Path.Combine(Path.GetTempPath(), "smart-mon-" + Guid.NewGuid().ToString("N"));
                var history = Path.Combine(Path.GetTempPath(), "smart-hist-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(inventory);
                Directory.CreateDirectory(history);

                var spool = Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = Path.Combine(inventory, "hot"), MaxBytes = 100 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"Z:\", VolumeId = "jbod-2000" }],
                    InventoryDirectory = inventory,
                });
                var registry = new StorageVolumeRegistry(spool, new FileStorageVolumeInventoryStore(inventory));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);

                var options = Options.Create(new StorageSmartOptions
                {
                    Enabled = true,
                    HistoryDirectory = history,
                    TransportFailureBackoffInitial = TimeSpan.FromSeconds(30),
                    TransportFailureBackoffMaximum = TimeSpan.FromMinutes(15),
                    MaxConcurrentCollections = 2,
                    DeviceCollectionTimeout = TimeSpan.FromSeconds(5),
                });
                var historyStore = new FileSmartObservationStore(history, retention: 8);
                var policy = new SmartVolumeHealthPolicy(registry, options);
                var service = new SmartMonitoringService(
                    options,
                    discovery,
                    collector,
                    historyStore,
                    policy,
                    registry,
                    NullLogger<SmartMonitoringService>.Instance,
                    time);
                return Task.FromResult(new MonitoringHarness(inventory, history, service));
            }

            public ValueTask DisposeAsync()
            {
                try
                {
                    Directory.Delete(_inventory, true);
                }
                catch (Exception)
                {
                }

                try
                {
                    Directory.Delete(_history, true);
                }
                catch (Exception)
                {
                }

                return ValueTask.CompletedTask;
            }
        }
    }
}
