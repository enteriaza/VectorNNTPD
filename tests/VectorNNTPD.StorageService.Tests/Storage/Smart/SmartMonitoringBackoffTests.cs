using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses SMART monitoring backoff after transport and collection failures.
    /// </summary>
    public sealed class SmartMonitoringBackoffTests
    {
        /// <summary>
        /// Verifies backoff skips collection until eligible then resets on success.
        /// </summary>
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
        /// <summary>
        /// Verifies backoff is per device and replacement key is fresh.
        /// </summary>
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
        /// <summary>
        /// Verifies cancellation stops in flight poll.
        /// </summary>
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
        /// <summary>
        /// Verifies no overlapping collection for same device.
        /// </summary>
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

        /// <summary>
        /// Supports Device for the surrounding StorageService test.
        /// </summary>
        /// <param name="durableKey">The durableKey argument.</param>
        /// <param name="path">Filesystem path under test.</param>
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

        /// <summary>
        /// CountingCollector test support type.
        /// </summary>
        private sealed class CountingCollector : ISmartDeviceCollector
        {
            /// <summary>
            /// Exposes Calls for test assertions and scripting.
            /// </summary>
            public int Calls;
            /// <summary>
            /// Exposes Failures for test assertions and scripting.
            /// </summary>
            public int Failures;
            /// <summary>
            /// Exposes Successes for test assertions and scripting.
            /// </summary>
            public int Successes;
            /// <summary>
            /// Exposes SucceedNext for test assertions and scripting.
            /// </summary>
            public bool SucceedNext;
            /// <summary>
            /// Exposes BlockUntilCancelled for test assertions and scripting.
            /// </summary>
            public bool BlockUntilCancelled;
            /// <summary>
            /// Verifies hold gate.
            /// </summary>
            public TaskCompletionSource? HoldGate;
            /// <summary>
            /// Verifies entered.
            /// </summary>
            /// <param name="RunContinuationsAsynchronously">The RunContinuationsAsynchronously argument.</param>
            public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            /// <summary>
            /// Exposes LastDurableKey for test assertions and scripting.
            /// </summary>
            public string? LastDurableKey;

            /// <summary>
            /// Verifies collect.
            /// </summary>
            /// <param name="device">The device argument.</param>
            /// <param name="previousSnapshot">The previousSnapshot argument.</param>
            /// <param name="timeout">Maximum time to wait before failing the wait helper.</param>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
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

        /// <summary>
        /// MutableDiscovery test support type.
        /// </summary>
        private sealed class MutableDiscovery : ISmartDeviceDiscovery
        {
            /// <summary>
            /// Verifies devices.
            /// </summary>
            private IReadOnlyList<SmartDevice> _devices;

            /// <summary>
            /// Creates a MutableDiscovery instance for the surrounding test scenario.
            /// </summary>
            /// <param name="devices">The devices argument.</param>
            public MutableDiscovery(IReadOnlyList<SmartDevice> devices) => _devices = devices;

            /// <inheritdoc />
            public string PlatformName => "test";

            /// <summary>
            /// Verifies set devices.
            /// </summary>
            /// <param name="devices">The devices argument.</param>
            public void SetDevices(IReadOnlyList<SmartDevice> devices) => _devices = devices;

            /// <summary>
            /// Supports Discover for the surrounding StorageService test.
            /// </summary>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
            public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken) => _devices;
        }

        /// <summary>
        /// FixedDiscovery test support type.
        /// </summary>
        /// <param name="devices">The devices argument.</param>
        private sealed class FixedDiscovery(IReadOnlyList<SmartDevice> devices) : ISmartDeviceDiscovery
        {
            /// <inheritdoc />
            public string PlatformName => "test";

            /// <summary>
            /// Supports Discover for the surrounding StorageService test.
            /// </summary>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
            public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken) => devices;
        }

        /// <summary>
        /// MonitoringHarness test support type.
        /// </summary>
        private sealed class MonitoringHarness : IAsyncDisposable
        {
            /// <summary>
            /// Verifies inventory.
            /// </summary>
            private readonly string _inventory;
            /// <summary>
            /// Verifies history.
            /// </summary>
            private readonly string _history;

            /// <summary>
            /// Creates a MonitoringHarness instance for the surrounding test scenario.
            /// </summary>
            /// <param name="inventory">The inventory argument.</param>
            /// <param name="history">The history argument.</param>
            /// <param name="service">The service argument.</param>
            private MonitoringHarness(
                string inventory,
                string history,
                SmartMonitoringService service)
            {
                _inventory = inventory;
                _history = history;
                Service = service;
            }

            /// <summary>
            /// Exposes Service for test assertions and scripting.
            /// </summary>
            public SmartMonitoringService Service { get; }

            /// <summary>
            /// Verifies create.
            /// </summary>
            /// <param name="time">The time argument.</param>
            /// <param name="collector">The collector argument.</param>
            /// <param name="devices">The devices argument.</param>
            public static Task<MonitoringHarness> CreateAsync(
                TimeProvider time,
                ISmartDeviceCollector collector,
                IReadOnlyList<SmartDevice> devices) =>
                CreateAsync(time, collector, new FixedDiscovery(devices));

            /// <summary>
            /// Verifies create.
            /// </summary>
            /// <param name="time">The time argument.</param>
            /// <param name="collector">The collector argument.</param>
            /// <param name="discovery">The discovery argument.</param>
            public static Task<MonitoringHarness> CreateAsync(
                TimeProvider time,
                ISmartDeviceCollector collector,
                ISmartDeviceDiscovery discovery)
            {
                var inventory = Path.Join(Path.GetTempPath(), "smart-mon-" + Guid.NewGuid().ToString("N"));
                var history = Path.Join(Path.GetTempPath(), "smart-hist-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(inventory);
                Directory.CreateDirectory(history);

                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Join(inventory, "hot"), MaxBytes = 100 },
                    ROCache = [new StorageROCacheOptions { Path = @"Z:\", VolumeId = "jbod-2000" }],
                });
                var registry = new StorageVolumeRegistry(spool, new SqliteStorageVolumeInventoryStore(Path.Join(inventory, "StorageMetadataDB.sqlite")));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);

                var options = Options.Create(new StorageSmartOptions
                {
                    Enabled = true,
                    TransportFailureBackoffInitial = TimeSpan.FromSeconds(30),
                    TransportFailureBackoffMaximum = TimeSpan.FromMinutes(15),
                    MaxConcurrentCollections = 2,
                    DeviceCollectionTimeout = TimeSpan.FromSeconds(5),
                });
                var historyStore = new SqliteSmartObservationStore(Path.Join(history, "StorageMetadataDB.sqlite"), TimeSpan.FromDays(183));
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

            /// <summary>
            /// Releases owned resources and deletes temporary directories when configured.
            /// </summary>
            public ValueTask DisposeAsync()
            {
                try
                {
                    Directory.Delete(_inventory, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                try
                {
                    Directory.Delete(_history, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                return ValueTask.CompletedTask;
            }
        }
    }
}
