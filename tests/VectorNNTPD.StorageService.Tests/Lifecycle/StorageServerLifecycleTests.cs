using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting.Systemd;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Lifecycle
{

    /// <summary>
    /// Common ApplicationLifecycle / ApplicationServiceManager and systemd READY/watchdog contracts for Storage.
    /// </summary>
    public sealed class StorageServerLifecycleTests
    {
        [Fact]
        /// <summary>
        /// Startup failure rolls back already-started services in reverse registration order.
        /// </summary>
        public async Task ApplicationServiceManager_starts_in_registration_order_and_rolls_back()
        {
            var started = new List<string>();
            var stopped = new List<string>();
            var cloudflare = new FakeApplicationService(
                "CloudflareDns",
                onStart: _ =>
                {
                    started.Add("CloudflareDns");
                    return Task.CompletedTask;
                },
                onStop: _ =>
                {
                    stopped.Add("CloudflareDns");
                    return Task.CompletedTask;
                });
            var acme = new FakeApplicationService(
                "AcmeCertificate",
                onStart: _ =>
                {
                    started.Add("AcmeCertificate");
                    return Task.CompletedTask;
                },
                onStop: _ =>
                {
                    stopped.Add("AcmeCertificate");
                    return Task.CompletedTask;
                });
            var listener = new FakeApplicationService(
                "StorageNntpListener",
                onStart: _ => throw new InvalidOperationException("listener-fail"),
                onStop: _ =>
                {
                    stopped.Add("StorageNntpListener");
                    return Task.CompletedTask;
                });

            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager(
                [cloudflare, acme, listener],
                options,
                NullLogger<ApplicationServiceManager>.Instance);

            await Assert.ThrowsAsync<InvalidOperationException>(() => manager.StartAsync(CancellationToken.None));
            Assert.Equal(["CloudflareDns", "AcmeCertificate"], started);
            Assert.Equal(["AcmeCertificate", "CloudflareDns"], stopped);
        }

        [Fact]
        /// <summary>
        /// Graceful lifecycle stop stops services in reverse order and reaches Stopped.
        /// </summary>
        public async Task Graceful_shutdown_stops_in_reverse_order()
        {
            var stopped = new List<string>();
            var services = new IApplicationService[]
            {
                new FakeApplicationService("CloudflareDns", onStop: _ => { stopped.Add("CloudflareDns"); return Task.CompletedTask; }),
                new FakeApplicationService("AcmeCertificate", onStop: _ => { stopped.Add("AcmeCertificate"); return Task.CompletedTask; }),
                new FakeApplicationService("StorageNntpListener", onStop: _ => { stopped.Add("StorageNntpListener"); return Task.CompletedTask; }),
            };
            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager(services, options, NullLogger<ApplicationServiceManager>.Instance);
            var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);

            await lifecycle.StartAsync(CancellationToken.None);
            Assert.Equal(ApplicationState.Running, lifecycle.State);
            await lifecycle.StopAsync(CancellationToken.None);
            Assert.Equal(ApplicationState.Stopped, lifecycle.State);
            Assert.Equal(["StorageNntpListener", "AcmeCertificate", "CloudflareDns"], stopped);
        }

        [Fact]
        /// <summary>
        /// READY is sent only after lifecycle Running and host ApplicationStarted.
        /// </summary>
        public async Task Systemd_READY_only_after_Running_and_ApplicationStarted()
        {
            var notify = new FakeSystemdNotifyBridge { IsEnabled = true };
            var lifetime = new TestHostApplicationLifetime();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var service = new FakeApplicationService(
                "slow",
                onStart: async ct =>
                {
                    entered.TrySetResult();
                    await release.Task.WaitAsync(ct);
                });

            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager([service], options, NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            using var notifier = new SystemdLifecycleNotifier(
                lifecycle,
                lifetime,
                CreateHealthyApplicationHealth(lifecycle),
                notify,
                new FakeSystemdRuntime { IsLinux = true, IsSystemdService = true, IsNotifyEnabled = true },
                Options.Create(options),
                NullLogger<SystemdLifecycleNotifier>.Instance,
                new FakeTimeProvider());

            await notifier.StartAsync(CancellationToken.None);
            var start = lifecycle.StartAsync(CancellationToken.None);
            await entered.Task;
            Assert.Equal(ApplicationState.Starting, lifecycle.State);
            Assert.Equal(0, notify.ReadyCount);

            release.TrySetResult();
            await start;
            Assert.Equal(ApplicationState.Running, lifecycle.State);
            Assert.Equal(0, notify.ReadyCount);

            lifetime.SignalStarted();
            Assert.Equal(1, notify.ReadyCount);
        }

        [Fact]
        /// <summary>
        /// READY is not attempted while ApplicationStarted has not been signaled.
        /// </summary>
        public async Task Systemd_READY_is_not_sent_before_ApplicationStarted()
        {
            var notify = new FakeSystemdNotifyBridge();
            var lifetime = new TestHostApplicationLifetime();
            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager([], options, NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            using var notifier = CreateNotifier(lifecycle, lifetime, notify, options, new FakeTimeProvider());

            await notifier.StartAsync(CancellationToken.None);
            await lifecycle.StartAsync(CancellationToken.None);

            Assert.Equal(ApplicationState.Running, lifecycle.State);
            Assert.Equal(0, notify.ReadyCount);
            Assert.Equal(0, notify.ReadyAttemptCount);
        }

        [Fact]
        /// <summary>
        /// Transient READY notify failure is retried after ReadyRetryInterval.
        /// </summary>
        public async Task Systemd_READY_retries_after_transient_notify_failure()
        {
            var notify = new FakeSystemdNotifyBridge { ReadyFailuresRemaining = 1 };
            var lifetime = new TestHostApplicationLifetime();
            var options = StorageServerTestOptions.CreateValid();
            var time = new FakeTimeProvider();
            var manager = new ApplicationServiceManager([], options, NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            using var notifier = CreateNotifier(lifecycle, lifetime, notify, options, time);

            await notifier.StartAsync(CancellationToken.None);
            await lifecycle.StartAsync(CancellationToken.None);
            lifetime.SignalStarted();

            Assert.Equal(0, notify.ReadyCount);
            Assert.Equal(1, notify.ReadyAttemptCount);

            time.Advance(SystemdLifecycleNotifier.ReadyRetryInterval);

            Assert.Equal(1, notify.ReadyCount);
            Assert.Equal(2, notify.ReadyAttemptCount);
        }

        [Fact]
        /// <summary>
        /// ApplicationStopping suppresses an armed READY retry and records STOPPING.
        /// </summary>
        public async Task Systemd_shutdown_suppresses_armed_READY_retry()
        {
            var notify = new FakeSystemdNotifyBridge { ReadyFailuresRemaining = 1 };
            var lifetime = new TestHostApplicationLifetime();
            var options = StorageServerTestOptions.CreateValid();
            var time = new FakeTimeProvider();
            var manager = new ApplicationServiceManager([], options, NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            using var notifier = CreateNotifier(lifecycle, lifetime, notify, options, time);

            await notifier.StartAsync(CancellationToken.None);
            await lifecycle.StartAsync(CancellationToken.None);
            lifetime.SignalStarted();
            Assert.Equal(1, notify.ReadyAttemptCount);

            lifetime.SignalStopping();
            notify.ReadyFailuresRemaining = 0;
            time.Advance(SystemdLifecycleNotifier.ReadyRetryInterval * 2);

            Assert.Equal(0, notify.ReadyCount);
            Assert.Equal(1, notify.ReadyAttemptCount);
            Assert.Equal(1, notify.StoppingCount);
        }

        [Fact]
        /// <summary>
        /// Watchdog notify failures are swallowed and subsequent ticks continue without stopping the host.
        /// </summary>
        public async Task Systemd_watchdog_notify_failure_is_swallowed_and_next_tick_continues()
        {
            var notify = new FakeSystemdNotifyBridge { WatchdogFailuresRemaining = 1 };
            var lifetime = new TestHostApplicationLifetime();
            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager([], options, NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            await lifecycle.StartAsync(CancellationToken.None);
            var runtime = new FakeSystemdRuntime
            {
                IsLinux = true,
                IsSystemdService = true,
                IsNotifyEnabled = true,
                IsWatchdogConfigured = true,
                WatchdogTimeout = TimeSpan.FromMilliseconds(20),
            };
            var watchdog = new SystemdWatchdogService(
                runtime,
                notify,
                CreateHealthyApplicationHealth(lifecycle),
                lifetime,
                Options.Create(options),
                NullLogger<SystemdWatchdogService>.Instance);

            await watchdog.StartAsync(CancellationToken.None);
            try
            {
                await notify.WatchdogSucceeded.Task.WaitAsync(TimeSpan.FromSeconds(2));
                Assert.True(notify.WatchdogAttemptCount >= 2);
                Assert.False(lifetime.StopRequested);
                Assert.True(watchdog.IsActive);
            }
            finally
            {
                await watchdog.StopAsync(CancellationToken.None);
            }
        }

        /// <summary>
        /// Creates a SystemdLifecycleNotifier with Linux/notify-enabled fake runtime.
        /// </summary>
        /// <param name="lifecycle">Application lifecycle under test.</param>
        /// <param name="lifetime">Host application lifetime double.</param>
        /// <param name="notify">Fake notify bridge.</param>
        /// <param name="options">Storage options snapshot.</param>
        /// <param name="time">Time provider for READY retry.</param>
        /// <returns>Configured notifier.</returns>
        private static SystemdLifecycleNotifier CreateNotifier(
            ApplicationLifecycle lifecycle,
            IHostApplicationLifetime lifetime,
            FakeSystemdNotifyBridge notify,
            StorageServerOptions options,
            TimeProvider time) =>
            new(
                lifecycle,
                lifetime,
                CreateHealthyApplicationHealth(lifecycle, time),
                notify,
                new FakeSystemdRuntime { IsLinux = true, IsSystemdService = true, IsNotifyEnabled = true },
                Options.Create(options),
                NullLogger<SystemdLifecycleNotifier>.Instance,
                time);

        /// <summary>
        /// Builds lifecycle health with a served certificate already marked available (ACME observation substitute).
        /// </summary>
        private static ApplicationHealth CreateHealthyApplicationHealth(
            ApplicationLifecycle lifecycle,
            TimeProvider? time = null)
        {
            var clock = time ?? TimeProvider.System;
            var health = new ApplicationHealth(lifecycle, clock);
            var now = clock.GetUtcNow();
            health.MarkCertificateAvailable(notAfter: now.AddDays(30), notBefore: now.AddDays(-1));
            return health;
        }
    }

    /// <summary>
    /// Controllable systemd notify bridge for READY/STOPPING/watchdog assertions.
    /// </summary>
    internal sealed class FakeSystemdNotifyBridge : VectorNNTPD.StorageService.Hosting.Systemd.ISystemdNotifyBridge
    {
        /// <summary>
        /// Recorded notify payloads for diagnostics.
        /// </summary>
        private readonly List<string> _notifications = [];
        /// <summary>
        /// Successful READY notifications.
        /// </summary>
        private int _readyCount;
        /// <summary>
        /// READY attempt count including failures.
        /// </summary>
        private int _readyAttemptCount;
        /// <summary>
        /// Remaining intentional READY failures before success.
        /// </summary>
        private int _readyFailuresRemaining;
        /// <summary>
        /// STOPPING notification count.
        /// </summary>
        private int _stoppingCount;
        /// <summary>
        /// Watchdog notify attempt count.
        /// </summary>
        private int _watchdogAttemptCount;
        /// <summary>
        /// Remaining intentional watchdog failures before success.
        /// </summary>
        private int _watchdogFailuresRemaining;

        /// <summary>
        /// Whether notify is treated as enabled.
        /// </summary>
        public bool IsEnabled { get; set; } = true;

        /// <summary>
        /// Successful READY count.
        /// </summary>
        public int ReadyCount => Volatile.Read(ref _readyCount);

        /// <summary>
        /// READY attempts including failures.
        /// </summary>
        public int ReadyAttemptCount => Volatile.Read(ref _readyAttemptCount);

        /// <summary>
        /// Configurable remaining READY failures.
        /// </summary>
        public int ReadyFailuresRemaining
        {
            get => Volatile.Read(ref _readyFailuresRemaining);
            set => Volatile.Write(ref _readyFailuresRemaining, value);
        }

        /// <summary>
        /// STOPPING notification count.
        /// </summary>
        public int StoppingCount => Volatile.Read(ref _stoppingCount);

        /// <summary>
        /// Watchdog attempt count.
        /// </summary>
        public int WatchdogAttemptCount => Volatile.Read(ref _watchdogAttemptCount);

        /// <summary>
        /// Configurable remaining watchdog failures.
        /// </summary>
        public int WatchdogFailuresRemaining
        {
            get => Volatile.Read(ref _watchdogFailuresRemaining);
            set => Volatile.Write(ref _watchdogFailuresRemaining, value);
        }

        /// <summary>
        /// Completed on the first successful watchdog notify.
        /// </summary>
        public TaskCompletionSource WatchdogSucceeded { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// Snapshot of recorded notify payloads.
        /// </summary>
        public IReadOnlyList<string> Notifications => _notifications.ToArray();

        /// <summary>
        /// Records a READY attempt; throws while failures remain.
        /// </summary>
        public void NotifyReady()
        {
            Interlocked.Increment(ref _readyAttemptCount);
            if (Interlocked.Decrement(ref _readyFailuresRemaining) >= 0)
            {
                throw new InvalidOperationException("transient notify failure");
            }

            Interlocked.Increment(ref _readyCount);
            _notifications.Add("READY=1");
        }

        /// <summary>
        /// Records a STOPPING notification.
        /// </summary>
        public void NotifyStopping()
        {
            Interlocked.Increment(ref _stoppingCount);
            _notifications.Add("STOPPING=1");
        }

        /// <summary>
        /// Records a STATUS notification.
        /// </summary>
        /// <param name="status">Status text.</param>
        public void NotifyStatus(string status) => _notifications.Add("STATUS=" + status);

        /// <summary>
        /// Records a watchdog attempt; throws while failures remain, then signals success.
        /// </summary>
        public void NotifyWatchdog()
        {
            Interlocked.Increment(ref _watchdogAttemptCount);
            if (Interlocked.Decrement(ref _watchdogFailuresRemaining) >= 0)
            {
                throw new IOException("transient watchdog notify failure");
            }

            _notifications.Add("WATCHDOG=1");
            WatchdogSucceeded.TrySetResult();
        }
    }

    /// <summary>
    /// Mutable ISystemdRuntime double for notifier and watchdog tests.
    /// </summary>
    internal sealed class FakeSystemdRuntime : VectorNNTPD.StorageService.Hosting.Systemd.ISystemdRuntime
    {
        /// <summary>
        /// Simulated Linux host flag.
        /// </summary>
        public bool IsLinux { get; set; }

        /// <summary>
        /// Simulated systemd service flag.
        /// </summary>
        public bool IsSystemdService { get; set; }

        /// <summary>
        /// Simulated sd_notify enablement.
        /// </summary>
        public bool IsNotifyEnabled { get; set; }

        /// <summary>
        /// Configured watchdog timeout when enabled.
        /// </summary>
        public TimeSpan? WatchdogTimeout { get; set; }

        /// <summary>
        /// Whether watchdog is configured.
        /// </summary>
        public bool IsWatchdogConfigured { get; set; }
    }

    /// <summary>
    /// Controllable IHostApplicationLifetime for READY gating tests.
    /// </summary>
    internal sealed class TestHostApplicationLifetime : IHostApplicationLifetime
    {
        /// <summary>
        /// Source for ApplicationStarted.
        /// </summary>
        private readonly CancellationTokenSource _started = new();
        /// <summary>
        /// Source for ApplicationStopping.
        /// </summary>
        private readonly CancellationTokenSource _stopping = new();
        /// <summary>
        /// Source for ApplicationStopped.
        /// </summary>
        private readonly CancellationTokenSource _stopped = new();

        /// <inheritdoc />
        public CancellationToken ApplicationStarted => _started.Token;

        /// <inheritdoc />
        public CancellationToken ApplicationStopping => _stopping.Token;

        /// <inheritdoc />
        public CancellationToken ApplicationStopped => _stopped.Token;

        /// <summary>
        /// True after StopApplication is called.
        /// </summary>
        public bool StopRequested { get; private set; }

        /// <summary>
        /// Signals ApplicationStarted.
        /// </summary>
        public void SignalStarted() => _started.Cancel();

        /// <summary>
        /// Signals ApplicationStopping.
        /// </summary>
        public void SignalStopping() => _stopping.Cancel();

        /// <summary>
        /// Marks stop requested and signals ApplicationStopping.
        /// </summary>
        public void StopApplication()
        {
            StopRequested = true;
            SignalStopping();
        }
    }
}
