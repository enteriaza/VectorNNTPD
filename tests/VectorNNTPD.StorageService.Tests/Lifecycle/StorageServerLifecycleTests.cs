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

    public sealed class StorageServerLifecycleTests
    {
        [Fact]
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
                new ApplicationHealth(lifecycle),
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
                new ApplicationHealth(lifecycle),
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

        private static SystemdLifecycleNotifier CreateNotifier(
            ApplicationLifecycle lifecycle,
            IHostApplicationLifetime lifetime,
            FakeSystemdNotifyBridge notify,
            StorageServerOptions options,
            TimeProvider time) =>
            new(
                lifecycle,
                lifetime,
                new ApplicationHealth(lifecycle),
                notify,
                new FakeSystemdRuntime { IsLinux = true, IsSystemdService = true, IsNotifyEnabled = true },
                Options.Create(options),
                NullLogger<SystemdLifecycleNotifier>.Instance,
                time);
    }

    internal sealed class FakeSystemdNotifyBridge : VectorNNTPD.StorageService.Hosting.Systemd.ISystemdNotifyBridge
    {
        private readonly List<string> _notifications = [];
        private int _readyCount;
        private int _readyAttemptCount;
        private int _readyFailuresRemaining;
        private int _stoppingCount;
        private int _watchdogAttemptCount;
        private int _watchdogFailuresRemaining;

        public bool IsEnabled { get; set; } = true;

        public int ReadyCount => Volatile.Read(ref _readyCount);

        public int ReadyAttemptCount => Volatile.Read(ref _readyAttemptCount);

        public int ReadyFailuresRemaining
        {
            get => Volatile.Read(ref _readyFailuresRemaining);
            set => Volatile.Write(ref _readyFailuresRemaining, value);
        }

        public int StoppingCount => Volatile.Read(ref _stoppingCount);

        public int WatchdogAttemptCount => Volatile.Read(ref _watchdogAttemptCount);

        public int WatchdogFailuresRemaining
        {
            get => Volatile.Read(ref _watchdogFailuresRemaining);
            set => Volatile.Write(ref _watchdogFailuresRemaining, value);
        }

        public TaskCompletionSource WatchdogSucceeded { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<string> Notifications => _notifications.ToArray();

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

        public void NotifyStopping()
        {
            Interlocked.Increment(ref _stoppingCount);
            _notifications.Add("STOPPING=1");
        }

        public void NotifyStatus(string status) => _notifications.Add("STATUS=" + status);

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

    internal sealed class FakeSystemdRuntime : VectorNNTPD.StorageService.Hosting.Systemd.ISystemdRuntime
    {
        public bool IsLinux { get; set; }

        public bool IsSystemdService { get; set; }

        public bool IsNotifyEnabled { get; set; }

        public TimeSpan? WatchdogTimeout { get; set; }

        public bool IsWatchdogConfigured { get; set; }
    }

    internal sealed class TestHostApplicationLifetime : IHostApplicationLifetime
    {
        private readonly CancellationTokenSource _started = new();
        private readonly CancellationTokenSource _stopping = new();
        private readonly CancellationTokenSource _stopped = new();

        public CancellationToken ApplicationStarted => _started.Token;

        public CancellationToken ApplicationStopping => _stopping.Token;

        public CancellationToken ApplicationStopped => _stopped.Token;

        public bool StopRequested { get; private set; }

        public void SignalStarted() => _started.Cancel();

        public void SignalStopping() => _stopping.Cancel();

        public void StopApplication()
        {
            StopRequested = true;
            SignalStopping();
        }
    }
}
