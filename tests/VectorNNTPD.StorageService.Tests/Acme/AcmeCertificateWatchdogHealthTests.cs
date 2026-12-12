using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Acme;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting.Systemd;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Acme
{
    /// <summary>
    /// Served-certificate watchdog health contracts for Storage ApplicationHealth and AcmeCertificateWatchdog.
    /// </summary>
    public sealed class AcmeCertificateWatchdogHealthTests
    {
        [Fact]
        public async Task No_served_certificate_observed_is_unhealthy_when_lifecycle_is_running()
        {
            await using var scope = await RunningLifecycleAsync();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            Assert.False(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Valid_served_certificate_is_healthy_when_lifecycle_is_running()
        {
            await using var scope = await RunningLifecycleAsync();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var material = CreateMaterial(scope.Time.GetUtcNow().AddDays(-1), scope.Time.GetUtcNow().AddDays(30));
            CreateWatchdog(health, scope.Time).OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: true);
            Assert.True(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Certificate_before_NotBefore_is_unhealthy()
        {
            await using var scope = await RunningLifecycleAsync();
            var now = scope.Time.GetUtcNow();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var material = CreateMaterial(now.AddHours(1), now.AddDays(30));
            Assert.True(AcmeCertificateWatchdog.CertificateRequiresWatchdogBlock(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false,
                utcNow: now));
            CreateWatchdog(health, scope.Time).OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false);
            Assert.False(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Certificate_before_NotAfter_is_healthy()
        {
            await using var scope = await RunningLifecycleAsync();
            var now = scope.Time.GetUtcNow();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var material = CreateMaterial(now.AddDays(-1), now.AddHours(2));
            CreateWatchdog(health, scope.Time).OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);
            Assert.False(AcmeCertificateWatchdog.CertificateRequiresWatchdogBlock(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false,
                utcNow: now));
        }

        [Fact]
        public async Task Certificate_at_exact_NotAfter_is_unhealthy()
        {
            await using var scope = await RunningLifecycleAsync();
            var started = scope.Time.GetUtcNow();
            var notAfter = started.AddHours(1);
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var material = CreateMaterial(started.AddDays(-1), notAfter);
            CreateWatchdog(health, scope.Time).OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);

            scope.Time.Advance(TimeSpan.FromHours(1));
            Assert.Equal(notAfter, scope.Time.GetUtcNow());
            Assert.False(health.IsHealthyForWatchdog);
            Assert.True(AcmeCertificateWatchdog.CertificateRequiresWatchdogBlock(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false,
                utcNow: scope.Time.GetUtcNow()));
        }

        [Fact]
        public async Task Certificate_after_NotAfter_is_unhealthy_without_new_observation()
        {
            await using var scope = await RunningLifecycleAsync();
            var started = scope.Time.GetUtcNow();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var material = CreateMaterial(started.AddDays(-1), started.AddHours(1));
            CreateWatchdog(health, scope.Time).OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false);
            scope.Time.Advance(TimeSpan.FromHours(2));
            Assert.False(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Replacement_publication_restores_health_and_uses_new_NotAfter()
        {
            await using var scope = await RunningLifecycleAsync();
            var started = scope.Time.GetUtcNow();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var watchdog = CreateWatchdog(health, scope.Time);
            var shortLived = CreateMaterial(started.AddDays(-1), started.AddHours(1));
            var replacement = CreateMaterial(started.AddDays(-1), started.AddDays(90));

            watchdog.OnObserved(
                new CertificateStatus(true, true, shortLived, "renewal_threshold"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);

            watchdog.OnObserved(
                new CertificateStatus(true, false, replacement, "ok"),
                renewalReplacedCertificate: true);
            scope.Time.Advance(TimeSpan.FromHours(2));
            Assert.True(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Renewal_due_while_served_certificate_remains_valid_does_not_block()
        {
            await using var scope = await RunningLifecycleAsync();
            var started = scope.Time.GetUtcNow();
            var material = CreateMaterial(started.AddDays(-1), started.AddDays(20));
            Assert.False(AcmeCertificateWatchdog.CertificateRequiresWatchdogBlock(
                new CertificateStatus(true, true, material, "renewal_threshold"),
                renewalReplacedCertificate: false,
                utcNow: started));

            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            CreateWatchdog(health, scope.Time).OnObserved(
                new CertificateStatus(true, true, material, "renewal_threshold"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Unreadable_observation_blocks_and_valid_observation_restores()
        {
            await using var scope = await RunningLifecycleAsync();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var watchdog = CreateWatchdog(health, scope.Time);
            var material = CreateMaterial(scope.Time.GetUtcNow().AddDays(-1), scope.Time.GetUtcNow().AddDays(30));
            watchdog.OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: true);
            Assert.True(health.IsHealthyForWatchdog);

            watchdog.OnUnreadable(new IOException("served identity unreadable"));
            Assert.False(health.IsHealthyForWatchdog);

            watchdog.OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Unavailable_or_expired_status_blocks_health()
        {
            await using var scope = await RunningLifecycleAsync();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var watchdog = CreateWatchdog(health, scope.Time);
            watchdog.OnObserved(
                new CertificateStatus(false, true, null, "unpublished"),
                renewalReplacedCertificate: false);
            Assert.False(health.IsHealthyForWatchdog);

            var expired = CreateMaterial(scope.Time.GetUtcNow().AddDays(-40), scope.Time.GetUtcNow().AddDays(-1));
            watchdog.OnObserved(
                new CertificateStatus(false, true, null, "expired"),
                renewalReplacedCertificate: false);
            Assert.False(health.IsHealthyForWatchdog);
            Assert.True(AcmeCertificateWatchdog.CertificateRequiresWatchdogBlock(
                new CertificateStatus(true, false, expired, "ok"),
                renewalReplacedCertificate: false,
                utcNow: scope.Time.GetUtcNow()));
        }

        [Fact]
        public async Task Failed_publication_observation_keeps_prior_valid_served_identity()
        {
            await using var scope = await RunningLifecycleAsync();
            var started = scope.Time.GetUtcNow();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var watchdog = CreateWatchdog(health, scope.Time);
            var served = CreateMaterial(started.AddDays(-1), started.AddDays(10));

            // Successful publish of current served leaf.
            watchdog.OnObserved(
                new CertificateStatus(true, true, served, "renewal_threshold"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);

            // Renewal wrote disk material but PublishFromPfx failed: ObserveServedCertificate still reports
            // the previous served identity (still valid). Health must not advance to an unpublished leaf.
            watchdog.OnObserved(
                new CertificateStatus(true, true, served, "renewal_threshold"),
                renewalReplacedCertificate: false);
            Assert.True(health.IsHealthyForWatchdog);

            scope.Time.Advance(TimeSpan.FromDays(11));
            Assert.False(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Lifecycle_not_running_is_unhealthy_even_with_valid_certificate()
        {
            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager([], options, NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-12T12:00:00Z"));
            var health = new ApplicationHealth(lifecycle, time);
            health.MarkCertificateAvailable(time.GetUtcNow().AddDays(30), time.GetUtcNow().AddDays(-1));
            Assert.False(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Unexpected_termination_is_unhealthy_even_with_valid_certificate()
        {
            var options = StorageServerTestOptions.CreateValid();
            var faulting = new FaultingExecutionService();
            var manager = new ApplicationServiceManager(
                [faulting],
                options,
                NullLogger<ApplicationServiceManager>.Instance);
            await using var lifecycle = new ApplicationLifecycle(
                manager,
                options,
                NullLogger<ApplicationLifecycle>.Instance);
            var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-12T12:00:00Z"));
            var health = new ApplicationHealth(lifecycle, time);
            health.MarkCertificateAvailable(time.GetUtcNow().AddDays(30), time.GetUtcNow().AddDays(-1));

            await lifecycle.StartAsync(CancellationToken.None);
            Assert.True(health.IsHealthyForWatchdog);

            faulting.Fault(new InvalidOperationException("boom"));
            await lifecycle.UnexpectedTermination.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.True(lifecycle.UnexpectedTermination.IsCompleted);
            Assert.False(health.IsHealthyForWatchdog);
        }

        [Fact]
        public async Task Shutdown_requested_is_unhealthy_even_with_valid_certificate()
        {
            await using var scope = await RunningLifecycleAsync();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            health.MarkCertificateAvailable(scope.Time.GetUtcNow().AddDays(30), scope.Time.GetUtcNow().AddDays(-1));
            Assert.True(health.IsHealthyForWatchdog);

            var stop = scope.Lifecycle.StopAsync(CancellationToken.None);
            Assert.True(scope.Lifecycle.ShutdownRequested);
            Assert.False(health.IsHealthyForWatchdog);
            await stop;
        }

        [Fact]
        public async Task Certificate_recovery_while_lifecycle_remains_running_restores_health()
        {
            await using var scope = await RunningLifecycleAsync();
            var health = new ApplicationHealth(scope.Lifecycle, scope.Time);
            var watchdog = CreateWatchdog(health, scope.Time);
            health.MarkCertificateUnavailable();
            Assert.False(health.IsHealthyForWatchdog);

            var material = CreateMaterial(scope.Time.GetUtcNow().AddDays(-1), scope.Time.GetUtcNow().AddDays(30));
            watchdog.OnObserved(
                new CertificateStatus(true, false, material, "ok"),
                renewalReplacedCertificate: true);
            Assert.Equal(ApplicationState.Running, scope.Lifecycle.State);
            Assert.True(health.IsHealthyForWatchdog);
        }

        private static AcmeCertificateWatchdog CreateWatchdog(ApplicationHealth health, TimeProvider time) =>
            new(health, NullLogger<AcmeCertificateWatchdog>.Instance, time);

        private static CertificateMaterial CreateMaterial(DateTimeOffset notBefore, DateTimeOffset notAfter) =>
            new([], ["cache01.example.test"], notBefore, notAfter);

        private static async Task<LifecycleScope> RunningLifecycleAsync()
        {
            var options = StorageServerTestOptions.CreateValid();
            var manager = new ApplicationServiceManager([], options, NullLogger<ApplicationServiceManager>.Instance);
            var lifecycle = new ApplicationLifecycle(manager, options, NullLogger<ApplicationLifecycle>.Instance);
            var time = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-12T12:00:00Z"));
            await lifecycle.StartAsync(CancellationToken.None);
            return new LifecycleScope(lifecycle, time);
        }

        private sealed class LifecycleScope : IAsyncDisposable
        {
            public LifecycleScope(ApplicationLifecycle lifecycle, FakeTimeProvider time)
            {
                Lifecycle = lifecycle;
                Time = time;
            }

            public ApplicationLifecycle Lifecycle { get; }

            public FakeTimeProvider Time { get; }

            public ValueTask DisposeAsync() => Lifecycle.DisposeAsync();
        }

        /// <summary>Application service whose Execution can be faulted after start to trigger unexpected termination.</summary>
        private sealed class FaultingExecutionService : IApplicationService
        {
            private readonly TaskCompletionSource _execution =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            public string Name => "faulting";

            public Task? Execution => _execution.Task;

            public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

            public void Fault(Exception exception) => _execution.TrySetException(exception);
        }
    }
}
