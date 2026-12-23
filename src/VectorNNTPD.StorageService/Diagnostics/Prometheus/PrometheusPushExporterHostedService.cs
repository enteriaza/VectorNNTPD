using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>
    /// Starts and stops Prometheus Pushgateway export when MySQL <c>prometheusurl</c> is a valid absolute HTTP(S) URI.
    /// </summary>
    /// <remarks>
    /// Failures never stop ingest or <c>ARTICLE</c> serving. Configuration refresh is observed on the push interval.
    /// Push success/failure counters are updated from the actual HTTP result of each attempt.
    /// When exporting is disabled, only the lightweight ambient metrics install remains.
    /// Sampled state (process, segment backlog, RWCache, migration, volumes, capacity, index size) is read
    /// from in-process state on the push loop and never touches the TAKETHIS or ARTICLE hot paths.
    /// The push loop owns an independent cancellation source cancelled only from
    /// <see cref="StopAsync"/>; it is not linked to the Generic Host startup token.
    /// The first sample and push run immediately after enablement, then every push interval.
    /// HTTPS uses standard .NET TLS validation against the operating system's trusted CA
    /// infrastructure (no application-managed PEM trust bundle). Auto-redirect is disabled so
    /// HTTPS never silently downgrades to HTTP.
    /// <c>storage_last_push_timestamp_seconds</c> is the authoritative application heartbeat;
    /// <c>storage_prometheus_exporter_up</c> is exporter health only and must not be treated as
    /// current liveness. Graceful stop DELETEs only this job/instance grouping; crashes rely on
    /// heartbeat staleness because DELETE cannot run.
    /// </remarks>
    internal sealed class PrometheusPushExporterHostedService : IHostedService, IAsyncDisposable
    {
        /// <summary>Pushgateway job name distinguishing StorageService from other pushers.</summary>
        internal const string JobName = "vectornntpd_storage";

        /// <summary>Default push interval.</summary>
        internal static readonly TimeSpan DefaultPushInterval = TimeSpan.FromSeconds(5);

        /// <summary>Bounded budget for Pushgateway grouping DELETE during shutdown.</summary>
        internal static readonly TimeSpan ShutdownDeleteBudget = TimeSpan.FromSeconds(2);

        /// <summary>Minimum gap between repeated push-failure warnings.</summary>
        private static readonly TimeSpan PushFailureLogInterval = TimeSpan.FromSeconds(60);

        private readonly INntpSharedConfigurationCatalogue _shared;
        private readonly IStoragePrometheusMetrics _metrics;
        private readonly MemoryDumpSegmentStore? _store;
        private readonly HotSegmentMigrationMetrics _migration;
        private readonly IStorageVolumeRegistry _volumes;
        private readonly StorageCapacitySnapshotState _capacity;
        private readonly StorageServerRuntimeOptionsSource? _runtimeSource;
        private readonly ILogger<PrometheusPushExporterHostedService> _logger;
        private readonly TimeProvider _time;
        private readonly TimeSpan _pushInterval;
        private readonly HttpMessageHandler _httpHandler;
        private readonly bool _ownsHttpHandler;
        private readonly bool _installAmbientMetrics;

        private readonly object _gate = new();
        private HttpClient? _http;
        private string? _activeEndpoint;
        private CancellationTokenSource? _loopCts;
        private Task? _loop;
        private long _lastPushFailureLogTimestamp;
        private int _consecutivePushFailures;
        private int _disposed;
        private bool _disabledLogged;
        private bool _pushSucceededLogged;
        private double _publishedLastPushTimestamp;

        // Baseline for cumulative volume I/O rejection counter (sampled as a delta).
        // Touched only by SampleLocalState, which runs on the single push loop (or serially from tests).
        private long _lastVolumeIoRejected;

        /// <summary>Process start UTC used for <c>storage_start_time_seconds</c> / uptime.</summary>
        private readonly DateTimeOffset _startedAtUtc;

        /// <summary>Prior sample wall timestamp for CPU ratio (TimeProvider ticks).</summary>
        private long _lastCpuSampleTimestamp;

        /// <summary>Prior <see cref="Process.TotalProcessorTime"/> for CPU ratio.</summary>
        private TimeSpan _lastTotalProcessorTime;

        /// <summary>Prior healthy volume count for recovery detection.</summary>
        private int _lastHealthyVolumes = -1;

        /// <summary>True after the first SampleLocalState call published start-time.</summary>
        private bool _startTimePublished;

        /// <summary>
        /// Creates the exporter hosted service.
        /// </summary>
        /// <param name="shared">Shared configuration catalogue supplying <c>prometheusurl</c>.</param>
        /// <param name="metrics">Metrics registry and recorder.</param>
        /// <param name="store">Hot segment store sampled for backlog, RWCache, and index size; null skips those gauges.</param>
        /// <param name="migration">Process-wide migration counters.</param>
        /// <param name="volumes">Volume registry sampled for aggregate health.</param>
        /// <param name="capacity">Capacity snapshot holder sampled for ROCache capacity.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="time">Clock and timer source; defaults to <see cref="TimeProvider.System"/>.</param>
        /// <param name="pushInterval">Push interval; non-positive or null selects <see cref="DefaultPushInterval"/>.</param>
        /// <param name="httpHandler">Optional handler (tests). When supplied, it is not disposed by this service.</param>
        /// <param name="installAmbientMetrics">
        /// When <see langword="true"/> (production default), installs ambient <see cref="StoragePrometheusMetrics.Current"/>
        /// for hot-path hooks. Tests that start the exporter should pass <see langword="false"/> so parallel suites
        /// are not affected by process-wide ambient installs (xUnit collection DisableParallelization only serializes
        /// within the collection).
        /// </param>
        /// <param name="runtimeSource">
        /// Optional runtime options source. When published with a non-empty FQDN, that value is preferred for the
        /// Pushgateway <c>instance</c> path over the metrics instance frozen at DI construction.
        /// </param>
        internal PrometheusPushExporterHostedService(
            INntpSharedConfigurationCatalogue shared,
            IStoragePrometheusMetrics metrics,
            MemoryDumpSegmentStore? store,
            HotSegmentMigrationMetrics migration,
            IStorageVolumeRegistry volumes,
            StorageCapacitySnapshotState capacity,
            ILogger<PrometheusPushExporterHostedService> logger,
            TimeProvider? time = null,
            TimeSpan? pushInterval = null,
            HttpMessageHandler? httpHandler = null,
            bool installAmbientMetrics = true,
            StorageServerRuntimeOptionsSource? runtimeSource = null)
        {
            _shared = shared ?? throw new ArgumentNullException(nameof(shared));
            _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
            _store = store;
            _migration = migration ?? throw new ArgumentNullException(nameof(migration));
            _volumes = volumes ?? throw new ArgumentNullException(nameof(volumes));
            _capacity = capacity ?? throw new ArgumentNullException(nameof(capacity));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _runtimeSource = runtimeSource;
            _time = time ?? TimeProvider.System;
            _installAmbientMetrics = installAmbientMetrics;
            _pushInterval = pushInterval is { } interval && interval > TimeSpan.Zero
                ? interval
                : DefaultPushInterval;
            _startedAtUtc = _time.GetUtcNow();
            if (httpHandler is null)
            {
                _httpHandler = CreateDefaultPushHttpHandler();
                _ownsHttpHandler = true;
            }
            else
            {
                _httpHandler = httpHandler;
                _ownsHttpHandler = false;
            }
        }

        /// <summary>
        /// Creates the production Pushgateway HTTP handler: platform TLS certificate validation
        /// (OS trusted CAs), no custom trust callbacks, and no automatic redirects
        /// (blocks HTTPS→HTTP downgrade).
        /// </summary>
        /// <returns>Caller-owned <see cref="SocketsHttpHandler"/>.</returns>
        /// <remarks>
        /// <see cref="System.Net.Security.SslClientAuthenticationOptions.RemoteCertificateValidationCallback"/>
        /// is left unset so .NET validates the chain, expiry, EKU, and hostname against the
        /// operating system's normal trust infrastructure.
        /// </remarks>
        internal static SocketsHttpHandler CreateDefaultPushHttpHandler() =>
            new()
            {
                AllowAutoRedirect = false,
            };

        /// <summary>Currently active push endpoint, or null when disabled. Test observation only.</summary>
        internal string? ActiveEndpoint
        {
            get
            {
                lock (_gate)
                {
                    return _activeEndpoint;
                }
            }
        }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            // Own the loop CTS explicitly. StopAsync is the only cancel path; do not link to the
            // Generic Host startup token (that token's CTS is disposed when host start completes).
            _ = cancellationToken;
            if (_installAmbientMetrics)
            {
                StoragePrometheusMetrics.Install(_metrics);
            }

            _metrics.SetUp(true);
            _metrics.SetStartTimeSeconds(_startedAtUtc.ToUnixTimeSeconds());
            _startTimePublished = true;
            _loopCts = new CancellationTokenSource();
            _loop = RunAsync(_loopCts.Token);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            var cts = _loopCts;
            if (cts is not null)
            {
                await cts.CancelAsync().ConfigureAwait(false);
            }

            var loop = _loop;
            if (loop is not null)
            {
                try
                {
                    await loop.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    // Bounded shutdown: abandon the loop; HTTP client still disposed below.
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Cancellation is the expected outcome of this wait.
                }
            }

            // Best-effort DELETE of this job/instance only. Never blocks shutdown on failure.
            // Crashes cannot run this path; stale last-push timestamps remain the liveness signal.
            await TryDeleteGroupingKeyAsync(ShutdownDeleteBudget).ConfigureAwait(false);

            _metrics.SetUp(false);
            _metrics.SetExporterEnabled(false);
            _metrics.SetPrometheusExporterUp(false);
            StopExport();
            if (_installAmbientMetrics)
            {
                StoragePrometheusMetrics.Install(null);
            }

            PrometheusExporterLogMessages.ExportStopped(_logger);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _loopCts?.Dispose();
            if (_ownsHttpHandler)
            {
                _httpHandler.Dispose();
            }
        }

        private async Task RunAsync(CancellationToken cancellationToken)
        {
            try
            {
                await SampleAndPushCycleAsync(cancellationToken).ConfigureAwait(false);
                using var timer = new PeriodicTimer(_pushInterval, _time);
                while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
                {
                    await SampleAndPushCycleAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
        }

        /// <summary>Reconciles configuration, samples gauges, and attempts one push when armed.</summary>
        private async Task SampleAndPushCycleAsync(CancellationToken cancellationToken)
        {
            try
            {
                ReconcileExporter();
                SampleLocalState();
                await TryPushAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex) && ex is not OperationCanceledException)
            {
                PrometheusExporterLogMessages.InitFailed(_logger, ex.GetType().Name);
            }
        }

        /// <summary>Starts, stops, or rebuilds export from the latest MySQL URL.</summary>
        internal void ReconcileExporter()
        {
            string? raw = null;
            try
            {
                raw = _shared.Current.PrometheusUrl;
            }
            catch (InvalidOperationException)
            {
                // Catalogue not published yet — keep export disabled until the next tick.
                EnsureDisabled("nntpsharedconfig not published yet");
                return;
            }

            if (!PrometheusUrlInterpreter.TryResolvePushEndpoint(raw, out var endpoint, out var reason))
            {
                EnsureDisabled(reason);
                return;
            }

            lock (_gate)
            {
                if (string.Equals(_activeEndpoint, endpoint, StringComparison.Ordinal))
                {
                    _metrics.SetExporterEnabled(true);
                    return;
                }

                var previous = _activeEndpoint;
                DisposeHttpClientLocked();
                try
                {
                    _http = new HttpClient(_httpHandler, disposeHandler: false)
                    {
                        Timeout = TimeSpan.FromSeconds(10),
                    };
                    _activeEndpoint = endpoint;
                    _consecutivePushFailures = 0;
                    _pushSucceededLogged = false;
                    _metrics.SetExporterEnabled(true);
                    _metrics.SetPrometheusExporterUp(true);
                    var pushInstance = ResolvePushInstance();
                    if (previous is null)
                    {
                        PrometheusExporterLogMessages.ExportEnabled(
                            _logger,
                            PrometheusUrlInterpreter.RedactForLog(endpoint),
                            JobName,
                            pushInstance,
                            (int)_pushInterval.TotalMilliseconds);
                    }
                    else
                    {
                        PrometheusExporterLogMessages.ExportReconfigured(
                            _logger,
                            PrometheusUrlInterpreter.RedactForLog(previous),
                            PrometheusUrlInterpreter.RedactForLog(endpoint));
                    }
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    _http = null;
                    _activeEndpoint = null;
                    _metrics.SetExporterEnabled(false);
                    _metrics.SetPrometheusExporterUp(false);
                    PrometheusExporterLogMessages.InitFailed(_logger, ex.GetType().Name);
                }
            }
        }

        /// <summary>Pushes the current registry once when export is enabled. Test observation only.</summary>
        internal Task PushOnceForTestsAsync(CancellationToken cancellationToken = default) =>
            TryPushAsync(cancellationToken);

        private void EnsureDisabled(string reason)
        {
            var stopped = false;
            lock (_gate)
            {
                if (_activeEndpoint is not null || _http is not null)
                {
                    DisposeHttpClientLocked();
                    stopped = true;
                    _disabledLogged = false;
                }
            }

            _metrics.SetExporterEnabled(false);
            _metrics.SetPrometheusExporterUp(false);
            if (stopped || !_disabledLogged)
            {
                _disabledLogged = true;
                PrometheusExporterLogMessages.ExportDisabled(_logger, reason);
            }
        }

        private void StopExport()
        {
            lock (_gate)
            {
                DisposeHttpClientLocked();
            }
        }

        private void DisposeHttpClientLocked()
        {
            var http = _http;
            _http = null;
            _activeEndpoint = null;
            _pushSucceededLogged = false;
            http?.Dispose();
        }

        private async Task TryPushAsync(CancellationToken cancellationToken)
        {
            string endpoint;
            HttpClient http;
            lock (_gate)
            {
                if (_activeEndpoint is null || _http is null)
                {
                    return;
                }

                endpoint = _activeEndpoint;
                http = _http;
            }

            var previousTimestamp = _publishedLastPushTimestamp;
            var pushTimestamp = _time.GetUtcNow().ToUnixTimeSeconds();
            try
            {
                _metrics.RecordPrometheusPushAttempt();
                // Stamp the heartbeat before collect so the Pushgateway payload carries this cycle's time.
                // On failure the local gauge is restored; Pushgateway retains the prior successful payload.
                _metrics.SetLastPushTimestampSeconds(pushTimestamp);
                await using var stream = new MemoryStream();
                await _metrics.Registry.CollectAndExportAsTextAsync(stream, cancellationToken).ConfigureAwait(false);
                var payload = stream.ToArray();
                using var content = new ByteArrayContent(payload);
                content.Headers.ContentType = new MediaTypeHeaderValue("text/plain")
                {
                    CharSet = Encoding.UTF8.WebName,
                };

                var pushInstance = ResolvePushInstance();
                var url = BuildPushUrl(endpoint, JobName, pushInstance);
                using var response = await http
                    .PostAsync(url, content, cancellationToken)
                    .ConfigureAwait(false);
                if (response.IsSuccessStatusCode)
                {
                    var priorFailures = _consecutivePushFailures;
                    _consecutivePushFailures = 0;
                    _publishedLastPushTimestamp = pushTimestamp;
                    _metrics.RecordPrometheusPushSuccess();
                    _metrics.SetPrometheusExporterUp(true);
                    OnPushSuccess(endpoint, pushInstance, priorFailures);
                    return;
                }

                _metrics.SetLastPushTimestampSeconds(previousTimestamp);
                OnPushFailure(new HttpRequestException(
                    $"Pushgateway returned {(int)response.StatusCode} {response.ReasonPhrase}."));
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _metrics.SetLastPushTimestampSeconds(previousTimestamp);
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _metrics.SetLastPushTimestampSeconds(previousTimestamp);
                OnPushFailure(ex);
            }
        }

        /// <summary>
        /// Prefers the published runtime FQDN over the metrics instance captured at DI construction
        /// (often <c>cache{ServerId:00}</c> before <c>nntpsharedconfig</c> publishes).
        /// </summary>
        private string ResolvePushInstance()
        {
            if (_runtimeSource is { IsPublished: true } source
                && !string.IsNullOrWhiteSpace(source.Current.Fqdn))
            {
                return source.Current.Fqdn;
            }

            return _metrics.Instance;
        }

        private void OnPushSuccess(string endpoint, string pushInstance, int priorFailures)
        {
            var destination = PrometheusUrlInterpreter.RedactForLog(endpoint);
            if (!_pushSucceededLogged)
            {
                _pushSucceededLogged = true;
                PrometheusExporterLogMessages.PushSucceeded(_logger, destination, JobName, pushInstance);
            }
            else if (priorFailures > 0)
            {
                PrometheusExporterLogMessages.PushRecovered(_logger, destination);
            }
        }

        private void OnPushFailure(Exception ex)
        {
            _metrics.RecordPrometheusPushFailure();
            _metrics.SetPrometheusExporterUp(false);
            var now = _time.GetTimestamp();
            var failures = Interlocked.Increment(ref _consecutivePushFailures);
            var last = Interlocked.Read(ref _lastPushFailureLogTimestamp);
            if (failures == 1
                || last == 0
                || _time.GetElapsedTime(last) >= PushFailureLogInterval)
            {
                Interlocked.Exchange(ref _lastPushFailureLogTimestamp, now);
                PrometheusExporterLogMessages.PushFailed(
                    _logger,
                    PrometheusUrlInterpreter.RedactForLog(ActiveEndpoint),
                    ex.GetType().Name);
            }
        }

        /// <summary>
        /// Builds the Pushgateway PUT/POST/DELETE target used by prometheus-net MetricPusher-compatible endpoints.
        /// </summary>
        internal static string BuildPushUrl(string endpoint, string job, string instance)
        {
            var trimmed = endpoint.TrimEnd('/');
            return $"{trimmed}/job/{Uri.EscapeDataString(job)}/instance/{Uri.EscapeDataString(instance)}";
        }

        /// <summary>
        /// Samples process memory/CPU/thread-pool, segment backlog, active RAM buffer, RWCache retention,
        /// migration, volume health, capacity, and index size outside the TAKETHIS and ARTICLE hot paths.
        /// </summary>
        /// <remarks>
        /// Migration active/in-flight gauges are set from absolute <see cref="HotSegmentMigrationMetrics"/>
        /// snapshots (not event-site Adjust). Volume I/O rejections are cumulative and applied as a delta.
        /// Capacity gauges are skipped until the capacity monitor has published a first measurement.
        /// <c>storage_process_cpu_ratio</c> is process CPU-time delta / wall time (1.0 = one full core), not a
        /// percentage and not normalised by Environment.ProcessorCount.
        /// </remarks>
        internal void SampleLocalState()
        {
            if (!_startTimePublished)
            {
                _metrics.SetStartTimeSeconds(_startedAtUtc.ToUnixTimeSeconds());
                _startTimePublished = true;
            }

            _metrics.SetUp(true);

            using (var process = Process.GetCurrentProcess())
            {
                process.Refresh();
                _metrics.SetProcessMemoryGauges(
                    process.WorkingSet64,
                    process.PrivateMemorySize64,
                    GC.GetTotalMemory(forceFullCollection: false),
                    GC.CollectionCount(0),
                    GC.CollectionCount(1),
                    GC.CollectionCount(2));

                var nowTs = _time.GetTimestamp();
                var cpu = process.TotalProcessorTime;
                var uptime = (_time.GetUtcNow() - _startedAtUtc).TotalSeconds;
                if (uptime < 0)
                {
                    uptime = 0;
                }

                double cpuRatio = 0;
                if (_lastCpuSampleTimestamp != 0)
                {
                    var wall = _time.GetElapsedTime(_lastCpuSampleTimestamp).TotalSeconds;
                    if (wall > 0)
                    {
                        cpuRatio = (cpu - _lastTotalProcessorTime).TotalSeconds / wall;
                        if (cpuRatio < 0)
                        {
                            cpuRatio = 0;
                        }
                    }
                }

                _lastCpuSampleTimestamp = nowTs;
                _lastTotalProcessorTime = cpu;

                ThreadPool.GetMaxThreads(out var maxWorkers, out var maxIocp);
                ThreadPool.GetAvailableThreads(out var availWorkers, out var availIocp);
                var busyWorkers = Math.Max(0, maxWorkers - availWorkers);
                var busyIocp = Math.Max(0, maxIocp - availIocp);
                long queueLength = 0;
                try
                {
                    queueLength = ThreadPool.PendingWorkItemCount;
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    // Some runtimes may not expose PendingWorkItemCount; leave at 0.
                    ExpectedException.Ignore(ex);
                }

                _metrics.SetProcessRuntimeGauges(
                    cpuRatio,
                    uptime,
                    busyWorkers,
                    availWorkers,
                    busyIocp,
                    queueLength);
            }

            if (_store is { } store)
            {
                var dump = store.Metrics;
                _metrics.SetSealedAwaitingDump(dump.SealedAwaitingDumpCount, dump.SealedAwaitingDumpBytes);
                _metrics.SetDumpInProgress(dump.DumpInProgressCount, dump.DumpInProgressBytes);
                _metrics.SetDumpQueueDepth(dump.SealedAwaitingDumpCount > 0);
                _metrics.SetRwCacheGauges(store.RetainedBytes, store.RetentionMaxBytes, store.RetainedSegmentCount);
                _metrics.SetRetentionState(pendingDelete: 0, store.IsRetentionOverTarget);
                _metrics.SetIndexedArticles(store.GetCapacitySnapshot().IndexedArticleCount, estimatedArticles: null);

                var active = store.GetActiveBufferSnapshot();
                _metrics.SetActiveBuffer(active.Bytes, active.CapacityBytes, active.Articles, active.ActiveSegments);
                _metrics.SetRamNotSqliteCommitted(
                    active.Articles + dump.SealedUndumpedArticles,
                    active.Bytes + dump.SealedUndumpedBytes);

                var oldest = store.GetDurabilityExposure().OldestSealedUndumpedUtc;
                if (oldest is { } oldestUtc)
                {
                    var age = (_time.GetUtcNow() - oldestUtc).TotalSeconds;
                    _metrics.SetOldestSealedAwaitingDumpAgeSeconds(age < 0 ? 0 : age);
                }
                else
                {
                    _metrics.SetOldestSealedAwaitingDumpAgeSeconds(0);
                }

                // Dump fault is fail-closed until process restart; surface as worker not running when latched.
                _metrics.SetWorkerRunning(StoragePrometheusWorkers.SegmentDump, running: !store.HasDumpFault);
            }

            _metrics.SetMigrationGauges(_migration.ActiveMigrations, _migration.BytesInFlight);

            var volumes = _volumes.GetMetrics();
            var unavailable = volumes.Missing + volumes.Failed + volumes.Recovering;
            _metrics.SetVolumeStates(
                volumes.Configured,
                volumes.Healthy,
                volumes.Degraded,
                unavailable);
            if (_lastHealthyVolumes >= 0 && volumes.Healthy > _lastHealthyVolumes)
            {
                _metrics.RecordWorkerRecovery(StoragePrometheusWorkers.VolumeHealthMonitor);
            }

            _lastHealthyVolumes = volumes.Healthy;
            _metrics.SetVolumeIoOutstanding(volumes.OutstandingIo);
            var rejected = (long)volumes.RejectedIo;
            if (rejected > _lastVolumeIoRejected)
            {
                _metrics.RecordVolumeIoRejected(rejected - _lastVolumeIoRejected);
            }

            // A lower value means the gates were rebuilt; re-baseline instead of emitting a negative delta.
            _lastVolumeIoRejected = rejected;

            var snapshot = _capacity.Current;
            if (snapshot.MeasuredAtUtc != DateTimeOffset.MinValue)
            {
                var advertised = snapshot.Advertised;
                _metrics.SetRoCacheCapacity(advertised.AvailableBytes, advertised.UsedBytes, advertised.TotalBytes);
            }
        }

        /// <summary>
        /// Best-effort DELETE of this process's Pushgateway grouping key. Never throws into shutdown.
        /// </summary>
        private async Task TryDeleteGroupingKeyAsync(TimeSpan budget)
        {
            string endpoint;
            HttpClient http;
            lock (_gate)
            {
                if (_activeEndpoint is null || _http is null)
                {
                    return;
                }

                endpoint = _activeEndpoint;
                http = _http;
            }

            var destination = PrometheusUrlInterpreter.RedactForLog(endpoint);
            var pushInstance = ResolvePushInstance();
            try
            {
                using var cts = new CancellationTokenSource(budget);
                var url = BuildPushUrl(endpoint, JobName, pushInstance);
                using var request = new HttpRequestMessage(HttpMethod.Delete, url);
                using var response = await http.SendAsync(request, cts.Token).ConfigureAwait(false);
                if (response.IsSuccessStatusCode)
                {
                    PrometheusExporterLogMessages.GroupingDeleted(_logger, destination, JobName, pushInstance);
                }
                else
                {
                    PrometheusExporterLogMessages.GroupingDeleteFailed(
                        _logger,
                        destination,
                        JobName,
                        pushInstance,
                        $"HTTP{(int)response.StatusCode}");
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                PrometheusExporterLogMessages.GroupingDeleteFailed(
                    _logger,
                    destination,
                    JobName,
                    pushInstance,
                    ex.GetType().Name);
            }
        }
    }
}
