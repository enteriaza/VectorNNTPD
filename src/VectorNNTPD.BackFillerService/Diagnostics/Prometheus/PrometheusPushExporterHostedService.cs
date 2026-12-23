using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// Starts and stops Prometheus Pushgateway export when MySQL <c>prometheusurl</c> is a valid absolute HTTP(S) URI.
    /// </summary>
    /// <remarks>
    /// Failures never stop Article Work. Configuration refresh is observed on the push interval.
    /// Push success/failure counters are updated from the actual HTTP result of each attempt.
    /// When exporting is disabled, only the lightweight ambient metrics install remains.
    /// The push loop owns an independent cancellation source cancelled only from
    /// <see cref="StopAsync"/>; it is not linked to the Generic Host startup token.
    /// The first sample and push run immediately after enablement, then every push interval.
    /// HTTPS uses standard .NET TLS validation against the operating system's trusted CA
    /// infrastructure (no application-managed PEM trust bundle). Auto-redirect is disabled so
    /// HTTPS never silently downgrades to HTTP.
    /// <c>backfiller_last_push_timestamp_seconds</c> is the authoritative application heartbeat;
    /// <c>backfiller_prometheus_exporter_up</c> is exporter health only and must not be treated as
    /// current liveness. Graceful stop DELETEs only this job/instance grouping; crashes rely on
    /// heartbeat staleness because DELETE cannot run.
    /// </remarks>
    internal sealed class PrometheusPushExporterHostedService : IHostedService, IAsyncDisposable
    {
        /// <summary>Pushgateway job name distinguishing BackFiller from other pushers.</summary>
        internal const string JobName = "vectornntpd_backfiller";

        /// <summary>Default push interval.</summary>
        internal static readonly TimeSpan DefaultPushInterval = TimeSpan.FromSeconds(5);

        /// <summary>
        /// Idle lifetime of a pooled Pushgateway connection.
        /// Shorter than the Apache frontend <c>KeepAliveTimeout</c> of 30 seconds so the client
        /// retires an idle socket before the reverse proxy closes it. Five-second pushes still reuse
        /// the connection because that gap is below this idle timeout.
        /// </summary>
        internal static readonly TimeSpan DefaultPooledConnectionIdleTimeout = TimeSpan.FromSeconds(10);

        /// <summary>Bounded budget for Pushgateway grouping DELETE during shutdown.</summary>
        internal static readonly TimeSpan ShutdownDeleteBudget = TimeSpan.FromSeconds(2);

        /// <summary>Minimum gap between repeated push-failure warnings.</summary>
        private static readonly TimeSpan PushFailureLogInterval = TimeSpan.FromSeconds(60);

        private readonly INntpSharedConfigurationCatalogue _shared;
        private readonly IBackFillerPrometheusMetrics _metrics;
        private readonly IArticleRetentionAuthority _retention;
        private readonly NntpProviderRegistry _providers;
        private readonly IBackFillerProviderCatalog _catalog;
        private readonly IBackboneUsableCapacityProvider _capacity;
        private readonly BackFillerRuntimeOptions? _runtime;
        private readonly ILogger<PrometheusPushExporterHostedService> _logger;
        private readonly TimeProvider _time;
        private readonly TimeSpan _pushInterval;
        private readonly HttpMessageHandler _httpHandler;
        private readonly bool _ownsHttpHandler;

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

        /// <summary>
        /// Creates the exporter hosted service.
        /// </summary>
        /// <param name="shared">Published <c>nntpsharedconfig</c> catalogue supplying <c>prometheusurl</c>.</param>
        /// <param name="metrics">Metrics registry and recorder.</param>
        /// <param name="retention">Retention authority sampled for gauges.</param>
        /// <param name="providers">Provider session registry sampled for capacity gauges.</param>
        /// <param name="catalog">Provider catalog sampled for backbone labels.</param>
        /// <param name="capacity">Usable session capacity provider.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="time">Clock and timer source; defaults to <see cref="TimeProvider.System"/>.</param>
        /// <param name="pushInterval">Push interval; non-positive or null selects <see cref="DefaultPushInterval"/>.</param>
        /// <param name="httpHandler">Optional handler (tests). When supplied, it is not disposed by this service.</param>
        /// <param name="runtime">
        /// Optional runtime snapshot whose live FQDN is preferred for the Pushgateway
        /// <c>instance</c> path when non-empty; otherwise <see cref="IBackFillerPrometheusMetrics.Instance"/>.
        /// </param>
        internal PrometheusPushExporterHostedService(
            INntpSharedConfigurationCatalogue shared,
            IBackFillerPrometheusMetrics metrics,
            IArticleRetentionAuthority retention,
            NntpProviderRegistry providers,
            IBackFillerProviderCatalog catalog,
            IBackboneUsableCapacityProvider capacity,
            ILogger<PrometheusPushExporterHostedService> logger,
            TimeProvider? time = null,
            TimeSpan? pushInterval = null,
            HttpMessageHandler? httpHandler = null,
            BackFillerRuntimeOptions? runtime = null)
        {
            _shared = shared ?? throw new ArgumentNullException(nameof(shared));
            _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
            _retention = retention ?? throw new ArgumentNullException(nameof(retention));
            _providers = providers ?? throw new ArgumentNullException(nameof(providers));
            _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
            _capacity = capacity ?? throw new ArgumentNullException(nameof(capacity));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _runtime = runtime;
            _time = time ?? TimeProvider.System;
            _pushInterval = pushInterval is { } interval && interval > TimeSpan.Zero
                ? interval
                : DefaultPushInterval;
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
        /// (blocks HTTPS→HTTP downgrade). Idle pooled connections are retired after
        /// <see cref="DefaultPooledConnectionIdleTimeout"/> so they are not reused after the
        /// reverse proxy has closed them.
        /// </summary>
        /// <returns>Caller-owned <see cref="SocketsHttpHandler"/>.</returns>
        /// <remarks>
        /// <see cref="System.Net.Security.SslClientAuthenticationOptions.RemoteCertificateValidationCallback"/>
        /// is left unset so .NET validates the chain, expiry, EKU, and hostname against the
        /// operating system's normal trust infrastructure. <see cref="SocketsHttpHandler.PooledConnectionLifetime"/>,
        /// <see cref="SocketsHttpHandler.ConnectTimeout"/>, and HTTP version policy remain BCL defaults.
        /// </remarks>
        internal static SocketsHttpHandler CreateDefaultPushHttpHandler() =>
            new()
            {
                AllowAutoRedirect = false,
                PooledConnectionIdleTimeout = DefaultPooledConnectionIdleTimeout,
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
            BackFillerPrometheusMetrics.Install(_metrics);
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

            _metrics.SetPrometheusExporterUp(false);
            StopExport();
            BackFillerPrometheusMetrics.Install(null);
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
            var started = Stopwatch.GetTimestamp();
            try
            {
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
                OnPushFailure(
                    new HttpRequestException(
                        $"Pushgateway returned {(int)response.StatusCode} {response.ReasonPhrase}.",
                        inner: null,
                        statusCode: response.StatusCode),
                    Stopwatch.GetElapsedTime(started).TotalMilliseconds,
                    cancellationToken.IsCancellationRequested,
                    responseReceived: true,
                    failureKind: "http_status");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _metrics.SetLastPushTimestampSeconds(previousTimestamp);
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _metrics.SetLastPushTimestampSeconds(previousTimestamp);
                OnPushFailure(
                    ex,
                    Stopwatch.GetElapsedTime(started).TotalMilliseconds,
                    cancellationToken.IsCancellationRequested,
                    responseReceived: false,
                    failureKind: null);
            }
        }

        /// <summary>
        /// Prefers the live runtime FQDN (updated when <c>nntpsharedconfig</c> publishes) over the
        /// metrics instance captured at DI construction.
        /// </summary>
        private string ResolvePushInstance()
        {
            if (_runtime is not null && !string.IsNullOrWhiteSpace(_runtime.Fqdn))
            {
                return _runtime.Fqdn;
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

        /// <summary>
        /// Records a push failure counter and, subject to the one-per-minute warning budget, logs diagnostics.
        /// </summary>
        /// <param name="ex">Failure thrown by HTTP or constructed from a non-success status.</param>
        /// <param name="elapsedMs">Wall-clock duration of this push attempt.</param>
        /// <param name="cancellationRequested">Whether the exporter loop token was cancelled.</param>
        /// <param name="responseReceived">True when an HTTP status was received before classifying failure.</param>
        /// <param name="failureKind">Override for HTTP-status failures; otherwise derived from <paramref name="ex"/>.</param>
        private void OnPushFailure(
            Exception ex,
            double elapsedMs,
            bool cancellationRequested,
            bool responseReceived,
            string? failureKind)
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
                var http = ex as HttpRequestException;
                PrometheusExporterLogMessages.PushFailed(
                    _logger,
                    ex,
                    PrometheusUrlInterpreter.RedactForLog(ActiveEndpoint),
                    ex.GetType().Name,
                    http is null ? "-" : http.HttpRequestError.ToString(),
                    http?.StatusCode is { } status
                        ? ((int)status).ToString(CultureInfo.InvariantCulture)
                        : "-",
                    ex.InnerException?.GetType().Name ?? "-",
                    BoundLogText(ex.InnerException?.Message),
                    failureKind ?? ClassifyPushFailure(ex),
                    elapsedMs,
                    cancellationRequested,
                    responseReceived);
            }
        }

        /// <summary>
        /// Classifies a thrown push failure that did not produce an HTTP status response.
        /// </summary>
        /// <param name="ex">Exception from <c>HttpClient</c> or collect.</param>
        /// <returns>
        /// <c>timeout</c> when the inner exception is <see cref="TimeoutException"/>;
        /// <c>canceled</c> for other <see cref="OperationCanceledException"/>;
        /// <c>transport</c> for <see cref="HttpRequestException"/>; otherwise <c>other</c>.
        /// </returns>
        internal static string ClassifyPushFailure(Exception ex)
        {
            if (ex is OperationCanceledException)
            {
                if (ex.InnerException is TimeoutException)
                {
                    return "timeout";
                }

                return "canceled";
            }

            if (ex is HttpRequestException)
            {
                return "transport";
            }

            return "other";
        }

        /// <summary>Bounds exception text for structured logs; never used for payloads or headers.</summary>
        private static string BoundLogText(string? value)
        {
            if (string.IsNullOrWhiteSpace(value))
            {
                return "-";
            }

            var trimmed = value.Trim();
            var newline = trimmed.IndexOfAny(['\r', '\n']);
            if (newline >= 0)
            {
                trimmed = trimmed[..newline];
            }

            const int maxLength = 256;
            return trimmed.Length <= maxLength ? trimmed : trimmed[..maxLength];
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

        /// <summary>
        /// Builds the Pushgateway PUT/POST/DELETE target used by prometheus-net MetricPusher-compatible endpoints.
        /// </summary>
        internal static string BuildPushUrl(string endpoint, string job, string instance)
        {
            var trimmed = endpoint.TrimEnd('/');
            return $"{trimmed}/job/{Uri.EscapeDataString(job)}/instance/{Uri.EscapeDataString(instance)}";
        }

        /// <summary>
        /// Samples process retention, memory, and per-backbone session capacity outside the ARTICLE hot path.
        /// </summary>
        /// <remarks>
        /// Internal for tests that assert zero series for canonical backbones absent from the catalog.
        /// </remarks>
        internal void SampleLocalState()
        {
            _metrics.SetRetentionGauges(
                _retention.RetainedCount,
                _retention.RetainedPayloadBytes,
                _retention.ClaimHeldPayloadBytes);

            using var process = Process.GetCurrentProcess();
            process.Refresh();
            _metrics.SetProcessMemoryGauges(
                process.WorkingSet64,
                process.PrivateMemorySize64,
                GC.GetTotalMemory(forceFullCollection: false),
                GC.CollectionCount(0),
                GC.CollectionCount(1),
                GC.CollectionCount(2));

            // Reset all canonical backbones to zero, then overlay catalog providers so absent
            // backbones still export established/idle/busy = 0.
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                _metrics.SetSessionCapacity(
                    backbone,
                    maxSessions: 0,
                    established: 0,
                    usable: 0,
                    busy: 0,
                    idle: 0);
                _metrics.SetSessionAccounting(backbone, connectingSessions: 0, failedSessions: 0);
            }

            foreach (var provider in _catalog.Providers)
            {
                var backbone = provider.Backbone;
                var established = 0;
                var busy = 0;
                var idle = 0;
                var connecting = 0;
                var failed = 0;
                var usable = _capacity.GetUsableCapacityForBackbone(backbone);
                if (_providers.TryGetPool(backbone, out var pool))
                {
                    var accounting = pool.CaptureAccounting();
                    established = accounting.Ready;
                    busy = accounting.Busy;
                    idle = accounting.Idle;
                    connecting = accounting.Connecting;
                    failed = accounting.Failed;
                }

                _metrics.SetSessionCapacity(
                    backbone,
                    provider.MaxSessions,
                    established,
                    usable,
                    busy,
                    idle);
                _metrics.SetSessionAccounting(backbone, connecting, failed);
            }
        }
    }
}
