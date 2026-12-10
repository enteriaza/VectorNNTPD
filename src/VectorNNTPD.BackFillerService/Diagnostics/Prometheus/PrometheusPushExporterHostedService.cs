using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Nntp;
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
    /// </remarks>
    internal sealed class PrometheusPushExporterHostedService : IHostedService, IAsyncDisposable
    {
        /// <summary>Pushgateway job name distinguishing BackFiller from other pushers.</summary>
        internal const string JobName = "vectornntpd_backfiller";

        /// <summary>Default push interval.</summary>
        internal static readonly TimeSpan DefaultPushInterval = TimeSpan.FromSeconds(15);

        /// <summary>Minimum gap between repeated push-failure warnings.</summary>
        private static readonly TimeSpan PushFailureLogInterval = TimeSpan.FromSeconds(60);

        private readonly INntpSharedConfigurationCatalogue _shared;
        private readonly IBackFillerPrometheusMetrics _metrics;
        private readonly IArticleRetentionAuthority _retention;
        private readonly NntpProviderRegistry _providers;
        private readonly IBackFillerProviderCatalog _catalog;
        private readonly IBackboneUsableCapacityProvider _capacity;
        private readonly ILogger<PrometheusPushExporterHostedService> _logger;
        private readonly TimeProvider _time;
        private readonly TimeSpan _pushInterval;
        private readonly HttpMessageHandler? _httpHandler;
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

        /// <summary>
        /// Creates the exporter hosted service.
        /// </summary>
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
            HttpMessageHandler? httpHandler = null)
        {
            _shared = shared ?? throw new ArgumentNullException(nameof(shared));
            _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
            _retention = retention ?? throw new ArgumentNullException(nameof(retention));
            _providers = providers ?? throw new ArgumentNullException(nameof(providers));
            _catalog = catalog ?? throw new ArgumentNullException(nameof(catalog));
            _capacity = capacity ?? throw new ArgumentNullException(nameof(capacity));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _time = time ?? TimeProvider.System;
            _pushInterval = pushInterval is { } interval && interval > TimeSpan.Zero
                ? interval
                : DefaultPushInterval;
            if (httpHandler is null)
            {
                _httpHandler = new HttpClientHandler();
                _ownsHttpHandler = true;
            }
            else
            {
                _httpHandler = httpHandler;
                _ownsHttpHandler = false;
            }
        }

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
            BackFillerPrometheusMetrics.Install(_metrics);
            _loopCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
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
                }
            }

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
                _httpHandler?.Dispose();
            }
        }

        private async Task RunAsync(CancellationToken cancellationToken)
        {
            try
            {
                ReconcileExporter();
                using var timer = new PeriodicTimer(_pushInterval, _time);
                while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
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
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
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
                    _http = new HttpClient(_httpHandler!, disposeHandler: false)
                    {
                        Timeout = TimeSpan.FromSeconds(10),
                    };
                    _activeEndpoint = endpoint;
                    _consecutivePushFailures = 0;
                    if (previous is null)
                    {
                        PrometheusExporterLogMessages.ExportEnabled(
                            _logger,
                            PrometheusUrlInterpreter.RedactForLog(endpoint),
                            JobName,
                            _metrics.Instance,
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

            try
            {
                await using var stream = new MemoryStream();
                await _metrics.Registry.CollectAndExportAsTextAsync(stream, cancellationToken).ConfigureAwait(false);
                var payload = stream.ToArray();
                using var content = new ByteArrayContent(payload);
                content.Headers.ContentType = new MediaTypeHeaderValue("text/plain")
                {
                    CharSet = Encoding.UTF8.WebName,
                };

                var url = BuildPushUrl(endpoint, JobName, _metrics.Instance);
                using var response = await http
                    .PostAsync(url, content, cancellationToken)
                    .ConfigureAwait(false);
                if (response.IsSuccessStatusCode)
                {
                    _consecutivePushFailures = 0;
                    _metrics.RecordPrometheusPushSuccess();
                    _metrics.SetPrometheusLastSuccessTimestampSeconds(_time.GetUtcNow().ToUnixTimeSeconds());
                    return;
                }

                OnPushFailure(new HttpRequestException(
                    $"Pushgateway returned {(int)response.StatusCode} {response.ReasonPhrase}."));
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                OnPushFailure(ex);
            }
        }

        private void OnPushFailure(Exception ex)
        {
            _metrics.RecordPrometheusPushFailure();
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
        /// Builds the Pushgateway PUT/POST target used by prometheus-net MetricPusher-compatible endpoints.
        /// </summary>
        internal static string BuildPushUrl(string endpoint, string job, string instance)
        {
            var trimmed = endpoint.TrimEnd('/');
            return $"{trimmed}/job/{Uri.EscapeDataString(job)}/instance/{Uri.EscapeDataString(instance)}";
        }

        /// <summary>
        /// Samples process retention, memory, and per-backbone session capacity outside the ARTICLE hot path.
        /// </summary>
        private void SampleLocalState()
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

            foreach (var provider in _catalog.Providers)
            {
                var backbone = provider.Backbone;
                var established = 0;
                var busy = 0;
                var idle = 0;
                var usable = _capacity.GetUsableCapacityForBackbone(backbone);
                if (_providers.TryGetPool(backbone, out var pool))
                {
                    established = pool.ActiveSessionCount;
                    busy = pool.ActiveLeaseCount;
                    idle = Math.Max(0, established - busy);
                }

                _metrics.SetSessionCapacity(
                    backbone,
                    provider.MaxSessions,
                    established,
                    usable,
                    busy,
                    idle);
            }
        }
    }
}
