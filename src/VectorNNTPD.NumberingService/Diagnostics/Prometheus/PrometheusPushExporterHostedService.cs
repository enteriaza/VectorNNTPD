using System.Net.Http.Headers;
using System.Text;
using VectorNNTPD.Common.Core;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Hosting;
using VectorNNTPD.NumberingService.NntpDb;

namespace VectorNNTPD.NumberingService.Diagnostics.Prometheus
{
    /// <summary>
    /// Pushes NumberingService metrics when MySQL <c>prometheusurl</c> is a valid absolute HTTP(S) URI.
    /// </summary>
    /// <remarks>
    /// Export failure never stops allocation. Gauges are sampled from in-process state so a failed
    /// Bloom rebuild or unhealthy membership store remains visible. The push loop owns an independent
    /// cancellation source cancelled only from <see cref="StopAsync"/>. The Pushgateway path matches
    /// the BackFiller and Storage <c>job/instance</c> convention.
    /// </remarks>
    internal sealed class PrometheusPushExporterHostedService : IHostedService, IAsyncDisposable
    {
        /// <summary>Pushgateway job name distinguishing NumberingService from other pushers.</summary>
        internal const string JobName = "vectornntpd_numbering";

        /// <summary>Default push interval.</summary>
        internal static readonly TimeSpan DefaultPushInterval = TimeSpan.FromSeconds(5);

        private readonly NumberingSharedConfigurationService _shared;
        private readonly NumberingPrometheusMetrics _metrics;
        private readonly NumberingMetrics _counters;
        private readonly NumberingRuntime? _runtime;
        private readonly MembershipIndex? _identities;
        private readonly ILogger<PrometheusPushExporterHostedService> _logger;
        private readonly TimeProvider _time;
        private readonly TimeSpan _pushInterval;
        private readonly string _instance;
        private readonly object _gate = new();
        private HttpClient? _http;
        private string? _activeEndpoint;
        private CancellationTokenSource? _loopCts;
        private Task? _loop;
        private int _disposed;
        private bool _disabledLogged;

        /// <summary>Creates the exporter over shared configuration and in-process numbering state.</summary>
        internal PrometheusPushExporterHostedService(
            NumberingSharedConfigurationService shared,
            NumberingPrometheusMetrics metrics,
            NumberingMetrics counters,
            ILogger<PrometheusPushExporterHostedService> logger,
            NumberingRuntime? runtime = null,
            MembershipIndex? identities = null,
            TimeProvider? time = null,
            TimeSpan? pushInterval = null)
        {
            _shared = shared ?? throw new ArgumentNullException(nameof(shared));
            _metrics = metrics ?? throw new ArgumentNullException(nameof(metrics));
            _counters = counters ?? throw new ArgumentNullException(nameof(counters));
            _runtime = runtime;
            _identities = identities;
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _time = time ?? TimeProvider.System;
            _pushInterval = pushInterval is { } interval && interval > TimeSpan.Zero
                ? interval
                : DefaultPushInterval;
            _instance = Environment.MachineName;
        }

        /// <summary>Builds the Pushgateway POST target used by the other VectorNNTPD exporters.</summary>
        internal static string BuildPushUrl(string endpoint, string job, string instance)
        {
            var trimmed = endpoint.TrimEnd('/');
            return $"{trimmed}/job/{Uri.EscapeDataString(job)}/instance/{Uri.EscapeDataString(instance)}";
        }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            _ = cancellationToken;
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
                catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
                {
                }
            }

            _metrics.SetProcessAlive(false);
            StopExport();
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
            }
        }

        private async Task SampleAndPushCycleAsync(CancellationToken cancellationToken)
        {
            try
            {
                ReconcileExporter();
                _metrics.Sample(_counters, _runtime, _identities);
                await TryPushAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex) && ex is not OperationCanceledException)
            {
                PrometheusExporterLogMessages.PushFailed(_logger, PrometheusUrlInterpreter.RedactForLog(_activeEndpoint), ex.GetType().Name);
            }
        }

        private void ReconcileExporter()
        {
            var raw = _shared.PrometheusUrl;
            if (!PrometheusUrlInterpreter.TryResolvePushEndpoint(raw, out var endpoint, out var reason))
            {
                EnsureDisabled(reason ?? "prometheusurl is absent or empty");
                return;
            }

            lock (_gate)
            {
                if (string.Equals(_activeEndpoint, endpoint, StringComparison.Ordinal) && _http is not null)
                {
                    return;
                }

                StopExportLocked();
                _http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false }, disposeHandler: true)
                {
                    Timeout = TimeSpan.FromSeconds(10),
                };
                _activeEndpoint = endpoint;
                _disabledLogged = false;
                PrometheusExporterLogMessages.ExportEnabled(
                    _logger,
                    PrometheusUrlInterpreter.RedactForLog(endpoint),
                    JobName,
                    _instance,
                    (int)_pushInterval.TotalMilliseconds);
            }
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
                using var content = new ByteArrayContent(stream.ToArray());
                content.Headers.ContentType = new MediaTypeHeaderValue("text/plain")
                {
                    CharSet = Encoding.UTF8.WebName,
                };
                var url = BuildPushUrl(endpoint, JobName, _instance);
                using var response = await http.PostAsync(url, content, cancellationToken).ConfigureAwait(false);
                if (!response.IsSuccessStatusCode)
                {
                    PrometheusExporterLogMessages.PushFailed(
                        _logger,
                        PrometheusUrlInterpreter.RedactForLog(endpoint),
                        ((int)response.StatusCode).ToString(System.Globalization.CultureInfo.InvariantCulture));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                PrometheusExporterLogMessages.PushFailed(
                    _logger,
                    PrometheusUrlInterpreter.RedactForLog(endpoint),
                    ex.GetType().Name);
            }
        }

        private void EnsureDisabled(string reason)
        {
            lock (_gate)
            {
                if (_http is not null)
                {
                    StopExportLocked();
                }

                if (!_disabledLogged)
                {
                    PrometheusExporterLogMessages.ExportDisabled(_logger, reason);
                    _disabledLogged = true;
                }
            }
        }

        private void StopExport()
        {
            lock (_gate)
            {
                StopExportLocked();
            }
        }

        private void StopExportLocked()
        {
            _http?.Dispose();
            _http = null;
            _activeEndpoint = null;
        }
    }
}
