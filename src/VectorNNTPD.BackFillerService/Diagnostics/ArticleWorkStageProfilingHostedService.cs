using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Configuration;

namespace VectorNNTPD.BackFillerService.Diagnostics
{
    /// <summary>
    /// Installs the lab stage profiler when enabled and optionally exports JSON snapshots.
    /// </summary>
    internal sealed class ArticleWorkStageProfilingHostedService : IHostedService, IAsyncDisposable
    {
        private readonly LabStageProfilingOptions _options;
        private readonly ArticleWorkStageProfiler _profiler;
        private readonly ILogger<ArticleWorkStageProfilingHostedService> _logger;
        private CancellationTokenSource? _exportCts;
        private Task? _exportLoop;

        /// <summary>Creates the hosted service bound to validated options.</summary>
        public ArticleWorkStageProfilingHostedService(
            IOptions<LabStageProfilingOptions> options,
            ILogger<ArticleWorkStageProfilingHostedService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options.Value;
            _logger = logger;
            _profiler = new ArticleWorkStageProfiler(_options.Enabled);
        }

        /// <summary>The profiler instance owned by this hosted service.</summary>
        internal ArticleWorkStageProfiler Profiler => _profiler;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (!_options.Enabled)
            {
                ArticleWorkStageProfiler.Install(null);
                ArticleWorkStageProfilingLogMessages.ProfilingDisabled(_logger);
                return Task.CompletedTask;
            }

            ArticleWorkStageProfiler.Install(_profiler);
            ArticleWorkStageProfilingLogMessages.ProfilingEnabled(
                _logger,
                string.IsNullOrWhiteSpace(_options.ExportDirectory) ? "(none)" : _options.ExportDirectory,
                _options.ExportIntervalSeconds);

            if (!string.IsNullOrWhiteSpace(_options.ExportDirectory))
            {
                Directory.CreateDirectory(_options.ExportDirectory);
                _exportCts = new CancellationTokenSource();
                _exportLoop = ExportLoopAsync(_exportCts.Token);
            }

            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_exportCts is not null)
            {
                await _exportCts.CancelAsync().ConfigureAwait(false);
            }

            if (_exportLoop is not null)
            {
                try
                {
                    await _exportLoop.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    ArticleWorkStageProfilingLogMessages.ExportLoopWaitCancelledDuringStop(_logger);
                }
                catch (Exception ex) when (IsExportIoFailure(ex))
                {
                    ArticleWorkStageProfilingLogMessages.ExportLoopEndedWithIoError(_logger, ex);
                }
            }

            if (_options.Enabled && !string.IsNullOrWhiteSpace(_options.ExportDirectory))
            {
                try
                {
                    await WriteSnapshotAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex) when (IsExportIoFailure(ex))
                {
                    ArticleWorkStageProfilingLogMessages.FinalSnapshotWriteFailed(_logger, ex);
                }
            }

            ArticleWorkStageProfiler.Install(null);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (_exportCts is not null)
            {
                await _exportCts.CancelAsync().ConfigureAwait(false);
                _exportCts.Dispose();
            }

            ArticleWorkStageProfiler.Install(null);
        }

        private async Task ExportLoopAsync(CancellationToken cancellationToken)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(_options.ExportIntervalSeconds));
            try
            {
                while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
                {
                    await WriteSnapshotAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                ArticleWorkStageProfilingLogMessages.ExportLoopCancelled(_logger);
            }
        }

        private async Task WriteSnapshotAsync(CancellationToken cancellationToken)
        {
            var dir = _options.ExportDirectory!;
            var path = Path.Join(dir, "article-work-stage-profile.json");
            var json = _profiler.ToJson();
            await File.WriteAllTextAsync(path, json, cancellationToken).ConfigureAwait(false);

            // Append a one-second-friendly concurrency series for Phase 14 active-ARTICLE measurement.
            var seriesPath = Path.Join(dir, "stage-concurrency-series.csv");
            if (!File.Exists(seriesPath))
            {
                await File.WriteAllTextAsync(
                        seriesPath,
                        "utc,pipeline_active,pipeline_peak,active_articles,peak_active_articles,completed,failed\n",
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            var snap = _profiler.CaptureSnapshot();
            var line =
                $"{snap.CapturedUtc:o},{snap.Active},{snap.PeakActive},{snap.ActiveArticles},{snap.PeakActiveArticles},{snap.Completed},{snap.Failed}\n";
            await File.AppendAllTextAsync(seriesPath, line, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// True for expected snapshot export I/O failures. Programming errors and unexpected faults are not matched.
        /// <see cref="DirectoryNotFoundException"/> / <see cref="PathTooLongException"/> are covered by <see cref="IOException"/>.
        /// </summary>
        private static bool IsExportIoFailure(Exception ex) =>
            ex is IOException
                or UnauthorizedAccessException
                or System.Security.SecurityException;
    }
}
