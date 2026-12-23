using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>Filesystem layout a reconciliation worker enumerates.</summary>
    internal enum StorageReconciliationLayout : byte
    {
        /// <summary>Cold JBOD shards (<c>{jbod}/{00..ff}/seg-*.hsg</c>).</summary>
        ColdJbod = 0,

        /// <summary>Hot pool root (<c>{hot}/seg-*.hsg</c>).</summary>
        HotPool = 1,
    }

    /// <summary>
    /// One independent read-only discrepancy-detection worker for a single volume root.
    /// </summary>
    /// <remarks>
    /// Compares the authoritative SQLite index to physical <c>.hsg</c> files. Never imports,
    /// repairs, or deletes. Progress checkpoints use a sidecar store, not the article index.
    /// Hot-pool and cold/JBOD workers share the same detect-only contract.
    /// </remarks>
    internal sealed class StorageReconciliationWorker
    {
        /// <summary>Logical volume id.</summary>
        private readonly string _volumeId;

        /// <summary>Durable key for progress checkpoints.</summary>
        private readonly string _durableKey;

        /// <summary>Absolute volume root path (hot root or JBOD root).</summary>
        private readonly string _volumeRoot;

        /// <summary>Hot vs cold enumeration layout.</summary>
        private readonly StorageReconciliationLayout _layout;

        /// <summary>Reconciliation options (pacing, backoff).</summary>
        private readonly StorageReconciliationOptions _options;

        /// <summary>Authoritative SQLite index (read-only usage).</summary>
        private readonly IStorageSqliteIndex _index;

        /// <summary>Sidecar progress store.</summary>
        private readonly StorageReconciliationProgressStore _progress;

        /// <summary>Structured logger.</summary>
        private readonly ILogger _logger;

        /// <summary>Worker cancellation token.</summary>
        private readonly CancellationToken _token;

        /// <summary>Optional test hooks.</summary>
        private readonly StorageReconciliationWorkerHooks? _hooks;

        /// <summary>Live mutable snapshot for metrics.</summary>
        private readonly StorageReconciliationWorkerSnapshot _snapshot = new();

        /// <summary>Background loop task.</summary>
        private Task? _task;

        /// <summary>Creates a worker for one volume root.</summary>
        /// <param name="volumeId">Logical volume id.</param>
        /// <param name="durableKey">Durable progress key.</param>
        /// <param name="volumeRoot">Volume root path.</param>
        /// <param name="options">Reconciliation options.</param>
        /// <param name="index">Authoritative SQLite index.</param>
        /// <param name="progress">Sidecar progress store.</param>
        /// <param name="logger">Structured logger.</param>
        /// <param name="token">Cancellation token.</param>
        /// <param name="hooks">Optional test hooks.</param>
        /// <param name="layout">Hot pool or cold JBOD enumeration.</param>
        public StorageReconciliationWorker(
            string volumeId,
            string durableKey,
            string volumeRoot,
            StorageReconciliationOptions options,
            IStorageSqliteIndex index,
            StorageReconciliationProgressStore progress,
            ILogger logger,
            CancellationToken token,
            StorageReconciliationWorkerHooks? hooks = null,
            StorageReconciliationLayout layout = StorageReconciliationLayout.ColdJbod)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(durableKey);
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeRoot);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(index);
            ArgumentNullException.ThrowIfNull(progress);
            ArgumentNullException.ThrowIfNull(logger);
            _volumeId = volumeId;
            _durableKey = durableKey;
            _volumeRoot = Path.GetFullPath(volumeRoot.Trim());
            _layout = layout;
            _options = options;
            _index = index;
            _progress = progress;
            _logger = logger;
            _token = token;
            _hooks = hooks;
            _snapshot.VolumeId = volumeId;
            _snapshot.DurableVolumeKey = durableKey;
            _snapshot.JbodPath = _volumeRoot;
            _snapshot.State = StorageReconciliationWorkerState.NotStarted;
        }

        /// <summary>Live snapshot for metrics (mutable; readers should copy fields).</summary>
        /// <value>Shared snapshot instance updated by the worker loop.</value>
        public StorageReconciliationWorkerSnapshot Snapshot => _snapshot;

        /// <summary>Optional test hooks (null in production).</summary>
        /// <value>Hooks instance, or <see langword="null"/>.</value>
        public StorageReconciliationWorkerHooks? Hooks => _hooks;

        /// <summary>Starts the background loop.</summary>
        public void Start()
        {
            _task = Task.Run(RunAsync, CancellationToken.None);
        }

        /// <summary>Awaits worker completion (after cancellation).</summary>
        /// <value>Background task, or a completed task when not started.</value>
        public Task Completion => _task ?? Task.CompletedTask;

        /// <summary>Outer loop: runs generations until cancelled; contains faults.</summary>
        private async Task RunAsync()
        {
            using var throttle = new StorageReconciliationThrottle(_options);
            throttle.EnterBackgroundPriority();
            StorageReconciliationLogMessages.WorkerStarted(_logger, _volumeId, _durableKey, _volumeRoot);

            while (!_token.IsCancellationRequested)
            {
                try
                {
                    await RunOnePassAsync(throttle).ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Worker faults must not terminate StorageService.
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _snapshot.State = StorageReconciliationWorkerState.Failed;
                    _snapshot.LastError = ex.GetType().Name + ": " + ex.Message;
                    _snapshot.RetryCount++;
                    StorageReconciliationLogMessages.WorkerFaultContained(
                        _logger,
                        ex,
                        _volumeId,
                        ex.GetType().Name);
                    TryPersistProgress();
                    try
                    {
                        await Task.Delay(_options.UnavailableBackoff, _token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
                catch (OperationCanceledException) when (_token.IsCancellationRequested)
                {
                    break;
                }
            }

            _snapshot.State = StorageReconciliationWorkerState.Stopped;
            TryPersistProgress();
        }

        /// <summary>
        /// One scan generation: SQLite→filesystem then filesystem→SQLite with resume checkpointing.
        /// </summary>
        /// <param name="throttle">Per-worker pacing.</param>
        private async Task RunOnePassAsync(StorageReconciliationThrottle throttle)
        {
            var row = _progress.LoadOrCreate(_durableKey, _volumeId);
            ApplyRowToSnapshot(row);
            BeginGenerationDiscrepancyCountersIfNeeded(row);
            _snapshot.State = StorageReconciliationWorkerState.Running;
            _snapshot.FullTraversalCompleted = false;
            TryPersistProgress();

            if (!Directory.Exists(_volumeRoot))
            {
                await PauseUnavailableAsync("directory-missing").ConfigureAwait(false);
                return;
            }

            // Pass 1: SQLite Published rows → filesystem existence (read-only).
            StorageReconciliationComparer.CompareIndexedSegments(
                _index,
                _volumeId,
                _durableKey,
                _volumeRoot,
                volumeReadable: true,
                _snapshot,
                OnDiscrepancy);

            // Pass 2: filesystem → SQLite compare with resume.
            // Snapshot the ordered listing once per generation. Files created after this snapshot
            // (whether sorting before or after the checkpoint) are discovered on a later generation.
            var checkpoint = _snapshot.LastCompletedRelativePath;
            var root = _volumeRoot;
            var files = EnumeratePublishedSegmentFiles(root)
                .OrderBy(p => Path.GetRelativePath(root, p).Replace('\\', '/'), StringComparer.OrdinalIgnoreCase)
                .ToArray();

            foreach (var path in files)
            {
                _token.ThrowIfCancellationRequested();
                var rel = Path.GetRelativePath(_volumeRoot, path).Replace('\\', '/');
                if (checkpoint is not null
                    && string.Compare(rel, checkpoint, StringComparison.OrdinalIgnoreCase) <= 0)
                {
                    continue;
                }

                _snapshot.CurrentPath = path;
                _snapshot.FilesDiscovered++;

                if (_hooks?.BeforeValidateAsync is not null)
                {
                    await _hooks.BeforeValidateAsync(path, _token).ConfigureAwait(false);
                }

                _hooks?.EnterValidation();
                try
                {
                    StorageReconciliationComparer.ComparePhysicalFile(
                        _index,
                        _volumeId,
                        _durableKey,
                        _volumeRoot,
                        path,
                        _snapshot,
                        OnDiscrepancy);
                }
                finally
                {
                    _hooks?.ExitValidation();
                }

                // Advance checkpoint after every attempted path so a vanished file cannot stall resume.
                // FullTraversalCompleted remains false until the entire listing is processed.
                _snapshot.LastCompletedRelativePath = rel;
                _snapshot.LastError = null;
                TryPersistProgress();

                if (_hooks?.AfterFileAttemptAsync is not null)
                {
                    await _hooks.AfterFileAttemptAsync(_snapshot, rel, _token).ConfigureAwait(false);
                }

                long bytes;
                try
                {
                    bytes = File.Exists(path) ? new FileInfo(path).Length : 0;
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    bytes = 0;
                }

                await throttle.PaceAsync(bytes, _token).ConfigureAwait(false);
            }

            // Generation complete (traversal finished; skipped/failed remain distinguishable).
            _snapshot.FullTraversalCompleted = true;
            _snapshot.LastFullTraversalUtc = DateTimeOffset.UtcNow;
            _snapshot.CurrentPath = null;
            StorageReconciliationLogMessages.FullTraversalCompleted(
                _logger,
                _volumeId,
                _snapshot.ScanGeneration);
            EmitSummary();
            TryPersistProgress();

            _snapshot.ScanGeneration++;
            _snapshot.LastCompletedRelativePath = null;
            _snapshot.FullTraversalCompleted = false;
            _snapshot.FilesDiscovered = 0;
            _snapshot.SegmentsValidated = 0;
            _snapshot.ArticlesExamined = 0;
            TryPersistProgress();

            // Brief idle before the next generation so continuous scanning does not peg SATA.
            await Task.Delay(_options.UnavailableBackoff, _token).ConfigureAwait(false);
        }

        /// <summary>Enumerates published finals for the configured layout.</summary>
        /// <param name="root">Volume root.</param>
        /// <returns>Absolute published <c>.hsg</c> paths.</returns>
        private IEnumerable<string> EnumeratePublishedSegmentFiles(string root) =>
            _layout == StorageReconciliationLayout.HotPool
                ? SegmentPathLayout.EnumerateHotSegmentFiles(root)
                : SegmentPathLayout.EnumerateColdSegmentFiles(root);

        /// <summary>
        /// Resets discrepancy tallies when starting a generation so aggregates reflect the latest pass.
        /// </summary>
        /// <param name="row">Loaded progress row.</param>
        private void BeginGenerationDiscrepancyCountersIfNeeded(
            StorageReconciliationProgressStore.ProgressRow row)
        {
            // Mid-generation resume keeps counters; a null checkpoint means a fresh generation.
            if (row.LastCompletedRelativePath is not null)
            {
                return;
            }

            _snapshot.MissingPhysicalSegments = 0;
            _snapshot.OrphanPhysicalSegments = 0;
            _snapshot.OrphanPhysicalBytes = 0;
            _snapshot.MissingSqliteArticles = 0;
            _snapshot.StaleSqliteArticles = 0;
            _snapshot.ArticleConflicts = 0;
            _snapshot.CorruptOrIncomplete = 0;
            _snapshot.SkippedLifecycle = 0;
            _snapshot.RecentDiscrepancies.Clear();
        }

        /// <summary>Pauses the worker when the volume path is unavailable.</summary>
        /// <param name="reason">Pause reason token.</param>
        private async Task PauseUnavailableAsync(string reason)
        {
            _snapshot.State = StorageReconciliationWorkerState.Paused;
            _snapshot.LastError = reason;
            StorageReconciliationLogMessages.WorkerPaused(_logger, _volumeId, reason);
            TryPersistProgress();
            await Task.Delay(_options.UnavailableBackoff, _token).ConfigureAwait(false);
        }

        /// <summary>Logs one discrepancy without mutating storage.</summary>
        /// <param name="discrepancy">Finding to log.</param>
        private void OnDiscrepancy(StorageReconciliationDiscrepancy discrepancy)
        {
            StorageReconciliationLogMessages.Discrepancy(
                _logger,
                discrepancy.Kind.ToString(),
                discrepancy.VolumeId,
                discrepancy.SegmentId?.ToString() ?? string.Empty,
                discrepancy.RelativePath ?? string.Empty,
                discrepancy.Detail);
        }

        /// <summary>Emits a structured end-of-generation summary.</summary>
        private void EmitSummary()
        {
            StorageReconciliationLogMessages.WorkerSummary(
                _logger,
                _volumeId,
                _snapshot.ScanGeneration,
                _snapshot.State.ToString(),
                _snapshot.FilesDiscovered,
                _snapshot.SegmentsValidated,
                _snapshot.OrphanPhysicalSegments,
                _snapshot.OrphanPhysicalBytes,
                _snapshot.MissingPhysicalSegments,
                _snapshot.CorruptOrIncomplete,
                _snapshot.SkippedLifecycle,
                _snapshot.MissingSqliteArticles,
                _snapshot.StaleSqliteArticles,
                _snapshot.ArticleConflicts,
                _snapshot.RetryCount,
                _snapshot.BytesRead,
                _snapshot.LastCompletedRelativePath ?? string.Empty,
                _snapshot.FullTraversalCompleted,
                _snapshot.LastFullTraversalUtc?.ToString("O") ?? string.Empty);
        }

        /// <summary>Persists progress; contained faults must not stop StorageService.</summary>
        private void TryPersistProgress()
        {
            try
            {
                _progress.Save(
                    new StorageReconciliationProgressStore.ProgressRow(
                        _durableKey,
                        _volumeId,
                        _snapshot.ScanGeneration,
                        _snapshot.LastCompletedRelativePath,
                        _snapshot.CurrentPath,
                        _snapshot.State.ToString(),
                        _snapshot.FilesDiscovered,
                        _snapshot.SegmentsValidated,
                        _snapshot.ArticlesExamined,
                        _snapshot.BytesRead,
                        _snapshot.MissingPhysicalSegments,
                        _snapshot.OrphanPhysicalSegments,
                        _snapshot.MissingSqliteArticles,
                        _snapshot.StaleSqliteArticles,
                        _snapshot.ArticleConflicts,
                        _snapshot.CorruptOrIncomplete,
                        _snapshot.SkippedLifecycle,
                        _snapshot.FullTraversalCompleted,
                        _snapshot.LastError,
                        DateTimeOffset.UtcNow));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Progress I/O must not take down StorageService; next successful save recovers.
                _snapshot.RetryCount++;
                _snapshot.LastError = "progress:" + ex.GetType().Name;
                StorageReconciliationLogMessages.WorkerFaultContained(
                    _logger,
                    ex,
                    _volumeId,
                    "progress-" + ex.GetType().Name);
            }
        }

        /// <summary>Applies a persisted progress row onto the live snapshot.</summary>
        /// <param name="row">Loaded or default progress row.</param>
        private void ApplyRowToSnapshot(StorageReconciliationProgressStore.ProgressRow row)
        {
            _snapshot.ScanGeneration = Math.Max(1, row.ScanGeneration);
            _snapshot.LastCompletedRelativePath = row.LastCompletedRelativePath;
            _snapshot.CurrentPath = row.CurrentPath;
            _snapshot.FilesDiscovered = row.FilesDiscovered;
            _snapshot.SegmentsValidated = row.SegmentsValidated;
            _snapshot.ArticlesExamined = row.ArticlesExamined;
            _snapshot.BytesRead = row.BytesRead;
            _snapshot.MissingPhysicalSegments = row.MissingPhysical;
            _snapshot.OrphanPhysicalSegments = row.OrphanPhysical;
            _snapshot.MissingSqliteArticles = row.MissingSqliteArticles;
            _snapshot.StaleSqliteArticles = row.StaleSqliteArticles;
            _snapshot.ArticleConflicts = row.ArticleConflicts;
            _snapshot.CorruptOrIncomplete = row.CorruptIncomplete;
            _snapshot.SkippedLifecycle = row.SkippedLifecycle;
            _snapshot.FullTraversalCompleted = row.FullTraversalCompleted;
            _snapshot.LastError = row.LastError;
        }
    }
}
