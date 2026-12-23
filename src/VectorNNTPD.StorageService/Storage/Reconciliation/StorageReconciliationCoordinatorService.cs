using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>
    /// Starts one read-only discrepancy-detection worker for the hot pool and each configured JBOD
    /// after the hot datastore is ready.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Does not block NNTP listener startup beyond spawning workers. Worker faults are contained and
    /// retried; <see cref="Execution"/> completes only on stop, so a corrupt segment cannot stop the host.
    /// </para>
    /// <para>
    /// Reconciliation is strictly read-only against the authoritative SQLite article/segment index
    /// and physical <c>.hsg</c> files: it does not import, repair, or delete. Progress uses a
    /// separate sidecar database. Orphan recovery remains an explicit offline
    /// <see cref="StorageIndexRebuilder"/> maintenance pass. Phase-1 counters are known discrepancies
    /// from workers that have run — not a substitute for a stopped-service
    /// <see cref="StorageIndexRebuilder.Detect"/> complete inventory when operators need certainty.
    /// </para>
    /// </remarks>
    public sealed class StorageReconciliationCoordinatorService : IApplicationService, IAsyncDisposable
    {
        /// <summary>Bound reconciliation options.</summary>
        private readonly IOptions<StorageReconciliationOptions> _options;

        /// <summary>Spool options (JBOD paths).</summary>
        private readonly IOptions<StorageSpoolOptions> _spool;

        /// <summary>Host options (default reconcile progress location is DbDir).</summary>
        private readonly IOptions<StorageServerOptions> _serverOptions;

        /// <summary>Authoritative SQLite index.</summary>
        private readonly IStorageSqliteIndex _index;

        /// <summary>Hot datastore (must be ready before workers start).</summary>
        private readonly MemoryDumpSegmentStore _store;

        /// <summary>Physical disk identity resolver for durable keys.</summary>
        private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;

        /// <summary>Structured logger.</summary>
        private readonly ILogger<StorageReconciliationCoordinatorService> _logger;

        /// <summary>Spawned per-volume workers (hot + JBOD).</summary>
        private readonly List<StorageReconciliationWorker> _workers = new();

        /// <summary>Sidecar progress database.</summary>
        private readonly StorageReconciliationProgressStore _progress = new();

        /// <summary>Linked cancellation for workers and supervisor.</summary>
        private CancellationTokenSource? _cts;

        /// <summary>Periodic summary supervisor task.</summary>
        private Task? _supervisor;

        /// <summary>0 = not started; 1 = start completed or in progress.</summary>
        private int _started;

        /// <summary>0 = live; 1 = dispose begun.</summary>
        private int _disposed;

        /// <summary>Creates the reconciliation coordinator.</summary>
        /// <param name="options">Reconciliation options.</param>
        /// <param name="spool">Spool options.</param>
        /// <param name="serverOptions">Host options including DbDir.</param>
        /// <param name="index">Authoritative SQLite index.</param>
        /// <param name="store">Hot segment store.</param>
        /// <param name="diskIdentity">Physical identity resolver.</param>
        /// <param name="logger">Structured logger.</param>
        public StorageReconciliationCoordinatorService(
            IOptions<StorageReconciliationOptions> options,
            IOptions<StorageSpoolOptions> spool,
            IOptions<StorageServerOptions> serverOptions,
            IStorageSqliteIndex index,
            MemoryDumpSegmentStore store,
            IJbodPhysicalDiskIdentityResolver diskIdentity,
            ILogger<StorageReconciliationCoordinatorService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(spool);
            ArgumentNullException.ThrowIfNull(serverOptions);
            ArgumentNullException.ThrowIfNull(index);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(diskIdentity);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _spool = spool;
            _serverOptions = serverOptions;
            _index = index;
            _store = store;
            _diskIdentity = diskIdentity;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "StorageReconciliation";

        /// <inheritdoc />
        public Task? Execution => _supervisor;

        /// <summary>Active workers (tests).</summary>
        /// <value>Copied snapshots from each spawned worker.</value>
        public IReadOnlyList<StorageReconciliationWorkerSnapshot> WorkerSnapshots =>
            _workers.Select(static w => w.Snapshot).ToArray();

        /// <summary>
        /// Sum of detect-only orphan physical segment counts across worker snapshots.
        /// </summary>
        /// <remarks>
        /// Known discrepancies observed by Phase-1 reconciliation for the latest generation per
        /// worker — not an estimate of undiscovered orphans, and not a trigger for import/delete/repair.
        /// Offline <see cref="StorageIndexRebuilder"/> remains the explicit recovery path. Prefer
        /// <see cref="StorageIndexRebuilder.Detect"/> when a complete offline inventory is required.
        /// </remarks>
        /// <value>Aggregate <see cref="StorageReconciliationWorkerSnapshot.OrphanPhysicalSegments"/>.</value>
        public long DetectedOrphanPhysicalSegmentsTotal =>
            _workers.Sum(static w => w.Snapshot.OrphanPhysicalSegments);

        /// <summary>Aggregate physical bytes of detected final orphans across workers.</summary>
        /// <remarks>
        /// Filesystem consumption only. Not logical hot retention inventory
        /// (<see cref="IndexedSegmentRow.FileLengthBytes"/>). Incomplete until
        /// <see cref="DetectionInventoryComplete"/> is true.
        /// </remarks>
        /// <value>Sum of <see cref="StorageReconciliationWorkerSnapshot.OrphanPhysicalBytes"/>.</value>
        public long DetectedOrphanPhysicalBytesTotal =>
            _workers.Sum(static w => w.Snapshot.OrphanPhysicalBytes);

        /// <summary>Hot-pool orphan segment count from the hot worker snapshot.</summary>
        /// <value>Orphans with volume id <see cref="StorageIndexConstants.HotVolumeId"/>.</value>
        public long DetectedHotOrphanPhysicalSegmentsTotal =>
            _workers
                .Where(static w => IsHotWorker(w.Snapshot.VolumeId))
                .Sum(static w => w.Snapshot.OrphanPhysicalSegments);

        /// <summary>Hot-pool orphan physical bytes.</summary>
        /// <value>Sum of hot-worker orphan bytes.</value>
        public long DetectedHotOrphanPhysicalBytesTotal =>
            _workers
                .Where(static w => IsHotWorker(w.Snapshot.VolumeId))
                .Sum(static w => w.Snapshot.OrphanPhysicalBytes);

        /// <summary>Cold/JBOD orphan segment count across JBOD workers.</summary>
        /// <value>Orphans from non-hot workers.</value>
        public long DetectedColdOrphanPhysicalSegmentsTotal =>
            _workers
                .Where(static w => !IsHotWorker(w.Snapshot.VolumeId))
                .Sum(static w => w.Snapshot.OrphanPhysicalSegments);

        /// <summary>Cold/JBOD orphan physical bytes.</summary>
        /// <value>Sum of cold-worker orphan bytes.</value>
        public long DetectedColdOrphanPhysicalBytesTotal =>
            _workers
                .Where(static w => !IsHotWorker(w.Snapshot.VolumeId))
                .Sum(static w => w.Snapshot.OrphanPhysicalBytes);

        /// <summary>
        /// Latest successful full-traversal timestamp across workers, or null when none have finished.
        /// </summary>
        /// <value>Max of <see cref="StorageReconciliationWorkerSnapshot.LastFullTraversalUtc"/>.</value>
        public DateTimeOffset? LastSuccessfulDetectionUtc
        {
            get
            {
                DateTimeOffset? max = null;
                using var loopEnumerator11 = (_workers).GetEnumerator();
                while (loopEnumerator11.MoveNext())
                {
                    var worker = loopEnumerator11.Current;
                    var utc = worker.Snapshot.LastFullTraversalUtc;
                    if (utc is null)
                    {
                        continue;
                    }

                    if (max is null || utc > max)
                    {
                        max = utc;
                    }
                }

                return max;
            }
        }

        /// <summary>
        /// True when every spawned worker has completed at least one full filesystem traversal.
        /// </summary>
        /// <remarks>
        /// Still not a guarantee that every file validated successfully — check
        /// <see cref="DetectionPartial"/> and per-worker <c>LastError</c> / corrupt counters.
        /// </remarks>
        /// <value>
        /// <see langword="true"/> when workers exist and each has
        /// <see cref="StorageReconciliationWorkerSnapshot.LastFullTraversalUtc"/>.
        /// </value>
        public bool DetectionInventoryComplete =>
            _workers.Count > 0
            && _workers.All(static w => w.Snapshot.LastFullTraversalUtc is not null);

        /// <summary>
        /// True when any worker is paused/failed or reports a last error (partial inventory).
        /// </summary>
        /// <value>Partial-scan indicator for operators.</value>
        public bool DetectionPartial =>
            _workers.Any(static w =>
                w.Snapshot.State is StorageReconciliationWorkerState.Paused
                    or StorageReconciliationWorkerState.Failed
                || !string.IsNullOrEmpty(w.Snapshot.LastError));

        /// <summary>Progress database path when open (tests).</summary>
        /// <value>Sidecar DB path, or <see langword="null"/> when not open.</value>
        public string? ProgressDatabasePath => _progress.DatabasePath;

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            try
            {
                var opts = _options.Value;
                if (!opts.Enabled || !_index.IsOpen)
                {
                    // Disabled, or NullStorageSqliteIndex / index not opened: do not block host startup.
                    StorageReconciliationLogMessages.Started(_logger, 0, Enabled: false);
                    _supervisor = Task.CompletedTask;
                    return;
                }

                if (!_store.IsReady)
                {
                    throw new InvalidOperationException(
                        "StorageReconciliation requires HotArticleDatastore to open MemoryDumpSegmentStore first.");
                }

                var progressDir = string.IsNullOrWhiteSpace(opts.ProgressDirectory)
                    ? StorageDatabasePaths.ResolveDbDir(_serverOptions.Value.DbDir)
                    : opts.ProgressDirectory;
                await _progress.OpenAsync(progressDir, opts.ProgressFileName, cancellationToken)
                    .ConfigureAwait(false);

                var jbod = _spool.Value.ROCache ?? [];
                var entries = new List<(string Path, string Label)>(jbod.Length);
                for (var i = 0; i < jbod.Length; i++)
                {
                    var entry = jbod[i] ?? throw new InvalidOperationException(
                        "StorageServer:StorageSpool:ROCache[" + i + "] is null.");
                    if (string.IsNullOrWhiteSpace(entry.Path))
                    {
                        continue;
                    }

                    var path = Path.GetFullPath(entry.Path.Trim());
                    var volumeId = string.IsNullOrWhiteSpace(entry.VolumeId)
                        ? "jbod-" + i.ToString("0000")
                        : entry.VolumeId.Trim();
                    if (!StorageVolumeId.TryParse(volumeId, out _))
                    {
                        volumeId = "jbod-" + i.ToString("0000");
                    }

                    entries.Add((path, volumeId));
                }

                string[] durableKeys;
                try
                {
                    var identities = JbodPhysicalDiskIdentityResolver.ValidateUniquePhysicalDisks(
                        _diskIdentity,
                        entries);
                    durableKeys = identities.Select(static id => id.Key).ToArray();
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Fall back to volume id as durable key when identity resolution fails so
                    // discrepancy detection can still run in tests / degraded lab environments.
                    _logger.LogWarning(
                        ex,
                        "Storage reconciliation using VolumeId as durable key; physical identity validation failed.");
                    durableKeys = entries.Select(static e => e.Label).ToArray();
                }

                _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

                var hotDirectory = _spool.Value.RWCache?.Path;
                if (!string.IsNullOrWhiteSpace(hotDirectory))
                {
                    var hotPath = Path.GetFullPath(hotDirectory.Trim());
                    var hotWorker = new StorageReconciliationWorker(
                        StorageIndexConstants.HotVolumeId,
                        StorageIndexConstants.HotVolumeId,
                        hotPath,
                        opts,
                        _index,
                        _progress,
                        _logger,
                        _cts.Token,
                        layout: StorageReconciliationLayout.HotPool);
                    _workers.Add(hotWorker);
                    hotWorker.Start();
                }

                for (var i = 0; i < entries.Count; i++)
                {
                    var (path, volumeId) = entries[i];
                    var durable = i < durableKeys.Length && !string.IsNullOrWhiteSpace(durableKeys[i])
                        ? durableKeys[i]
                        : volumeId;
                    var worker = new StorageReconciliationWorker(
                        volumeId,
                        durable,
                        path,
                        opts,
                        _index,
                        _progress,
                        _logger,
                        _cts.Token,
                        layout: StorageReconciliationLayout.ColdJbod);
                    _workers.Add(worker);
                    worker.Start();
                }

                _supervisor = SuperviseAsync(_cts.Token);
                StorageReconciliationLogMessages.Started(_logger, _workers.Count, Enabled: true);
            }
            catch
            {
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            var cts = _cts;
            if (cts is not null)
            {
                try
                {
                    await cts.CancelAsync().ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            }

            try
            {
                if (_supervisor is not null)
                {
                    await _supervisor.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Supervisor is designed not to fault; ignore shutdown races.
            }

            foreach (var worker in _workers)
            {
                try
                {
                    await worker.Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            StorageReconciliationLogMessages.Stopped(_logger);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            try
            {
                await StopAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }

            _cts?.Dispose();
            await _progress.DisposeAsync().ConfigureAwait(false);
        }

        /// <summary>Periodically emits worker and aggregate orphan inventory summaries until cancelled.</summary>
        /// <param name="token">Supervisor cancellation.</param>
        private async Task SuperviseAsync(CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), token).ConfigureAwait(false);
                    using var loopEnumerator10 = (_workers).GetEnumerator();
                    while (loopEnumerator10.MoveNext())
                    {
                        var worker = loopEnumerator10.Current;
                        var snap = worker.Snapshot;
                        StorageReconciliationLogMessages.WorkerSummary(
                            _logger,
                            snap.VolumeId,
                            snap.ScanGeneration,
                            snap.State.ToString(),
                            snap.FilesDiscovered,
                            snap.SegmentsValidated,
                            snap.OrphanPhysicalSegments,
                            snap.OrphanPhysicalBytes,
                            snap.MissingPhysicalSegments,
                            snap.CorruptOrIncomplete,
                            snap.SkippedLifecycle,
                            snap.MissingSqliteArticles,
                            snap.StaleSqliteArticles,
                            snap.ArticleConflicts,
                            snap.RetryCount,
                            snap.BytesRead,
                            snap.LastCompletedRelativePath ?? string.Empty,
                            snap.FullTraversalCompleted,
                            snap.LastFullTraversalUtc?.ToString("O") ?? string.Empty);
                    }

                    StorageReconciliationLogMessages.OrphanInventorySummary(
                        _logger,
                        DetectedOrphanPhysicalSegmentsTotal,
                        DetectedOrphanPhysicalBytesTotal,
                        DetectedHotOrphanPhysicalSegmentsTotal,
                        DetectedHotOrphanPhysicalBytesTotal,
                        DetectedColdOrphanPhysicalSegmentsTotal,
                        DetectedColdOrphanPhysicalBytesTotal,
                        LastSuccessfulDetectionUtc?.ToString("O") ?? string.Empty,
                        DetectionInventoryComplete,
                        DetectionPartial);
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
        }

        /// <summary>Returns true when <paramref name="volumeId"/> is the hot pool label.</summary>
        /// <param name="volumeId">Worker volume id.</param>
        /// <returns><see langword="true"/> for the hot worker.</returns>
        private static bool IsHotWorker(string volumeId) =>
            string.Equals(volumeId, StorageIndexConstants.HotVolumeId, StringComparison.OrdinalIgnoreCase);
    }
}
