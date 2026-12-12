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
    /// Starts one read-only discrepancy-detection worker per configured JBOD after the hot datastore is ready.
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
    /// <see cref="StorageIndexRebuilder"/> maintenance pass.
    /// </para>
    /// </remarks>
    public sealed class StorageReconciliationCoordinatorService : IApplicationService, IAsyncDisposable
    {
        /// <summary>Bound reconciliation options.</summary>
        private readonly IOptions<StorageReconciliationOptions> _options;

        /// <summary>Spool options (JBOD paths and inventory directory).</summary>
        private readonly IOptions<StorageSpoolOptions> _spool;

        /// <summary>Authoritative SQLite index.</summary>
        private readonly IStorageSqliteIndex _index;

        /// <summary>Hot datastore (must be ready before workers start).</summary>
        private readonly MemoryDumpSegmentStore _store;

        /// <summary>Physical disk identity resolver for durable keys.</summary>
        private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;

        /// <summary>Structured logger.</summary>
        private readonly ILogger<StorageReconciliationCoordinatorService> _logger;

        /// <summary>Spawned per-JBOD workers.</summary>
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
        /// <param name="index">Authoritative SQLite index.</param>
        /// <param name="store">Hot segment store.</param>
        /// <param name="diskIdentity">Physical identity resolver.</param>
        /// <param name="logger">Structured logger.</param>
        public StorageReconciliationCoordinatorService(
            IOptions<StorageReconciliationOptions> options,
            IOptions<StorageSpoolOptions> spool,
            IStorageSqliteIndex index,
            MemoryDumpSegmentStore store,
            IJbodPhysicalDiskIdentityResolver diskIdentity,
            ILogger<StorageReconciliationCoordinatorService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(spool);
            ArgumentNullException.ThrowIfNull(index);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(diskIdentity);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _spool = spool;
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
        /// Known discrepancies observed by Phase-1 reconciliation only — not an estimate of
        /// undiscovered orphans, and not a trigger for import/delete/repair. Offline
        /// <see cref="StorageIndexRebuilder"/> remains the explicit recovery path.
        /// </remarks>
        /// <value>Aggregate <see cref="StorageReconciliationWorkerSnapshot.OrphanPhysicalSegments"/>.</value>
        public long DetectedOrphanPhysicalSegmentsTotal =>
            _workers.Sum(static w => w.Snapshot.OrphanPhysicalSegments);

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
                    ? _spool.Value.InventoryDirectory
                    : opts.ProgressDirectory;
                await _progress.OpenAsync(progressDir, opts.ProgressFileName, cancellationToken)
                    .ConfigureAwait(false);

                var jbod = _spool.Value.Jbod ?? [];
                var entries = new List<(string Path, string Label)>(jbod.Length);
                for (var i = 0; i < jbod.Length; i++)
                {
                    var entry = jbod[i] ?? throw new InvalidOperationException(
                        "StorageSpool:Jbod[" + i.ToString() + "] is null.");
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
                catch (Exception ex)
                {
                    // Fall back to volume id as durable key when identity resolution fails so
                    // discrepancy detection can still run in tests / degraded lab environments.
                    _logger.LogWarning(
                        ex,
                        "Storage reconciliation using VolumeId as durable key; physical identity validation failed.");
                    durableKeys = entries.Select(static e => e.Label).ToArray();
                }

                _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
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
                        _cts.Token);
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
            }
            catch (Exception)
            {
                // Supervisor is designed not to fault; ignore shutdown races.
            }

            foreach (var worker in _workers)
            {
                try
                {
                    await worker.Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (Exception)
                {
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
            catch (Exception)
            {
            }

            _cts?.Dispose();
            await _progress.DisposeAsync().ConfigureAwait(false);
        }

        /// <summary>Periodically emits worker summary logs until cancelled.</summary>
        /// <param name="token">Supervisor cancellation.</param>
        private async Task SuperviseAsync(CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), token).ConfigureAwait(false);
                    foreach (var worker in _workers)
                    {
                        var snap = worker.Snapshot;
                        StorageReconciliationLogMessages.WorkerSummary(
                            _logger,
                            snap.VolumeId,
                            snap.ScanGeneration,
                            snap.State.ToString(),
                            snap.FilesDiscovered,
                            snap.SegmentsValidated,
                            snap.OrphanPhysicalSegments,
                            snap.MissingPhysicalSegments,
                            snap.CorruptOrIncomplete,
                            snap.SkippedLifecycle,
                            snap.MissingSqliteArticles,
                            snap.StaleSqliteArticles,
                            snap.ArticleConflicts,
                            snap.RetryCount,
                            snap.BytesRead,
                            snap.LastCompletedRelativePath ?? string.Empty,
                            snap.FullTraversalCompleted);
                    }
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
            }
        }
    }
}
