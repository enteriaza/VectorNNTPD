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
    /// Starts one read-only reconciliation worker per configured JBOD after the hot datastore is ready.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Does not block NNTP listener startup beyond spawning workers. Worker faults are contained and
    /// retried; <see cref="Execution"/> completes only on stop, so a corrupt segment cannot stop the host.
    /// </para>
    /// <para>
    /// Phase 1 is strictly read-only against the authoritative SQLite article/segment index and
    /// physical <c>.hsg</c> files. Progress uses a separate sidecar database.
    /// </para>
    /// </remarks>
    public sealed class StorageReconciliationCoordinatorService : IApplicationService, IAsyncDisposable
    {
        private readonly IOptions<StorageReconciliationOptions> _options;
        private readonly IOptions<StorageSpoolOptions> _spool;
        private readonly IStorageSqliteIndex _index;
        private readonly MemoryDumpSegmentStore _store;
        private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;
        private readonly ILogger<StorageReconciliationCoordinatorService> _logger;
        private readonly List<StorageReconciliationWorker> _workers = new();
        private readonly StorageReconciliationProgressStore _progress = new();
        private CancellationTokenSource? _cts;
        private Task? _supervisor;
        private int _started;
        private int _disposed;

        /// <summary>Creates the reconciliation coordinator.</summary>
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
        public IReadOnlyList<StorageReconciliationWorkerSnapshot> WorkerSnapshots =>
            _workers.Select(static w => w.Snapshot).ToArray();

        /// <summary>Progress database path when open (tests).</summary>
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
                    // Phase 1: fall back to volume id as durable key when identity resolution fails
                    // so reconciliation can still run in tests / degraded lab environments.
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
