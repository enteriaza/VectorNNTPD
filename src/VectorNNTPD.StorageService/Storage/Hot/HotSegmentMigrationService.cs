using System.Diagnostics;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Mandatory NVMe→SATA sealed-segment migration: one worker per JBOD entry (concurrency 1 each),
    /// oldest-first claims coordinated with <see cref="HotSegmentRetention"/>.
    /// Destination writes require healthy volume + fresh SMART Healthy observations.
    /// </summary>
    public sealed class HotSegmentMigrationService : IApplicationService, IAsyncDisposable
    {
        /// <summary>Spool options including JBOD destinations and migration knobs.</summary>
        private readonly IOptions<StorageSpoolOptions> _options;

        /// <summary>Hot/cold segment store that owns claims, cold publish, and source deletion.</summary>
        private readonly MemoryDumpSegmentStore _store;

        /// <summary>Resolves and validates distinct physical disk identities per JBOD path.</summary>
        private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;

        /// <summary>Evaluates volume + SMART eligibility for cold destination writes.</summary>
        private readonly IJbodMigrationDestinationHealth _destinationHealth;

        /// <summary>Coordinates cold fill budget and oldest-first eviction before temp creation.</summary>
        private readonly IColdJbodCapacityCoordinator _coldCapacity;

        /// <summary>Shared migration counters.</summary>
        private readonly HotSegmentMigrationMetrics _metrics;

        /// <summary>Structured logger.</summary>
        private readonly ILogger<HotSegmentMigrationService> _logger;

        /// <summary>One worker per JBOD entry (concurrency 1 each).</summary>
        private readonly List<Worker> _workers = new();

        /// <summary>Linked cancellation for all workers; disposed on stop.</summary>
        private CancellationTokenSource? _cts;

        /// <summary>0 = not started; 1 = start completed or in progress.</summary>
        private int _started;

        /// <summary>0 = live; 1 = dispose begun.</summary>
        private int _disposed;

        /// <summary>Creates the migration application service.</summary>
        /// <param name="options">Spool options.</param>
        /// <param name="store">Opened hot datastore (must be ready before <see cref="StartAsync"/>).</param>
        /// <param name="diskIdentity">Physical disk identity resolver.</param>
        /// <param name="destinationHealth">Migration destination health gate.</param>
        /// <param name="coldCapacity">Cold JBOD capacity coordinator.</param>
        /// <param name="metrics">Shared metrics.</param>
        /// <param name="logger">Structured logger.</param>
        public HotSegmentMigrationService(
            IOptions<StorageSpoolOptions> options,
            MemoryDumpSegmentStore store,
            IJbodPhysicalDiskIdentityResolver diskIdentity,
            IJbodMigrationDestinationHealth destinationHealth,
            IColdJbodCapacityCoordinator coldCapacity,
            HotSegmentMigrationMetrics metrics,
            ILogger<HotSegmentMigrationService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(diskIdentity);
            ArgumentNullException.ThrowIfNull(destinationHealth);
            ArgumentNullException.ThrowIfNull(coldCapacity);
            ArgumentNullException.ThrowIfNull(metrics);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _store = store;
            _diskIdentity = diskIdentity;
            _destinationHealth = destinationHealth;
            _coldCapacity = coldCapacity;
            _metrics = metrics;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "HotSegmentMigration";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <summary>Shared migration metrics.</summary>
        /// <value>Process-wide migration counters.</value>
        public HotSegmentMigrationMetrics Metrics => _metrics;

        /// <summary>Number of started JBOD migration workers (0 until <see cref="StartAsync"/> succeeds).</summary>
        /// <value>Count of <see cref="Worker"/> instances after a successful start.</value>
        public int WorkerCount => _workers.Count;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            try
            {
                var spool = _options.Value;
                var rwCache = spool.RWCache ?? new StorageRWCacheOptions();
                var migration = rwCache.Migration ?? new HotSegmentMigrationOptions();
                var flushToDiskOnPublish = rwCache.FlushToDiskOnPublish;

                if (!_store.IsReady)
                {
                    throw new InvalidOperationException(
                        "HotSegmentMigration requires HotArticleDatastore to open MemoryDumpSegmentStore first.");
                }

                var jbod = spool.ROCache ?? [];
                if (jbod.Length == 0)
                {
                    throw new InvalidOperationException(
                        "HotSegmentMigration requires at least one StorageServer:StorageSpool:ROCache entry.");
                }

                var entries = new List<(string Path, string Label)>(jbod.Length);
                var destinations = new List<Destination>(jbod.Length);
                for (var i = 0; i < jbod.Length; i++)
                {
                    var entry = jbod[i] ?? throw new InvalidOperationException(
                        "StorageServer:StorageSpool:ROCache[" + i + "] is null.");
                    if (string.IsNullOrWhiteSpace(entry.Path))
                    {
                        throw new InvalidOperationException(
                            "StorageServer:StorageSpool:ROCache[" + i + "].Path is required for migration.");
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
                    destinations.Add(new Destination(volumeId, path, BoundPhysicalKey: string.Empty));
                }

                var identities = JbodPhysicalDiskIdentityResolver.ValidateUniquePhysicalDisks(
                    _diskIdentity,
                    entries);
                for (var i = 0; i < identities.Count; i++)
                {
                    destinations[i] = destinations[i] with { BoundPhysicalKey = identities[i].Key };
                    HotSegmentMigrationLogMessages.PhysicalDiskBound(
                        _logger,
                        destinations[i].VolumeId,
                        destinations[i].JbodPath,
                        identities[i].Key,
                        identities[i].Detail);
                }

                foreach (var dest in destinations)
                {
                    PrepareDestinationOrThrow(dest);
                    var verdict = _destinationHealth.Evaluate(
                        dest.VolumeId,
                        dest.JbodPath,
                        dest.BoundPhysicalKey);
                    if (verdict.Eligible)
                    {
                        HotSegmentMigrationLogMessages.DestinationEligible(
                            _logger,
                            dest.VolumeId,
                            dest.JbodPath,
                            verdict.VolumeState?.ToString() ?? "n/a",
                            verdict.SmartHealth?.ToString() ?? "n/a");
                    }
                    else
                    {
                        // Workers start paused until health recovers; path prep already validated.
                        HotSegmentMigrationLogMessages.DestinationIneligible(
                            _logger,
                            dest.VolumeId,
                            dest.JbodPath,
                            verdict.Reason,
                            verdict.VolumeState?.ToString() ?? "n/a",
                            verdict.SmartHealth?.ToString() ?? "n/a",
                            verdict.SmartFresh,
                            verdict.Detail);
                    }
                }

                var jbodDestinations = destinations
                    .Select(d => (d.VolumeId, d.JbodPath))
                    .ToArray();
                _store.RecoverMigrationState(jbodDestinations);

                _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                using var loopEnumerator9 = (destinations).GetEnumerator();
                while (loopEnumerator9.MoveNext())
                {
                    var dest = loopEnumerator9.Current;
                    var worker = new Worker(
                        dest,
                        migration,
                        flushToDiskOnPublish,
                        _store,
                        _diskIdentity,
                        _destinationHealth,
                        _coldCapacity,
                        _metrics,
                        _logger,
                        _cts.Token);
                    _workers.Add(worker);
                    worker.Start();
                }

                HotSegmentMigrationLogMessages.MigrationStarted(
                    _logger,
                    _workers.Count,
                    migration.CopyBufferBytes,
                    flushToDiskOnPublish);
                return Task.CompletedTask;
            }
            catch
            {
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <summary>
        /// Ensures cold shard directories exist and the destination accepts a write probe, or fails startup.
        /// </summary>
        /// <param name="dest">JBOD destination under validation.</param>
        /// <exception cref="InvalidOperationException">Thrown when the path is unusable for migration.</exception>
        private static void PrepareDestinationOrThrow(Destination dest)
        {
            try
            {
                SegmentPathLayout.EnsureColdShardDirectories(dest.JbodPath);
                if (!Directory.Exists(dest.JbodPath))
                {
                    throw new InvalidOperationException("JBOD path does not exist after create.");
                }

                var probeShard = SegmentPathLayout.GetColdShardDirectory(dest.JbodPath, 0);
                var probe = StorageRelativePath.CombineUnder(probeShard, ".migration-write-probe");
                File.WriteAllText(probe, "ok");
                File.Delete(probe);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                throw new InvalidOperationException(
                    "JBOD destination '"
                    + dest.VolumeId
                    + "' path '"
                    + dest.JbodPath
                    + "' is not available for migration: "
                    + ex.Message,
                    ex);
            }
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_cts is not null)
            {
                await _cts.CancelAsync().ConfigureAwait(false);
            }

            foreach (var worker in _workers)
            {
                await worker.StopAsync(cancellationToken).ConfigureAwait(false);
            }

            Interlocked.Exchange(ref _started, 0);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _cts?.Dispose();
        }

        /// <summary>Resolved JBOD destination bound at migration start.</summary>
        /// <param name="VolumeId">Logical volume id (<c>jbod-NNNN</c>).</param>
        /// <param name="JbodPath">Absolute JBOD root path.</param>
        /// <param name="BoundPhysicalKey">Physical durable key captured at start.</param>
        private readonly record struct Destination(string VolumeId, string JbodPath, string BoundPhysicalKey);

        /// <summary>Single-threaded migration loop for one JBOD destination.</summary>
        private sealed class Worker
        {
            /// <summary>Bound destination for this worker.</summary>
            private readonly Destination _destination;

            /// <summary>Migration timing and copy options.</summary>
            private readonly HotSegmentMigrationOptions _options;

            /// <summary>
            /// When true, <c>Flush(true)</c> the cold temp before rename (same setting as RW-cache publish).
            /// </summary>
            private readonly bool _flushToDiskOnPublish;

            /// <summary>Segment store for claims and cold publish.</summary>
            private readonly MemoryDumpSegmentStore _store;

            /// <summary>Physical identity resolver for mid-flight identity checks.</summary>
            private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;

            /// <summary>Destination health gate.</summary>
            private readonly IJbodMigrationDestinationHealth _destinationHealth;

            /// <summary>Cold capacity coordinator.</summary>
            private readonly IColdJbodCapacityCoordinator _coldCapacity;

            /// <summary>Shared metrics.</summary>
            private readonly HotSegmentMigrationMetrics _metrics;

            /// <summary>Structured logger.</summary>
            private readonly ILogger _logger;

            /// <summary>Worker cancellation token.</summary>
            private readonly CancellationToken _cancellationToken;

            /// <summary>Serializes migrate attempts (concurrency 1).</summary>
            private readonly SemaphoreSlim _gate = new(1, 1);

            /// <summary>Background loop task.</summary>
            private Task? _loop;

            /// <summary>Observed pending claim depth (0 or 1).</summary>
            private int _queueDepth;

            /// <summary>Last logged ineligible reason (dedupe).</summary>
            private string? _lastIneligibleReason;

            /// <summary>Last logged capacity pause reason (dedupe).</summary>
            private string? _lastCapacityReason;

            /// <summary>Creates a worker for one destination.</summary>
            /// <param name="destination">Bound JBOD destination.</param>
            /// <param name="options">Migration options.</param>
            /// <param name="flushToDiskOnPublish">Shared flush setting from <see cref="StorageRWCacheOptions"/>.</param>
            /// <param name="store">Segment store.</param>
            /// <param name="diskIdentity">Physical identity resolver.</param>
            /// <param name="destinationHealth">Destination health gate.</param>
            /// <param name="coldCapacity">Cold capacity coordinator.</param>
            /// <param name="metrics">Shared metrics.</param>
            /// <param name="logger">Structured logger.</param>
            /// <param name="cancellationToken">Worker cancellation.</param>
            public Worker(
                Destination destination,
                HotSegmentMigrationOptions options,
                bool flushToDiskOnPublish,
                MemoryDumpSegmentStore store,
                IJbodPhysicalDiskIdentityResolver diskIdentity,
                IJbodMigrationDestinationHealth destinationHealth,
                IColdJbodCapacityCoordinator coldCapacity,
                HotSegmentMigrationMetrics metrics,
                ILogger logger,
                CancellationToken cancellationToken)
            {
                _destination = destination;
                _options = options;
                _flushToDiskOnPublish = flushToDiskOnPublish;
                _store = store;
                _diskIdentity = diskIdentity;
                _destinationHealth = destinationHealth;
                _coldCapacity = coldCapacity;
                _metrics = metrics;
                _logger = logger;
                _cancellationToken = cancellationToken;
            }

            /// <summary>Observed pending claim attempts (0 or 1 while active).</summary>
            /// <value>0 when idle; 1 while a migrate attempt holds the gate.</value>
            public int QueueDepth => Volatile.Read(ref _queueDepth);

            /// <summary>Starts the background migration loop on the thread pool.</summary>
            public void Start() => _loop = Task.Run(RunAsync);

            /// <summary>Awaits loop completion after cancellation.</summary>
            /// <param name="cancellationToken">Cancels the wait (not the worker loop).</param>
            public async Task StopAsync(CancellationToken cancellationToken)
            {
                if (_loop is null)
                {
                    return;
                }

                try
                {
                    await _loop.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Cancellation is the expected outcome of this wait.
                }
            }

            /// <summary>Polls for oldest-hot claims and migrates one segment at a time.</summary>
            private async Task RunAsync()
            {
                while (!_cancellationToken.IsCancellationRequested)
                {
                    try
                    {
                        await _gate.WaitAsync(_cancellationToken).ConfigureAwait(false);
                        try
                        {
                            Volatile.Write(ref _queueDepth, 1);
                            if (!await TryMigrateOneAsync().ConfigureAwait(false))
                            {
                                Volatile.Write(ref _queueDepth, 0);
                                await Task.Delay(_options.PollInterval, _cancellationToken).ConfigureAwait(false);
                            }
                        }
                        finally
                        {
                            Volatile.Write(ref _queueDepth, 0);
                            _gate.Release();
                        }
                    }
                    catch (OperationCanceledException) when (_cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        HotSegmentMigrationLogMessages.DestinationUnavailable(
                            _logger,
                            _destination.VolumeId,
                            _destination.JbodPath,
                            ex.GetType().Name);
                        try
                        {
                            await Task.Delay(_options.RetryBackoff, _cancellationToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (_cancellationToken.IsCancellationRequested)
                        {
                            break;
                        }
                    }
                }
            }

            /// <summary>
            /// Attempts one oldest-first hot→cold migration when the destination is eligible.
            /// </summary>
            /// <returns>
            /// <see langword="true"/> when work was attempted (success, retryable failure, or capacity pause);
            /// <see langword="false"/> when idle (ineligible or nothing to claim).
            /// </returns>
            private async Task<bool> TryMigrateOneAsync()
            {
                if (!TryEnsureEligibleForNewWork(out _))
                {
                    return false;
                }

                try
                {
                    EnsureBoundPhysicalIdentity();
                }
                catch (MigrationDestinationHealthException ex)
                {
                    RecordIneligiblePause(
                        new JbodMigrationDestinationHealthVerdict(
                            Eligible: false,
                            Reason: ex.Reason,
                            Detail: ex.Message,
                            VolumeState: null,
                            SmartHealth: null,
                            SmartFresh: false,
                            VolumeValidatedUtc: null,
                            SmartObservedUtc: null));
                    return false;
                }

                // Prefer finishing hot-source deletion for segments already cold-published
                // (timeout/IO failure after PublishColdSegmentLocation, or restart recovery).
                if (_store.TryTakeColdPublishedHotDeletePending(_destination.VolumeId, out var pendingHotDelete))
                {
                    return await TryCompletePendingHotDeleteAsync(pendingHotDelete).ConfigureAwait(false);
                }

                if (!_store.TryClaimOldestHotSegmentForMigration(out var victim))
                {
                    return false;
                }

                _metrics.OnStart(victim.Length);
                var copyTicks = 0L;
                var flushTicks = 0L;
                var deleteTicks = 0L;
                ColdCapacityReservation? capacityReservation = null;
                try
                {
                    RequireEligible("pre-write");
                    EnsureBoundPhysicalIdentity();
                    EnsureDestinationWritable(victim.SegmentId);
                    var coldFinal = SegmentPathLayout.GetColdSegmentPath(_destination.JbodPath, victim.SegmentId);
                    var coldTemp = SegmentPathLayout.GetColdSegmentMigrationTempPath(
                        _destination.JbodPath,
                        victim.SegmentId);
                    Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
                    if (File.Exists(coldTemp))
                    {
                        File.Delete(coldTemp);
                    }

                    if (!File.Exists(coldFinal))
                    {
                        var acquire = _coldCapacity.TryAcquire(
                            _destination.VolumeId,
                            _destination.JbodPath,
                            victim.Length,
                            excludeSegmentId: victim.SegmentId);
                        if (!acquire.Succeeded || acquire.Reservation is null)
                        {
                            _metrics.OnFailure(victim.Length);
                            _metrics.OnCapacityPause();
                            _store.ReleaseHotMigrationClaim(victim.SegmentId);
                            if (!string.Equals(_lastCapacityReason, acquire.Reason, StringComparison.Ordinal))
                            {
                                HotSegmentMigrationLogMessages.MigrationPausedForCapacity(
                                    _logger,
                                    victim.SegmentId,
                                    _destination.VolumeId,
                                    acquire.Reason,
                                    acquire.Detail);
                                _lastCapacityReason = acquire.Reason;
                            }

                            await Task.Delay(_options.RetryBackoff, _cancellationToken).ConfigureAwait(false);
                            return true;
                        }

                        capacityReservation = acquire.Reservation;
                        _lastCapacityReason = null;
                        if (acquire.Snapshot.EvictionCount > 0)
                        {
                            // Snapshot includes process + gate counts; coordinator already logged per-acquire evictions.
                        }

                        var copyStart = Stopwatch.GetTimestamp();
                        await CopyFileAsync(victim.Path, coldTemp, _cancellationToken).ConfigureAwait(false);
                        copyTicks = Stopwatch.GetTimestamp() - copyStart;

                        RequireEligible("post-copy");
                        EnsureBoundPhysicalIdentity();

                        if (_flushToDiskOnPublish)
                        {
                            var flushStart = Stopwatch.GetTimestamp();
                            await using (var fs = new FileStream(
                                             coldTemp,
                                             FileMode.Open,
                                             FileAccess.ReadWrite,
                                             FileShare.None,
                                             bufferSize: 4096,
                                             FileOptions.None))
                            {
                                fs.Flush(flushToDisk: true);
                            }

                            flushTicks = Stopwatch.GetTimestamp() - flushStart;
                        }

                        VerifyLength(victim.Path, coldTemp, victim.Length);
                        RequireEligible("pre-publish");
                        File.Move(coldTemp, coldFinal);
                    }

                    RequireEligible("pre-index-publish");
                    _store.PublishColdSegmentLocation(victim, coldFinal, _destination.VolumeId);
                    if (capacityReservation is { } reserved)
                    {
                        _coldCapacity.Complete(reserved);
                        capacityReservation = null;
                    }

                    var deleteStart = Stopwatch.GetTimestamp();
                    await _store.CompleteHotSourceDeletionAfterMigrationAsync(victim, _cancellationToken)
                        .ConfigureAwait(false);
                    deleteTicks = Stopwatch.GetTimestamp() - deleteStart;

                    _metrics.OnSuccess(victim.Length);
                    var copyMs = TicksToMs(copyTicks);
                    var mibps = copyMs > 0
                        ? victim.Length / (1024.0 * 1024.0) / (copyMs / 1000.0)
                        : 0;
                    try
                    {
                        var prometheus = Diagnostics.Prometheus.StoragePrometheusMetrics.Current;
                        prometheus.ObserveMigrationSeconds(
                            (copyTicks + flushTicks + deleteTicks) / (double)Stopwatch.Frequency);
                        if (copyTicks > 0)
                        {
                            var copySeconds = copyTicks / (double)Stopwatch.Frequency;
                            prometheus.ObserveMigrationPhaseSeconds(
                                Diagnostics.Prometheus.StoragePrometheusOutcomes.MigrationPhase.Copy,
                                copySeconds);
                            prometheus.RecordStorageIo(
                                Diagnostics.Prometheus.StoragePrometheusTiers.RoCache,
                                Diagnostics.Prometheus.StoragePrometheusIoOps.Write,
                                victim.Length,
                                copySeconds);
                        }

                        if (flushTicks > 0)
                        {
                            var flushSeconds = flushTicks / (double)Stopwatch.Frequency;
                            prometheus.ObserveMigrationPhaseSeconds(
                                Diagnostics.Prometheus.StoragePrometheusOutcomes.MigrationPhase.Flush,
                                flushSeconds);
                            prometheus.RecordStorageIo(
                                Diagnostics.Prometheus.StoragePrometheusTiers.RoCache,
                                Diagnostics.Prometheus.StoragePrometheusIoOps.Flush,
                                bytes: 0,
                                flushSeconds);
                        }

                        if (deleteTicks > 0)
                        {
                            prometheus.ObserveMigrationPhaseSeconds(
                                Diagnostics.Prometheus.StoragePrometheusOutcomes.MigrationPhase.Delete,
                                deleteTicks / (double)Stopwatch.Frequency);
                        }
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        ExpectedException.Ignore(ex);
                    }

                    HotSegmentMigrationLogMessages.SegmentMigrated(
                        _logger,
                        victim.SegmentId,
                        victim.Length,
                        _destination.VolumeId,
                        copyMs,
                        mibps,
                        TicksToMs(flushTicks),
                        TicksToMs(deleteTicks));
                    return true;
                }
                catch (MigrationDestinationHealthException ex)
                {
                    if (capacityReservation is { } reserved)
                    {
                        _coldCapacity.Release(reserved);
                    }

                    _metrics.OnFailure(victim.Length);
                    _metrics.OnHealthAbort();
                    CleanupTemp(victim.SegmentId);
                    HandleMigrationFailureAfterAttempt(victim.SegmentId);
                    HotSegmentMigrationLogMessages.MigrationAbortedForHealth(
                        _logger,
                        victim.SegmentId,
                        _destination.VolumeId,
                        ex.Reason,
                        ex.Message);
                    await Task.Delay(_options.PollInterval, _cancellationToken).ConfigureAwait(false);
                    return true;
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    if (capacityReservation is { } reserved)
                    {
                        _coldCapacity.Release(reserved);
                    }

                    _metrics.OnFailure(victim.Length);
                    _metrics.OnRetry();
                    CleanupTemp(victim.SegmentId);
                    HandleMigrationFailureAfterAttempt(victim.SegmentId);
                    HotSegmentMigrationLogMessages.SegmentMigrationFailed(
                        _logger,
                        victim.SegmentId,
                        _destination.VolumeId,
                        ex.GetType().Name);
                    await Task.Delay(_options.RetryBackoff, _cancellationToken).ConfigureAwait(false);
                    return true;
                }
            }

            /// <summary>
            /// After a failed migrate attempt: release an ordinary claim only when cold is not yet
            /// authoritative; otherwise keep cold-published / hot-delete-pending protection.
            /// </summary>
            /// <param name="segmentId">Segment that was claimed for this attempt.</param>
            private void HandleMigrationFailureAfterAttempt(uint segmentId)
            {
                if (_store.IsColdSegment(segmentId))
                {
                    _store.EnsureColdPublishedHotDeletePending(segmentId);
                    return;
                }

                _store.ReleaseHotMigrationClaim(segmentId);
            }

            /// <summary>
            /// Completes a previously cold-published hot-source deletion without re-copying.
            /// </summary>
            /// <param name="victim">Hot source still pending delete.</param>
            /// <returns><see langword="true"/> when work was attempted (success or scheduled retry).</returns>
            private async Task<bool> TryCompletePendingHotDeleteAsync(RetainedSegmentVictim victim)
            {
                _metrics.OnStart(victim.Length);
                try
                {
                    RequireEligible("pending-hot-delete");
                    EnsureBoundPhysicalIdentity();
                    var deleteStart = Stopwatch.GetTimestamp();
                    await _store.CompleteHotSourceDeletionAfterMigrationAsync(victim, _cancellationToken)
                        .ConfigureAwait(false);
                    var deleteTicks = Stopwatch.GetTimestamp() - deleteStart;
                    _metrics.OnSuccess(victim.Length);
                    HotSegmentMigrationLogMessages.SegmentMigrated(
                        _logger,
                        victim.SegmentId,
                        victim.Length,
                        _destination.VolumeId,
                        CopyMs: 0,
                        MiBps: 0,
                        FlushMs: 0,
                        DeleteMs: TicksToMs(deleteTicks));
                    return true;
                }
                catch (MigrationDestinationHealthException ex)
                {
                    _metrics.OnFailure(victim.Length);
                    _metrics.OnHealthAbort();
                    _store.EnsureColdPublishedHotDeletePending(victim.SegmentId);
                    HotSegmentMigrationLogMessages.MigrationAbortedForHealth(
                        _logger,
                        victim.SegmentId,
                        _destination.VolumeId,
                        ex.Reason,
                        ex.Message);
                    await Task.Delay(_options.PollInterval, _cancellationToken).ConfigureAwait(false);
                    return true;
                }
                catch (OperationCanceledException) when (_cancellationToken.IsCancellationRequested)
                {
                    _metrics.OnFailure(victim.Length);
                    _store.EnsureColdPublishedHotDeletePending(victim.SegmentId);
                    throw;
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    _metrics.OnFailure(victim.Length);
                    _metrics.OnRetry();
                    _store.EnsureColdPublishedHotDeletePending(victim.SegmentId);
                    HotSegmentMigrationLogMessages.SegmentMigrationFailed(
                        _logger,
                        victim.SegmentId,
                        _destination.VolumeId,
                        ex.GetType().Name);
                    await Task.Delay(_options.RetryBackoff, _cancellationToken).ConfigureAwait(false);
                    return true;
                }
            }

            /// <summary>Evaluates destination health before starting new migration work.</summary>
            /// <param name="verdict">Latest health verdict.</param>
            /// <returns><see langword="true"/> when eligible to claim a segment.</returns>
            private bool TryEnsureEligibleForNewWork(out JbodMigrationDestinationHealthVerdict verdict)
            {
                verdict = _destinationHealth.Evaluate(
                    _destination.VolumeId,
                    _destination.JbodPath,
                    _destination.BoundPhysicalKey);
                if (verdict.Eligible)
                {
                    if (_lastIneligibleReason is not null)
                    {
                        HotSegmentMigrationLogMessages.DestinationEligible(
                            _logger,
                            _destination.VolumeId,
                            _destination.JbodPath,
                            verdict.VolumeState?.ToString() ?? "n/a",
                            verdict.SmartHealth?.ToString() ?? "n/a");
                        _lastIneligibleReason = null;
                    }

                    return true;
                }

                RecordIneligiblePause(verdict);
                return false;
            }

            /// <summary>Logs and metrics an ineligible pause once per distinct reason.</summary>
            /// <param name="verdict">Ineligible health verdict.</param>
            private void RecordIneligiblePause(JbodMigrationDestinationHealthVerdict verdict)
            {
                if (string.Equals(_lastIneligibleReason, verdict.Reason, StringComparison.Ordinal))
                {
                    return;
                }

                _metrics.OnHealthPause();
                HotSegmentMigrationLogMessages.DestinationIneligible(
                    _logger,
                    _destination.VolumeId,
                    _destination.JbodPath,
                    verdict.Reason,
                    verdict.VolumeState?.ToString() ?? "n/a",
                    verdict.SmartHealth?.ToString() ?? "n/a",
                    verdict.SmartFresh,
                    verdict.Detail);
                _lastIneligibleReason = verdict.Reason;
            }

            /// <summary>Fails closed when destination health drops mid-migration.</summary>
            /// <param name="checkpoint">Human-readable stage name for the exception message.</param>
            /// <exception cref="MigrationDestinationHealthException">Thrown when ineligible.</exception>
            private void RequireEligible(string checkpoint)
            {
                var verdict = _destinationHealth.Evaluate(
                    _destination.VolumeId,
                    _destination.JbodPath,
                    _destination.BoundPhysicalKey);
                if (verdict.Eligible)
                {
                    return;
                }

                throw new MigrationDestinationHealthException(
                    verdict.Reason,
                    "Destination ineligible at "
                    + checkpoint
                    + ": "
                    + verdict.Detail);
            }

            /// <summary>Ensures the live physical key still matches the key bound at start.</summary>
            /// <exception cref="MigrationDestinationHealthException">
            /// Thrown when the resolved physical identity changed.
            /// </exception>
            private void EnsureBoundPhysicalIdentity()
            {
                var current = _diskIdentity.ResolveRequired(_destination.JbodPath);
                if (!string.Equals(current.Key, _destination.BoundPhysicalKey, StringComparison.Ordinal))
                {
                    HotSegmentMigrationLogMessages.PhysicalIdentityChanged(
                        _logger,
                        _destination.VolumeId,
                        _destination.JbodPath,
                        _destination.BoundPhysicalKey,
                        current.Key);
                    throw new MigrationDestinationHealthException(
                        "physical-identity-changed",
                        "Bound="
                        + _destination.BoundPhysicalKey
                        + " current="
                        + current.Key);
                }
            }

            /// <summary>Ensures the cold shard directory exists and accepts a write probe.</summary>
            /// <param name="segmentId">Segment whose shard directory is probed.</param>
            private void EnsureDestinationWritable(uint segmentId)
            {
                var shardDir = SegmentPathLayout.GetColdShardDirectory(_destination.JbodPath, segmentId);
                Directory.CreateDirectory(shardDir);
                var probe = StorageRelativePath.CombineUnder(shardDir, ".write-probe");
                File.WriteAllText(probe, "ok");
                File.Delete(probe);
            }

            /// <summary>
            /// Copies <paramref name="source"/> to <paramref name="destination"/> with periodic health checks.
            /// </summary>
            /// <param name="source">Hot published segment path.</param>
            /// <param name="destination">Cold migration temp path.</param>
            /// <param name="cancellationToken">Cancels the copy.</param>
            private async Task CopyFileAsync(string source, string destination, CancellationToken cancellationToken)
            {
                var bufferSize = _options.CopyBufferBytes;
                await using var src = new FileStream(
                    source,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite,
                    bufferSize,
                    FileOptions.Asynchronous | FileOptions.SequentialScan);
                await using var dst = new FileStream(
                    destination,
                    FileMode.CreateNew,
                    FileAccess.Write,
                    FileShare.None,
                    bufferSize,
                    FileOptions.Asynchronous | FileOptions.SequentialScan);
                var buffer = GC.AllocateUninitializedArray<byte>(bufferSize);
                long copied = 0;
                var nextHealthCheck = bufferSize * 16L;
                while (true)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var read = await src.ReadAsync(buffer.AsMemory(0, buffer.Length), cancellationToken)
                        .ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    await dst.WriteAsync(buffer.AsMemory(0, read), cancellationToken).ConfigureAwait(false);
                    copied += read;
                    if (copied >= nextHealthCheck)
                    {
                        RequireEligible("mid-copy");
                        nextHealthCheck = copied + (bufferSize * 16L);
                    }
                }
            }

            /// <summary>Verifies hot and cold temp lengths match the claimed segment length.</summary>
            /// <param name="hotPath">Hot source path.</param>
            /// <param name="coldTemp">Cold temp path.</param>
            /// <param name="expected">Expected byte length from the claim.</param>
            /// <exception cref="IOException">Thrown on length mismatch.</exception>
            private static void VerifyLength(string hotPath, string coldTemp, long expected)
            {
                var hotLen = new FileInfo(hotPath).Length;
                var coldLen = new FileInfo(coldTemp).Length;
                if (hotLen != expected || coldLen != expected)
                {
                    throw new IOException(
                        "Migration length mismatch hot="
                        + hotLen
                        + " cold="
                        + coldLen
                        + " expected="
                        + expected);
                }
            }

            /// <summary>Best-effort delete of the cold migration temp after abort or failure.</summary>
            /// <param name="segmentId">Segment whose migration temp is removed.</param>
            private void CleanupTemp(uint segmentId)
            {
                var coldTemp = SegmentPathLayout.GetColdSegmentMigrationTempPath(
                    _destination.JbodPath,
                    segmentId);
                try
                {
                    if (File.Exists(coldTemp))
                    {
                        File.Delete(coldTemp);
                    }
                }
                catch (IOException)
                {
                    // Best-effort I/O cleanup; the failure does not change the outcome.
                }
            }

            /// <summary>Converts Stopwatch ticks to milliseconds.</summary>
            /// <param name="ticks">Elapsed ticks; non-positive values yield zero.</param>
            /// <returns>Milliseconds as a double.</returns>
            private static double TicksToMs(long ticks) =>
                ticks <= 0 ? 0 : ticks * 1000.0 / Stopwatch.Frequency;
        }

        /// <summary>Thrown when destination health or physical identity blocks migration.</summary>
        internal sealed class MigrationDestinationHealthException : Exception
        {
            /// <summary>Creates a fail-closed migration health fault.</summary>
            /// <param name="reason">Stable reason token for metrics/logs.</param>
            /// <param name="message">Non-secret detail message.</param>
            public MigrationDestinationHealthException(string reason, string message)
                : base(message)
            {
                Reason = reason;
            }

            /// <summary>Stable reason token (for example <c>physical-identity-changed</c>).</summary>
            /// <value>Machine-oriented reason string.</value>
            public string Reason { get; }
        }
    }
}
