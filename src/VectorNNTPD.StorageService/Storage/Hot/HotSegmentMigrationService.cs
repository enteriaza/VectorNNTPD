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
        private readonly IOptions<StorageSpoolOptions> _options;
        private readonly MemoryDumpSegmentStore _store;
        private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;
        private readonly IJbodMigrationDestinationHealth _destinationHealth;
        private readonly IColdJbodCapacityCoordinator _coldCapacity;
        private readonly HotSegmentMigrationMetrics _metrics;
        private readonly ILogger<HotSegmentMigrationService> _logger;
        private readonly List<Worker> _workers = new();
        private CancellationTokenSource? _cts;
        private int _started;
        private int _disposed;

        /// <summary>Creates the migration application service.</summary>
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
        public HotSegmentMigrationMetrics Metrics => _metrics;

        /// <summary>Number of started JBOD migration workers (0 until <see cref="StartAsync"/> succeeds).</summary>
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
                var migration = spool.Hot?.Migration ?? new HotSegmentMigrationOptions();

                if (!_store.IsReady)
                {
                    throw new InvalidOperationException(
                        "HotSegmentMigration requires HotArticleDatastore to open MemoryDumpSegmentStore first.");
                }

                var jbod = spool.Jbod ?? [];
                if (jbod.Length == 0)
                {
                    throw new InvalidOperationException(
                        "HotSegmentMigration requires at least one StorageSpool:Jbod entry.");
                }

                var entries = new List<(string Path, string Label)>(jbod.Length);
                var destinations = new List<Destination>(jbod.Length);
                for (var i = 0; i < jbod.Length; i++)
                {
                    var entry = jbod[i] ?? throw new InvalidOperationException(
                        "StorageSpool:Jbod[" + i.ToString() + "] is null.");
                    if (string.IsNullOrWhiteSpace(entry.Path))
                    {
                        throw new InvalidOperationException(
                            "StorageSpool:Jbod[" + i.ToString() + "].Path is required for migration.");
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
                foreach (var dest in destinations)
                {
                    var worker = new Worker(
                        dest,
                        migration,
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
                    migration.FlushDestinationBeforePublish);
                return Task.CompletedTask;
            }
            catch
            {
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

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
                var probe = Path.Combine(probeShard, ".migration-write-probe");
                File.WriteAllText(probe, "ok");
                File.Delete(probe);
            }
            catch (Exception ex)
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

        private readonly record struct Destination(string VolumeId, string JbodPath, string BoundPhysicalKey);

        private sealed class Worker
        {
            private readonly Destination _destination;
            private readonly HotSegmentMigrationOptions _options;
            private readonly MemoryDumpSegmentStore _store;
            private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;
            private readonly IJbodMigrationDestinationHealth _destinationHealth;
            private readonly IColdJbodCapacityCoordinator _coldCapacity;
            private readonly HotSegmentMigrationMetrics _metrics;
            private readonly ILogger _logger;
            private readonly CancellationToken _cancellationToken;
            private readonly SemaphoreSlim _gate = new(1, 1);
            private Task? _loop;
            private int _queueDepth;
            private string? _lastIneligibleReason;
            private string? _lastCapacityReason;

            public Worker(
                Destination destination,
                HotSegmentMigrationOptions options,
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
                _store = store;
                _diskIdentity = diskIdentity;
                _destinationHealth = destinationHealth;
                _coldCapacity = coldCapacity;
                _metrics = metrics;
                _logger = logger;
                _cancellationToken = cancellationToken;
            }

            /// <summary>Observed pending claim attempts (0 or 1 while active).</summary>
            public int QueueDepth => Volatile.Read(ref _queueDepth);

            public void Start() => _loop = Task.Run(RunAsync);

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
                }
            }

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
                    catch (Exception ex)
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

                        if (_options.FlushDestinationBeforePublish)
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
                    _store.ReleaseHotMigrationClaim(victim.SegmentId);
                    HotSegmentMigrationLogMessages.MigrationAbortedForHealth(
                        _logger,
                        victim.SegmentId,
                        _destination.VolumeId,
                        ex.Reason,
                        ex.Message);
                    await Task.Delay(_options.PollInterval, _cancellationToken).ConfigureAwait(false);
                    return true;
                }
                catch (Exception ex)
                {
                    if (capacityReservation is { } reserved)
                    {
                        _coldCapacity.Release(reserved);
                    }

                    _metrics.OnFailure(victim.Length);
                    _metrics.OnRetry();
                    CleanupTemp(victim.SegmentId);
                    _store.ReleaseHotMigrationClaim(victim.SegmentId);
                    HotSegmentMigrationLogMessages.SegmentMigrationFailed(
                        _logger,
                        victim.SegmentId,
                        _destination.VolumeId,
                        ex.GetType().Name);
                    await Task.Delay(_options.RetryBackoff, _cancellationToken).ConfigureAwait(false);
                    return true;
                }
            }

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

            private void EnsureDestinationWritable(uint segmentId)
            {
                var shardDir = SegmentPathLayout.GetColdShardDirectory(_destination.JbodPath, segmentId);
                Directory.CreateDirectory(shardDir);
                var probe = Path.Combine(shardDir, ".write-probe");
                File.WriteAllText(probe, "ok");
                File.Delete(probe);
            }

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

            private static void VerifyLength(string hotPath, string coldTemp, long expected)
            {
                var hotLen = new FileInfo(hotPath).Length;
                var coldLen = new FileInfo(coldTemp).Length;
                if (hotLen != expected || coldLen != expected)
                {
                    throw new IOException(
                        "Migration length mismatch hot="
                        + hotLen.ToString()
                        + " cold="
                        + coldLen.ToString()
                        + " expected="
                        + expected.ToString());
                }
            }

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
                }
            }

            private static double TicksToMs(long ticks) =>
                ticks <= 0 ? 0 : ticks * 1000.0 / Stopwatch.Frequency;
        }

        /// <summary>Thrown when destination health or physical identity blocks migration.</summary>
        internal sealed class MigrationDestinationHealthException : Exception
        {
            public MigrationDestinationHealthException(string reason, string message)
                : base(message)
            {
                Reason = reason;
            }

            public string Reason { get; }
        }
    }
}
