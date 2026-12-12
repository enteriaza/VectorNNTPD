using System.Collections.Concurrent;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Per-physical-JBOD cold capacity reservation and oldest-first eviction for migration writes.
    /// Serializes capacity decisions per volume id without globally locking other JBODs.
    /// </summary>
    public interface IColdJbodCapacityCoordinator
    {
        /// <summary>
        /// Evicts oldest cold segments on this JBOD as needed, then reserves
        /// <paramref name="requiredBytes"/> under the 80% policy.
        /// </summary>
        ColdCapacityAcquireResult TryAcquire(
            string volumeId,
            string jbodPath,
            long requiredBytes,
            uint? excludeSegmentId = null);

        /// <summary>Releases a reservation after a failed or aborted migration.</summary>
        void Release(in ColdCapacityReservation reservation);

        /// <summary>
        /// Releases the reservation after successful publish (inventory already accounts for the file).
        /// </summary>
        void Complete(in ColdCapacityReservation reservation);

        /// <summary>Current snapshot for diagnostics.</summary>
        ColdJbodCapacitySnapshot GetSnapshot(string volumeId, string jbodPath);
    }

    /// <summary>Default per-JBOD cold capacity coordinator.</summary>
    public sealed class ColdJbodCapacityCoordinator : IColdJbodCapacityCoordinator
    {
        /// <summary>Hot store used to measure cold inventory and perform oldest-first cold eviction.</summary>
        private readonly MemoryDumpSegmentStore _store;
        /// <summary>Probes filesystem total/available bytes for the 80% cold fill ceiling.</summary>
        private readonly IFileSystemCapacityProbe _probe;
        /// <summary>Logger for capacity reserve/exhaust/evict events.</summary>
        private readonly ILogger<ColdJbodCapacityCoordinator> _logger;
        /// <summary>Per-volume serialization and reservation state (not a global lock).</summary>
        private readonly ConcurrentDictionary<string, VolumeGate> _gates =
            new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Creates the coordinator.</summary>
        public ColdJbodCapacityCoordinator(
            MemoryDumpSegmentStore store,
            IFileSystemCapacityProbe probe,
            ILogger<ColdJbodCapacityCoordinator> logger)
        {
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(probe);
            ArgumentNullException.ThrowIfNull(logger);
            _store = store;
            _probe = probe;
            _logger = logger;
        }

        /// <inheritdoc />
        public ColdCapacityAcquireResult TryAcquire(
            string volumeId,
            string jbodPath,
            long requiredBytes,
            uint? excludeSegmentId = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            if (requiredBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(requiredBytes));
            }

            var gate = _gates.GetOrAdd(volumeId, static _ => new VolumeGate());
            gate.Mutex.Wait();
            try
            {
                return AcquireLocked(gate, volumeId, jbodPath, requiredBytes, excludeSegmentId);
            }
            finally
            {
                gate.Mutex.Release();
            }
        }

        /// <inheritdoc />
        public void Release(in ColdCapacityReservation reservation)
        {
            var gate = _gates.GetOrAdd(reservation.VolumeId, static _ => new VolumeGate());
            gate.Mutex.Wait();
            try
            {
                gate.ReservedBytes = Math.Max(0, gate.ReservedBytes - reservation.ReservedBytes);
            }
            finally
            {
                gate.Mutex.Release();
            }
        }

        /// <inheritdoc />
        public void Complete(in ColdCapacityReservation reservation) => Release(in reservation);

        /// <inheritdoc />
        public ColdJbodCapacitySnapshot GetSnapshot(string volumeId, string jbodPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            var gate = _gates.GetOrAdd(volumeId, static _ => new VolumeGate());
            gate.Mutex.Wait();
            try
            {
                var probe = _probe.Probe(jbodPath);
                return BuildSnapshot(gate, volumeId, jbodPath, probe);
            }
            finally
            {
                gate.Mutex.Release();
            }
        }

        /// <summary>
        /// Under the volume mutex: evict oldest cold victims until <paramref name="requiredBytes"/>
        /// fits under the policy ceiling, then reserve those bytes.
        /// </summary>
        /// <remarks>
        /// When <see cref="MemoryDumpSegmentStore.BeginColdEviction"/> does not free accounted bytes
        /// immediately (outstanding reader leases or deferred physical delete), the chain stops and
        /// returns <c>cold-capacity-blocked-leases</c>. Pending-delete bytes remain accounted; the
        /// coordinator must not unindex further victims merely because <see cref="ColdJbodCapacityPolicy.WouldExceed"/>
        /// is still true. Per-volume <see cref="VolumeGate.Mutex"/> serializes concurrent acquisitions
        /// so two callers cannot independently walk the same JBOD while the first eviction is blocked.
        /// </remarks>
        private ColdCapacityAcquireResult AcquireLocked(
            VolumeGate gate,
            string volumeId,
            string jbodPath,
            long requiredBytes,
            uint? excludeSegmentId)
        {
            var probe = _probe.Probe(jbodPath);
            if (!probe.Available || probe.TotalBytes <= 0)
            {
                var snap = BuildSnapshot(gate, volumeId, jbodPath, probe);
                LogExhaustedOnce(
                    gate,
                    volumeId,
                    "filesystem-capacity-unavailable",
                    requiredBytes,
                    snap,
                    probe.Error ?? "Filesystem capacity probe unavailable.");
                return new ColdCapacityAcquireResult(
                    false,
                    "filesystem-capacity-unavailable",
                    probe.Error ?? "Filesystem capacity probe unavailable.",
                    null,
                    snap);
            }

            var maxCold = ColdJbodCapacityPolicy.MaximumColdBytes(probe.TotalBytes);
            var usage = _store.MeasureColdUsage(volumeId, jbodPath);
            var accounted = usage.ColdSegmentBytes + usage.TemporaryMigrationBytes + gate.ReservedBytes;
            var evicted = 0;

            while (ColdJbodCapacityPolicy.WouldExceed(probe.TotalBytes, accounted, requiredBytes))
            {
                // Outstanding pending-delete bytes are still accounted. Do not start another
                // BeginColdEviction (this call or a later concurrent acquire) until those bytes
                // are actually released — otherwise a lease-blocked victim cascades into peers.
                if (usage.PendingDeleteBytes > 0)
                {
                    return BlockedByPendingDeletes(gate, volumeId, jbodPath, requiredBytes, probe);
                }

                if (!_store.TrySelectOldestColdVictim(volumeId, excludeSegmentId, out var victim))
                {
                    // One reconcile pass for external deletes / replacements, then retry selection.
                    _store.ReconcileColdInventory(volumeId, jbodPath);
                    usage = _store.MeasureColdUsage(volumeId, jbodPath);
                    accounted = usage.ColdSegmentBytes + usage.TemporaryMigrationBytes + gate.ReservedBytes;
                    if (!ColdJbodCapacityPolicy.WouldExceed(probe.TotalBytes, accounted, requiredBytes))
                    {
                        break;
                    }

                    if (usage.PendingDeleteBytes > 0)
                    {
                        return BlockedByPendingDeletes(gate, volumeId, jbodPath, requiredBytes, probe);
                    }

                    if (!_store.TrySelectOldestColdVictim(volumeId, excludeSegmentId, out victim))
                    {
                        var snap = BuildSnapshot(gate, volumeId, jbodPath, probe);
                        LogExhaustedOnce(
                            gate,
                            volumeId,
                            "cold-capacity-exhausted",
                            requiredBytes,
                            snap,
                            "No eligible cold victim remains under the 80% ceiling.");
                        return new ColdCapacityAcquireResult(
                            false,
                            "cold-capacity-exhausted",
                            "No eligible cold victim remains under the 80% ceiling.",
                            null,
                            snap);
                    }
                }

                var accountedBefore = accounted;
                var deletedNow = _store.BeginColdEviction(victim, "cold-capacity");
                usage = _store.MeasureColdUsage(volumeId, jbodPath);
                accounted = usage.ColdSegmentBytes + usage.TemporaryMigrationBytes + gate.ReservedBytes;

                if (deletedNow)
                {
                    evicted++;
                    gate.EvictionCount++;
                    continue;
                }

                // Lease-blocked or physical delete deferred/failed: accounted bytes were not freed.
                // Stop this chain; pending-delete accounting causes later acquires to wait as well.
                if (accounted >= accountedBefore
                    && ColdJbodCapacityPolicy.WouldExceed(probe.TotalBytes, accounted, requiredBytes))
                {
                    return BlockedByPendingDeletes(gate, volumeId, jbodPath, requiredBytes, probe);
                }
            }

            // Re-probe free space after eviction; policy ceiling and FS free are distinct.
            probe = _probe.Probe(jbodPath);
            if (!probe.Available)
            {
                var snap = BuildSnapshot(gate, volumeId, jbodPath, probe);
                return new ColdCapacityAcquireResult(
                    false,
                    "filesystem-capacity-unavailable",
                    probe.Error ?? "Filesystem capacity probe unavailable after eviction.",
                    null,
                    snap);
            }

            maxCold = ColdJbodCapacityPolicy.MaximumColdBytes(probe.TotalBytes);
            if (probe.AvailableBytes < requiredBytes)
            {
                var snap = BuildSnapshot(gate, volumeId, jbodPath, probe);
                LogExhaustedOnce(
                    gate,
                    volumeId,
                    "filesystem-space-exhausted",
                    requiredBytes,
                    snap,
                    "Filesystem free space is below the required migration bytes.");
                return new ColdCapacityAcquireResult(
                    false,
                    "filesystem-space-exhausted",
                    "Filesystem free space is below the required migration bytes.",
                    null,
                    snap);
            }

            if (ColdJbodCapacityPolicy.WouldExceed(probe.TotalBytes, accounted, requiredBytes))
            {
                var snap = BuildSnapshot(gate, volumeId, jbodPath, probe);
                LogExhaustedOnce(
                    gate,
                    volumeId,
                    "cold-capacity-exhausted",
                    requiredBytes,
                    snap,
                    "Accounted cold usage still exceeds the 80% ceiling.");
                return new ColdCapacityAcquireResult(
                    false,
                    "cold-capacity-exhausted",
                    "Accounted cold usage still exceeds the 80% ceiling.",
                    null,
                    snap);
            }

            gate.ReservedBytes = checked(gate.ReservedBytes + requiredBytes);
            gate.LastExhaustedReason = null;
            var reservation = new ColdCapacityReservation(
                volumeId,
                jbodPath,
                requiredBytes,
                probe.TotalBytes,
                maxCold);
            var successSnap = BuildSnapshot(gate, volumeId, jbodPath, probe);
            ColdJbodCapacityLogMessages.CapacityReserved(
                _logger,
                volumeId,
                requiredBytes,
                maxCold,
                accounted,
                gate.ReservedBytes,
                evicted);
            return new ColdCapacityAcquireResult(true, "reserved", "ok", reservation, successSnap);
        }

        /// <summary>
        /// Returns <c>cold-capacity-blocked-leases</c> when eviction cannot free accounted bytes yet
        /// (outstanding reader leases or deferred physical delete).
        /// </summary>
        private ColdCapacityAcquireResult BlockedByPendingDeletes(
            VolumeGate gate,
            string volumeId,
            string jbodPath,
            long requiredBytes,
            FileSystemCapacity probe)
        {
            var snap = BuildSnapshot(gate, volumeId, jbodPath, probe);
            LogExhaustedOnce(
                gate,
                volumeId,
                "cold-capacity-blocked-leases",
                requiredBytes,
                snap,
                "Cold eviction did not free accounted bytes (pending delete behind reader leases or deferred I/O).");
            return new ColdCapacityAcquireResult(
                false,
                "cold-capacity-blocked-leases",
                "Cold eviction did not free accounted bytes (pending delete behind reader leases or deferred I/O).",
                null,
                snap);
        }

        /// <summary>Builds a diagnostic snapshot from probe + store measurement + gate reservation.</summary>
        private ColdJbodCapacitySnapshot BuildSnapshot(
            VolumeGate gate,
            string volumeId,
            string jbodPath,
            FileSystemCapacity probe)
        {
            var usage = _store.MeasureColdUsage(volumeId, jbodPath);
            var maxCold = probe.Available
                ? ColdJbodCapacityPolicy.MaximumColdBytes(probe.TotalBytes)
                : 0;
            var accounted = usage.ColdSegmentBytes + usage.TemporaryMigrationBytes + gate.ReservedBytes;
            return new ColdJbodCapacitySnapshot(
                volumeId,
                jbodPath,
                probe.TotalBytes,
                ColdJbodCapacityPolicy.MaxFillPercent,
                maxCold,
                usage.ColdSegmentBytes,
                usage.TemporaryMigrationBytes,
                usage.PendingDeleteBytes,
                gate.ReservedBytes,
                accounted,
                probe.AvailableBytes,
                usage.SegmentCount,
                gate.EvictionCount + _store.ColdEvictionCount,
                usage.OldestSegmentId,
                maxCold > 0 && accounted >= maxCold);
        }

        /// <summary>Logs capacity exhausted at most once per distinct reason while still exhausted.</summary>
        private void LogExhaustedOnce(
            VolumeGate gate,
            string volumeId,
            string reason,
            long requiredBytes,
            ColdJbodCapacitySnapshot snap,
            string detail)
        {
            if (string.Equals(gate.LastExhaustedReason, reason, StringComparison.Ordinal))
            {
                return;
            }

            gate.LastExhaustedReason = reason;
            ColdJbodCapacityLogMessages.CapacityExhausted(
                _logger,
                volumeId,
                reason,
                requiredBytes,
                snap.MaximumColdBytes,
                snap.AccountedBytes,
                snap.FilesystemAvailableBytes,
                detail);
        }

        /// <summary>Per-JBOD gate: mutex, in-flight reservation, eviction counter, last exhaust reason.</summary>
        private sealed class VolumeGate
        {
            /// <summary>Serialises acquire/release/complete for this volume id.</summary>
            public readonly SemaphoreSlim Mutex = new(1, 1);
            /// <summary>Bytes reserved for in-flight migration copies to this JBOD.</summary>
            public long ReservedBytes;
            /// <summary>Successful cold evictions attributed to this volume (process lifetime).</summary>
            public long EvictionCount;
            /// <summary>Last exhaustion reason used to suppress duplicate exhaust logs.</summary>
            public string? LastExhaustedReason;
        }
    }
}
