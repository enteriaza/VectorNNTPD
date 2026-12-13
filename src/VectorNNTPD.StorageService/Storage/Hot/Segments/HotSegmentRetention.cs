using System.Globalization;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// In-memory inventory of published hot <c>.hsg</c> files for oldest-first retention toward
    /// <see cref="MaxBytes"/> and coordinated migration claims.
    /// Temporary overage is allowed; dumps are never rejected by this type.
    /// Tombstoned / pending-delete and migrating segments still count until removed from inventory.
    /// Cold-tier files are never accounted here.
    /// </summary>
    internal sealed class HotSegmentRetention
    {
        /// <summary>Serialises inventory mutations and byte totals.</summary>
        private readonly object _gate = new();

        /// <summary>Published hot segments ordered by id (oldest-first eviction/migration).</summary>
        private readonly SortedDictionary<uint, RetainedSegment> _segments = new();

        /// <summary>Segment ids selected for retention eviction but not yet physically removed.</summary>
        private readonly HashSet<uint> _pendingDelete = new();

        /// <summary>Segment ids claimed for hot→cold migration (skipped by retention victims).</summary>
        private readonly HashSet<uint> _migrating = new();

        /// <summary>Configured retention target (<c>StorageServer:StorageSpool:RWCache:MaxBytes</c> / logical max).</summary>
        private readonly long _maxBytes;

        /// <summary>Sum of accounted hot file lengths (SQLite <c>FileLengthBytes</c> or measured).</summary>
        private long _retainedBytes;

        /// <summary>Creates retention accounting targeting <paramref name="maxBytes"/>.</summary>
        public HotSegmentRetention(long maxBytes)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxBytes, 0);
            _maxBytes = maxBytes;
        }

        /// <summary>Configured retention target (<c>StorageServer:StorageSpool:RWCache:MaxBytes</c>).</summary>
        public long MaxBytes => _maxBytes;

        /// <summary>Sum of actual published hot <c>.hsg</c> lengths still accounted (includes pending delete / migrating).</summary>
        public long RetainedBytes
        {
            get
            {
                lock (_gate)
                {
                    return _retainedBytes;
                }
            }
        }

        /// <summary>Number of hot segment files still accounted (includes pending delete / migrating).</summary>
        public int RetainedSegmentCount
        {
            get
            {
                lock (_gate)
                {
                    return _segments.Count;
                }
            }
        }

        /// <summary>True when retained usage exceeds the configured target.</summary>
        public bool IsOverTarget
        {
            get
            {
                lock (_gate)
                {
                    return _retainedBytes > _maxBytes;
                }
            }
        }

        /// <summary>Rebuilds inventory from discovered completed hot segments.</summary>
        public void ReplaceInventory(IEnumerable<(uint SegmentId, string Path, long Length)> segments)
        {
            ArgumentNullException.ThrowIfNull(segments);
            lock (_gate)
            {
                _segments.Clear();
                _pendingDelete.Clear();
                _migrating.Clear();
                _retainedBytes = 0;
                foreach (var (segmentId, path, length) in segments)
                {
                    ArgumentException.ThrowIfNullOrWhiteSpace(path);
                    ArgumentOutOfRangeException.ThrowIfNegative(length);
                    if (!_segments.TryAdd(segmentId, new RetainedSegment(path, length)))
                    {
                        throw new InvalidOperationException(
                            "Duplicate retained segment id " + segmentId.ToString(CultureInfo.InvariantCulture));
                    }

                    _retainedBytes = checked(_retainedBytes + length);
                }
            }
        }

        /// <summary>Records a newly published hot segment after atomic rename.</summary>
        public void AddPublished(uint segmentId, string finalPath, long length)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(finalPath);
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            lock (_gate)
            {
                if (!_segments.TryAdd(segmentId, new RetainedSegment(finalPath, length)))
                {
                    throw new InvalidOperationException(
                        "Retained segment already present: " + segmentId.ToString(CultureInfo.InvariantCulture));
                }

                _retainedBytes = checked(_retainedBytes + length);
            }
        }

        /// <summary>
        /// Selects the next oldest segment eligible for eviction, or returns false when under target
        /// or only a single (possibly oversized) newest segment remains.
        /// Skips pending-delete and migration-claimed segments.
        /// </summary>
        public bool TrySelectOldestVictim(out RetainedSegmentVictim victim)
        {
            lock (_gate)
            {
                if (_retainedBytes <= _maxBytes || _segments.Count <= 1)
                {
                    victim = default;
                    return false;
                }

                foreach (var pair in _segments)
                {
                    if (_pendingDelete.Contains(pair.Key) || _migrating.Contains(pair.Key))
                    {
                        continue;
                    }

                    _pendingDelete.Add(pair.Key);
                    victim = new RetainedSegmentVictim(pair.Key, pair.Value.Path, pair.Value.Length);
                    return true;
                }

                victim = default;
                return false;
            }
        }

        /// <summary>
        /// Atomically claims the oldest hot segment eligible for migration (not pending-delete,
        /// not already migrating). Returns false when none are available.
        /// </summary>
        public bool TryClaimOldestForMigration(out RetainedSegmentVictim victim)
        {
            lock (_gate)
            {
                foreach (var pair in _segments)
                {
                    if (_pendingDelete.Contains(pair.Key) || _migrating.Contains(pair.Key))
                    {
                        continue;
                    }

                    _migrating.Add(pair.Key);
                    victim = new RetainedSegmentVictim(pair.Key, pair.Value.Path, pair.Value.Length);
                    return true;
                }

                victim = default;
                return false;
            }
        }

        /// <summary>
        /// Releases a migration claim after a <em>pre-cold-publish</em> failure so retention may
        /// select the segment again. Callers must not invoke this after cold publication succeeds.
        /// </summary>
        public void ReleaseMigrationClaim(uint segmentId)
        {
            lock (_gate)
            {
                _migrating.Remove(segmentId);
            }
        }

        /// <summary>
        /// Ensures <paramref name="segmentId"/> remains migration-protected while still in inventory
        /// (cold-published, hot-delete-pending). No-op when the segment is not retained.
        /// </summary>
        public void EnsureMigrationProtected(uint segmentId)
        {
            lock (_gate)
            {
                if (_segments.ContainsKey(segmentId))
                {
                    _migrating.Add(segmentId);
                    _pendingDelete.Remove(segmentId);
                }
            }
        }

        /// <summary>
        /// After successful cold publish and hot source deletion, drops the segment from hot inventory.
        /// </summary>
        public void CompleteMigrationRemoval(RetainedSegmentVictim victim)
        {
            lock (_gate)
            {
                _migrating.Remove(victim.SegmentId);
                _pendingDelete.Remove(victim.SegmentId);
                if (_segments.Remove(victim.SegmentId))
                {
                    _retainedBytes = checked(_retainedBytes - victim.Length);
                }
            }
        }

        /// <summary>Marks a segment migrating during restart recovery when both copies need coordination.</summary>
        public void MarkMigratingForRecovery(uint segmentId)
        {
            lock (_gate)
            {
                if (_segments.ContainsKey(segmentId))
                {
                    _migrating.Add(segmentId);
                }
            }
        }

        /// <summary>After successful physical delete (retention eviction), drops the segment from inventory.</summary>
        public void CompleteDeletion(RetainedSegmentVictim victim)
        {
            lock (_gate)
            {
                _pendingDelete.Remove(victim.SegmentId);
                _migrating.Remove(victim.SegmentId);
                if (_segments.Remove(victim.SegmentId))
                {
                    _retainedBytes = checked(_retainedBytes - victim.Length);
                }
            }
        }

        /// <summary>Clears pending-delete marking so another sweep may retry (file still counted).</summary>
        public void ClearPendingDelete(uint segmentId)
        {
            lock (_gate)
            {
                _pendingDelete.Remove(segmentId);
            }
        }

        /// <summary>True when <paramref name="segmentId"/> is marked pending delete.</summary>
        public bool IsPendingDelete(uint segmentId)
        {
            lock (_gate)
            {
                return _pendingDelete.Contains(segmentId);
            }
        }

        /// <summary>True when <paramref name="segmentId"/> is claimed for migration.</summary>
        public bool IsMigrating(uint segmentId)
        {
            lock (_gate)
            {
                return _migrating.Contains(segmentId);
            }
        }

        /// <summary>Snapshot of retained segment ids ascending (oldest first).</summary>
        public uint[] GetRetainedSegmentIdsAscending()
        {
            lock (_gate)
            {
                return _segments.Keys.ToArray();
            }
        }

        /// <summary>Inventory entry for one published hot segment.</summary>
        /// <param name="Path">Absolute hot <c>.hsg</c> path.</param>
        /// <param name="Length">Accounted file length (not payload-sum).</param>
        private readonly record struct RetainedSegment(string Path, long Length);
    }

    /// <summary>Oldest retained segment selected for eviction or migration.</summary>
    /// <param name="SegmentId">Authoritative segment sequence id.</param>
    /// <param name="Path">Absolute hot <c>.hsg</c> path at selection time.</param>
    /// <param name="Length">Actual file length accounted in retention.</param>
    internal readonly record struct RetainedSegmentVictim(uint SegmentId, string Path, long Length);
}
