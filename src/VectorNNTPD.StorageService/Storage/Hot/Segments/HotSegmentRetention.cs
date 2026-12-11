using System.Globalization;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// In-memory inventory of published <c>.hsg</c> files for oldest-first retention toward
    /// <see cref="MaxBytes"/>. Temporary overage is allowed; dumps are never rejected by this type.
    /// Tombstoned / pending-delete segments still count until physical deletion succeeds.
    /// </summary>
    internal sealed class HotSegmentRetention
    {
        private readonly object _gate = new();
        private readonly SortedDictionary<uint, RetainedSegment> _segments = new();
        private readonly HashSet<uint> _pendingDelete = new();
        private readonly long _maxBytes;
        private long _retainedBytes;

        /// <summary>Creates retention accounting targeting <paramref name="maxBytes"/>.</summary>
        public HotSegmentRetention(long maxBytes)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxBytes, 0);
            _maxBytes = maxBytes;
        }

        /// <summary>Configured retention target (<c>StorageSpool:Hot:MaxBytes</c>).</summary>
        public long MaxBytes => _maxBytes;

        /// <summary>Sum of actual published <c>.hsg</c> lengths still on disk (includes pending delete).</summary>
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

        /// <summary>Number of published segment files still accounted (includes pending delete).</summary>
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

        /// <summary>Rebuilds inventory from discovered completed segments.</summary>
        public void ReplaceInventory(IEnumerable<(uint SegmentId, string Path, long Length)> segments)
        {
            ArgumentNullException.ThrowIfNull(segments);
            lock (_gate)
            {
                _segments.Clear();
                _pendingDelete.Clear();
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

        /// <summary>Records a newly published segment after atomic rename.</summary>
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
                    if (_pendingDelete.Contains(pair.Key))
                    {
                        continue;
                    }

                    // Never select the sole remaining non-pending segment when it is also the newest.
                    // With Count > 1 we always have an older victim.
                    _pendingDelete.Add(pair.Key);
                    victim = new RetainedSegmentVictim(pair.Key, pair.Value.Path, pair.Value.Length);
                    return true;
                }

                victim = default;
                return false;
            }
        }

        /// <summary>
        /// After successful physical delete, drops the segment from inventory and retained bytes.
        /// </summary>
        public void CompleteDeletion(RetainedSegmentVictim victim)
        {
            lock (_gate)
            {
                _pendingDelete.Remove(victim.SegmentId);
                if (_segments.Remove(victim.SegmentId))
                {
                    _retainedBytes = checked(_retainedBytes - victim.Length);
                }
            }
        }

        /// <summary>
        /// Clears pending-delete marking so another sweep may retry (file still counted).
        /// </summary>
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

        /// <summary>Snapshot of retained segment ids ascending (oldest first).</summary>
        public uint[] GetRetainedSegmentIdsAscending()
        {
            lock (_gate)
            {
                return _segments.Keys.ToArray();
            }
        }

        private readonly record struct RetainedSegment(string Path, long Length);
    }

    /// <summary>Oldest retained segment selected for eviction.</summary>
    /// <param name="SegmentId">Authoritative segment sequence id.</param>
    /// <param name="Path">Absolute <c>.hsg</c> path at selection time.</param>
    /// <param name="Length">Actual file length accounted in retention.</param>
    internal readonly record struct RetainedSegmentVictim(uint SegmentId, string Path, long Length);
}
