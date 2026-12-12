using System.Collections.Concurrent;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Per-segment disk reader leases with tombstone support for safe eviction.
    /// New acquires fail after tombstone; deletion runs when outstanding leases drain
    /// (optionally via <see cref="Tombstone"/> callback — never required on the dump critical path).
    /// </summary>
    internal sealed class DiskSegmentLeaseTracker
    {
        /// <summary>Per-segment lease state keyed by segment id.</summary>
        private readonly ConcurrentDictionary<uint, Entry> _entries = new();

        /// <summary>
        /// Attempts to acquire a reader lease for <paramref name="segmentId"/>.
        /// Returns false when the segment is tombstoned (eviction in progress or completed).
        /// </summary>
        public bool TryAcquire(uint segmentId)
        {
            while (true)
            {
                var entry = _entries.GetOrAdd(segmentId, static _ => new Entry());
                if (Volatile.Read(ref entry.Tombstoned) != 0)
                {
                    return false;
                }

                Interlocked.Increment(ref entry.Refs);
                if (Volatile.Read(ref entry.Tombstoned) != 0)
                {
                    Release(segmentId);
                    return false;
                }

                return true;
            }
        }

        /// <summary>Releases a lease previously acquired via <see cref="TryAcquire"/>.</summary>
        public void Release(uint segmentId)
        {
            if (!_entries.TryGetValue(segmentId, out var entry))
            {
                return;
            }

            var remaining = Interlocked.Decrement(ref entry.Refs);
            if (remaining < 0)
            {
                Interlocked.Increment(ref entry.Refs);
                throw new InvalidOperationException("Disk segment lease underflow for segment " + segmentId.ToString());
            }

            if (remaining == 0 && Volatile.Read(ref entry.Tombstoned) != 0)
            {
                entry.Drained.TrySetResult();
                var cb = Interlocked.Exchange(ref entry.OnDrained, null);
                cb?.Invoke();
            }
        }

        /// <summary>
        /// Marks <paramref name="segmentId"/> unavailable for new readers.
        /// When <paramref name="onDrained"/> is set, it runs once when refs reach zero (possibly synchronously).
        /// </summary>
        public void Tombstone(uint segmentId, Action? onDrained = null)
        {
            var entry = _entries.GetOrAdd(segmentId, static _ => new Entry());
            if (onDrained is not null)
            {
                entry.OnDrained = onDrained;
            }

            Volatile.Write(ref entry.Tombstoned, 1);
            if (Volatile.Read(ref entry.Refs) == 0)
            {
                entry.Drained.TrySetResult();
                var cb = Interlocked.Exchange(ref entry.OnDrained, null);
                cb?.Invoke();
            }
        }

        /// <summary>Waits until no leases remain after tombstone.</summary>
        public Task WaitDrainedAsync(uint segmentId, CancellationToken cancellationToken)
        {
            if (!_entries.TryGetValue(segmentId, out var entry))
            {
                return Task.CompletedTask;
            }

            if (Volatile.Read(ref entry.Refs) == 0)
            {
                return Task.CompletedTask;
            }

            return entry.Drained.Task.WaitAsync(cancellationToken);
        }

        /// <summary>Drops tracker state after the segment file has been deleted.</summary>
        public void Remove(uint segmentId) => _entries.TryRemove(segmentId, out _);

        /// <summary>Current outstanding leases (tests / diagnostics).</summary>
        public int GetRefCount(uint segmentId) =>
            _entries.TryGetValue(segmentId, out var entry) ? Volatile.Read(ref entry.Refs) : 0;

        /// <summary>True when new acquires are rejected.</summary>
        public bool IsTombstoned(uint segmentId) =>
            _entries.TryGetValue(segmentId, out var entry) && Volatile.Read(ref entry.Tombstoned) != 0;

        /// <summary>Mutable lease counters for one segment.</summary>
        private sealed class Entry
        {
            /// <summary>Outstanding reader leases (atomic).</summary>
            public int Refs;

            /// <summary>Non-zero when new acquires must fail (eviction/migration drain).</summary>
            public int Tombstoned;

            /// <summary>Optional one-shot callback invoked when refs reach zero after tombstone.</summary>
            public Action? OnDrained;

            /// <summary>Completes when refs drain after tombstone (async waiters).</summary>
            public readonly TaskCompletionSource Drained =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }
}
