using System.Diagnostics;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Diagnostics;

namespace VectorNNTPD.NumberingService.Allocation
{
    /// <summary>
    /// Bounded-memory membership index: Bloom accelerator in front of the durable SQLite identity store.
    /// </summary>
    /// <remarks>
    /// SQLite is authoritative. The Bloom filter is reconstructable and is never used as a duplicate decision.
    /// A Bloom miss skips SQLite only while <see cref="BloomComplete"/> is true. Identities are added to the
    /// Bloom filter before the covering SQLite commit so a concurrent miss cannot observe a committed row
    /// that the complete filter does not yet contain. Inserts committed during rebuild are added to the
    /// replacement filter before it becomes the serving filter. Permanent retention keeps every committed
    /// identity replayable for the lifetime of the OverviewDB catalogue. A finite test window may still
    /// expire identities; production configuration rejects that window.
    /// </remarks>
    internal sealed class MembershipIndex : IDisposable
    {
        /// <summary>File name of the membership database under the numbering data directory.</summary>
        internal const string DatabaseFileName = "membership.sqlite";

        /// <summary>Durable exact identity store.</summary>
        private readonly MembershipStore _store;

        /// <summary>How long a committed identity remains eligible for duplicate replay.</summary>
        private readonly TimeSpan _retention;

        /// <summary>Configured Bloom memory budget.</summary>
        private readonly long _bloomMemoryBytes;

        /// <summary>Configured Bloom false-positive probability.</summary>
        private readonly double _falsePositiveRate;

        /// <summary>Bounded expiry delete size.</summary>
        private readonly int _cleanupBatchSize;

        /// <summary>Clock used for retention cutoffs.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Optional membership metrics.</summary>
        private readonly NumberingMetrics? _metrics;

        /// <summary>Serving Bloom filter. Replaced atomically during rebuild.</summary>
        private BloomFilter _bloom;

        /// <summary>Replacement filter receiving inserts while a rebuild scan is in progress.</summary>
        private BloomFilter? _rebuilding;

        /// <summary>Serializes rebuild swap against concurrent inserts.</summary>
        private readonly Lock _bloomGate = new();

        /// <summary>Identities committed while a rebuild scan is in progress.</summary>
        private List<byte[]>? _rebuildAdds;

        /// <summary>1 when the serving filter contains every committed unexpired identity.</summary>
        private int _bloomComplete;

        /// <summary>Unexpired membership count maintained from insert, expiry, and rebuild.</summary>
        /// <remarks>
        /// Restart rebuild counts only unexpired rows. Leftover expired rows deleted later must not
        /// drive this count negative, so cleanup recounts unexpired identities from SQLite.
        /// </remarks>
        private long _count;

        /// <summary>Stopwatch timestamp of the last successful Bloom rebuild.</summary>
        private long _lastRebuildTimestamp;

        /// <summary>
        /// Minimum interval between expiry-driven Bloom rebuilds.
        /// Expired identities left in the filter are false positives only; SQLite remains authoritative.
        /// </summary>
        private static readonly long RebuildIntervalTicks = 60 * Stopwatch.Frequency;

        /// <summary>Opens the membership database under <paramref name="dataDirectory"/> and rebuilds the Bloom filter.</summary>
        /// <param name="dataDirectory">Resolved numbering data directory.</param>
        /// <param name="retention">Membership retention window.</param>
        /// <param name="bloomMemoryBytes">Bloom filter memory budget.</param>
        /// <param name="falsePositiveRate">Target Bloom false-positive probability.</param>
        /// <param name="cleanupBatchSize">Maximum rows deleted by one expiry batch.</param>
        /// <param name="timeProvider">Clock used for retention cutoffs.</param>
        /// <param name="metrics">Optional membership metrics.</param>
        internal MembershipIndex(
            string dataDirectory,
            TimeSpan retention,
            long bloomMemoryBytes,
            double falsePositiveRate,
            int cleanupBatchSize,
            TimeProvider timeProvider,
            NumberingMetrics? metrics = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
            ArgumentNullException.ThrowIfNull(timeProvider);
            Directory.CreateDirectory(dataDirectory);
            _store = new MembershipStore(Path.Combine(dataDirectory, DatabaseFileName));
            _retention = retention;
            _bloomMemoryBytes = bloomMemoryBytes;
            _falsePositiveRate = falsePositiveRate;
            _cleanupBatchSize = cleanupBatchSize;
            _timeProvider = timeProvider;
            _metrics = metrics;
            _bloom = new BloomFilter(bloomMemoryBytes, falsePositiveRate);
            RebuildBloom();
            _lastRebuildTimestamp = Stopwatch.GetTimestamp();
            PublishGauges();
        }

        /// <summary>Publishes current membership gauges without changing durable state.</summary>
        internal void PublishGauges()
        {
            _metrics?.SetMembershipCount(Count);
            _metrics?.SetMembershipDatabaseBytes(DatabaseBytes);
            _metrics?.SetBloomMemoryBytes(_bloom.MemoryBytes);
            _metrics?.SetBloomComplete(BloomComplete);
            _metrics?.SetMembershipStoreHealthy(IsHealthy);
        }

        /// <summary>Gets whether new allocation must fail closed.</summary>
        /// <value><see langword="true"/> when the SQLite store is unhealthy.</value>
        internal bool IsExhausted => !_store.IsHealthy;

        /// <summary>Gets whether the durable membership store is currently usable.</summary>
        internal bool IsHealthy => _store.IsHealthy;

        /// <summary>Gets whether a Bloom miss may skip SQLite.</summary>
        internal bool BloomComplete => Volatile.Read(ref _bloomComplete) == 1;

        /// <summary>Gets the configured Bloom memory in bytes.</summary>
        internal long EstimatedBytes => _bloom.MemoryBytes;

        /// <summary>Gets the current unexpired membership count.</summary>
        internal int Count => (int)Math.Min(int.MaxValue, Interlocked.Read(ref _count));

        /// <summary>Gets the Bloom filter currently serving lookups.</summary>
        internal BloomFilter Bloom => Volatile.Read(ref _bloom);

        /// <summary>Gets the on-disk membership database size in bytes.</summary>
        internal long DatabaseBytes => _store.DatabaseBytes();

        /// <summary>Returns the highest stored article number for every group with a membership row.</summary>
        /// <returns>Map of uppercase hex group octets to the maximum article number, including expired rows.</returns>
        internal Dictionary<string, ulong> LoadAllocatedHighByGroup() => _store.LoadAllocatedHighByGroup();

        /// <summary>Looks up a live identity by exact group and Message-ID octets.</summary>
        /// <param name="identity">64-byte identity hash used only as the Bloom key.</param>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets.</param>
        /// <param name="record">The live allocation when lookup succeeds; otherwise <see langword="null"/>.</param>
        /// <returns><see langword="true"/> when SQLite confirms an unexpired exact identity.</returns>
        /// <remarks>
        /// A Bloom negative returns a miss only when the filter is complete. Otherwise SQLite is consulted.
        /// A Bloom positive always verifies the exact octets in SQLite. A false positive cannot discard a new identity.
        /// </remarks>
        internal bool TryGet(ReadOnlySpan<byte> identity, ReadOnlySpan<byte> groupOctets, ReadOnlySpan<byte> messageIdOctets, out AllocationRecord? record)
        {
            record = null;
            var bloom = Volatile.Read(ref _bloom);
            var maybePresent = !BloomComplete || bloom.MayContain(identity);
            if (!maybePresent)
            {
                _metrics?.RecordBloomNegative();
                return false;
            }

            if (BloomComplete)
            {
                _metrics?.RecordBloomPositive();
            }

            _metrics?.RecordSqliteLookup();
            if (!_store.TryGet(groupOctets, messageIdOctets, CutoffUnixMs(), out record) || record is null)
            {
                if (BloomComplete)
                {
                    _metrics?.RecordBloomFalsePositive();
                }

                return false;
            }

            if (!record.GroupOctets.AsSpan().SequenceEqual(groupOctets)
                || !record.MessageIdOctets.AsSpan().SequenceEqual(messageIdOctets))
            {
                record = null;
                return false;
            }

            _metrics?.RecordDuplicateHit();
            return true;
        }

        /// <summary>Looks up article number and generation for callback confirmation.</summary>
        /// <param name="identity">64-byte identity hash used only as the Bloom key.</param>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets.</param>
        /// <param name="articleNumber">Stored article number when lookup succeeds.</param>
        /// <param name="allocationGeneration">Stored allocation generation when lookup succeeds.</param>
        /// <returns><see langword="true"/> when SQLite confirms an unexpired exact identity.</returns>
        internal bool TryGetConfirmation(
            ReadOnlySpan<byte> identity,
            ReadOnlySpan<byte> groupOctets,
            ReadOnlySpan<byte> messageIdOctets,
            out ulong articleNumber,
            out ulong allocationGeneration)
        {
            articleNumber = 0;
            allocationGeneration = 0;
            var bloom = Volatile.Read(ref _bloom);
            if (BloomComplete && !bloom.MayContain(identity))
            {
                _metrics?.RecordBloomNegative();
                return false;
            }

            if (BloomComplete)
            {
                _metrics?.RecordBloomPositive();
            }

            _metrics?.RecordSqliteLookup();
            return _store.TryGetConfirmation(groupOctets, messageIdOctets, CutoffUnixMs(), out articleNumber, out allocationGeneration);
        }

        /// <summary>Adds identities to the Bloom filter and waits for the durable SQLite commit.</summary>
        /// <param name="records">Newly allocated memberships.</param>
        internal void Insert(IReadOnlyList<AllocationRecord> records)
        {
            foreach (var record in records)
            {
                AddToBloom(record.Identity);
            }

            var liveAdds = _store.Insert(records, CutoffUnixMs());
            lock (_bloomGate)
            {
                foreach (var record in records)
                {
                    Volatile.Read(ref _bloom).Add(record.Identity);
                    _rebuilding?.Add(record.Identity);
                    _rebuildAdds?.Add(record.Identity);
                }
            }

            Interlocked.Add(ref _count, liveAdds);
            _metrics?.RecordMembershipInsert(liveAdds);
            PublishGauges();
        }

        /// <summary>Deletes expired identities in bounded batches and rebuilds the Bloom filter on a bounded interval.</summary>
        /// <returns>The number of rows removed.</returns>
        /// <remarks>
        /// Expired identities that remain in the Bloom filter are false-positive candidates only.
        /// SQLite lookup still applies the retention cutoff, so a stale Bloom bit cannot replay an expired identity.
        /// Rebuilding after every cleanup would scan the entire retained population and is not required for correctness.
        /// </remarks>
        internal int Expire()
        {
            if (_retention <= TimeSpan.Zero)
            {
                Interlocked.Exchange(ref _count, _store.CountUnexpired(long.MinValue));
                if (!BloomComplete)
                {
                    RebuildBloom();
                }

                PublishGauges();
                return 0;
            }

            var cutoff = CutoffUnixMs();
            var removed = 0;
            int batch;
            do
            {
                batch = _store.DeleteExpired(cutoff, _cleanupBatchSize);
                removed += batch;
                _metrics?.RecordMembershipCleanup(batch);
            }
            while (batch == _cleanupBatchSize);

            Interlocked.Exchange(ref _count, _store.CountUnexpired(cutoff));
            if (removed > 0)
            {
                var now = Stopwatch.GetTimestamp();
                if (!BloomComplete
                    || Interlocked.Read(ref _count) == 0
                    || now - Volatile.Read(ref _lastRebuildTimestamp) >= RebuildIntervalTicks)
                {
                    RebuildBloom();
                }
            }
            else if (!BloomComplete)
            {
                RebuildBloom();
            }

            PublishGauges();
            return removed;
        }

        /// <summary>Rebuilds the Bloom filter from unexpired SQLite identities without loading AllocationRecords into memory.</summary>
        internal void RebuildBloom()
        {
            var start = Stopwatch.GetTimestamp();
            var replacement = new BloomFilter(_bloomMemoryBytes, _falsePositiveRate);
            lock (_bloomGate)
            {
                _rebuilding = replacement;
                _rebuildAdds = [];
                Volatile.Write(ref _bloomComplete, 0);
            }

            try
            {
                long scanned = 0;
                _store.ScanUnexpiredIdentities(
                    CutoffUnixMs(),
                    identity =>
                    {
                        replacement.Add(identity);
                        scanned++;
                    });
                Interlocked.Exchange(ref _count, scanned);
                lock (_bloomGate)
                {
                    if (_rebuildAdds is not null)
                    {
                        foreach (var identity in _rebuildAdds)
                        {
                            replacement.Add(identity);
                        }
                    }

                    Volatile.Write(ref _bloom, replacement);
                    _rebuilding = null;
                    _rebuildAdds = null;
                    Volatile.Write(ref _bloomComplete, 1);
                    Volatile.Write(ref _lastRebuildTimestamp, Stopwatch.GetTimestamp());
                }

                var elapsed = Stopwatch.GetTimestamp() - start;
                _metrics?.RecordBloomRebuild(elapsed, success: true);
                PublishGauges();
            }
            catch
            {
                lock (_bloomGate)
                {
                    _rebuilding = null;
                    _rebuildAdds = null;
                    Volatile.Write(ref _bloomComplete, 0);
                }

                _metrics?.RecordBloomRebuild(Stopwatch.GetTimestamp() - start, success: false);
                PublishGauges();
                throw;
            }
        }

        /// <summary>Disposes the SQLite store.</summary>
        public void Dispose() => _store.Dispose();

        /// <summary>Adds an identity to the serving filter and to an in-progress rebuild.</summary>
        /// <param name="identity">64-byte identity hash.</param>
        private void AddToBloom(ReadOnlySpan<byte> identity)
        {
            Volatile.Read(ref _bloom).Add(identity);
            lock (_bloomGate)
            {
                _rebuilding?.Add(identity);
            }
        }

        /// <summary>Computes the retention cutoff timestamp.</summary>
        /// <returns>Unix milliseconds at or before which identities are expired.</returns>
        private long CutoffUnixMs() =>
            _retention <= TimeSpan.Zero
                ? long.MinValue
                : _timeProvider.GetUtcNow().ToUnixTimeMilliseconds() - (long)_retention.TotalMilliseconds;
    }
}
