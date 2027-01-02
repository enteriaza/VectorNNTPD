using System.Collections.Concurrent;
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

        /// <summary>
        /// Identities whose article numbers are assigned and whose covering SQLite insert has not finished.
        /// Lookups wait for that insert so a concurrent replay cannot allocate a second number.
        /// </summary>
        private readonly ConcurrentDictionary<IdentityKey, TaskCompletionSource> _inflight = new(IdentityKeyComparer.Instance);

        /// <summary>
        /// Producer sequences whose fresh assignment has not yet finished persisting.
        /// A second incomplete use of the same sequence is rejected while the first assignment is in flight.
        /// </summary>
        private readonly ConcurrentDictionary<ProducerOperationKey, byte> _inflightOperations = new();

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
        /// Restart rebuild counts only unexpired rows. Finite-retention cleanup recounts unexpired
        /// identities from SQLite so leftover expired rows cannot drive this count negative.
        /// Permanent retention does not recount: a full-table <c>COUNT(*)</c> is a long-lived reader
        /// that prevents WAL checkpoint progress.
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

        /// <summary>Publishes current membership gauges without changing durable state or stating database files.</summary>
        internal void PublishGauges()
        {
            _metrics?.SetMembershipCount(Count);
            _metrics?.SetBloomMemoryBytes(_bloom.MemoryBytes);
            _metrics?.SetBloomComplete(BloomComplete);
            _metrics?.SetMembershipStoreHealthy(IsHealthy);
        }

        /// <summary>Publishes membership database size from the exporter sample path.</summary>
        /// <remarks>
        /// File-length checks stay off membership insert, lookup, expiry, and rebuild so the allocation
        /// path does not perform filesystem I/O merely to refresh gauges.
        /// </remarks>
        internal void PublishFilesystemGauges() => _metrics?.SetMembershipDatabaseBytes(DatabaseBytes);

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

        /// <summary>Gets the absolute membership database path.</summary>
        internal string DatabasePath => _store.DatabasePath;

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
            var lookupStart = _metrics is null ? 0 : Stopwatch.GetTimestamp();
            try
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
            finally
            {
                if (_metrics is not null)
                {
                    _metrics.RecordMembershipLookupDuration(Stopwatch.GetTimestamp() - lookupStart);
                }
            }
        }

        /// <summary>Looks up confirmation fields for callback confirmation.</summary>
        /// <param name="identity">64-byte identity hash used only as the Bloom key.</param>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets.</param>
        /// <param name="confirmation">Stored confirmation fields when lookup succeeds.</param>
        /// <returns><see langword="true"/> when SQLite confirms an unexpired exact identity.</returns>
        internal bool TryGetConfirmation(
            ReadOnlySpan<byte> identity,
            ReadOnlySpan<byte> groupOctets,
            ReadOnlySpan<byte> messageIdOctets,
            out MembershipConfirmation confirmation)
        {
            confirmation = default;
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
            return _store.TryGetConfirmation(groupOctets, messageIdOctets, CutoffUnixMs(), out confirmation);
        }

        /// <summary>
        /// Persists the first catalogue confirmation of each matched membership and the durable article remainder.
        /// </summary>
        /// <param name="marks">Matched identities from one callback batch.</param>
        /// <returns>
        /// Outcomes aligned with <paramref name="marks"/>. Redelivery of an already confirmed identity does not
        /// complete the article again.
        /// </returns>
        internal MembershipConfirmOutcome[] MarkConfirmed(IReadOnlyList<MembershipConfirmMark> marks)
        {
            var confirmStart = _metrics is null ? 0 : Stopwatch.GetTimestamp();
            try
            {
                return _store.MarkConfirmed(marks);
            }
            finally
            {
                if (_metrics is not null)
                {
                    _metrics.RecordMembershipConfirmDuration(Stopwatch.GetTimestamp() - confirmStart);
                }
            }
        }

        /// <summary>
        /// Runs a PASSIVE WAL checkpoint on the membership writer and reports SQLite checkpoint progress.
        /// </summary>
        /// <returns>Busy flag and WAL page counts from <c>PRAGMA wal_checkpoint(PASSIVE)</c>.</returns>
        internal MembershipWalCheckpointResult CheckpointPassive() => _store.CheckpointPassive();

        /// <summary>Counts durable article operations that are not yet fully confirmed.</summary>
        /// <returns>The incomplete article-operation count reconstructed from SQLite.</returns>
        internal long CountIncompleteArticles() => _store.CountIncompleteArticles();

        /// <summary>
        /// Reserves <paramref name="producerId"/> and <paramref name="producerSeq"/> for one fresh assignment.
        /// </summary>
        /// <param name="producerId">Producer identifier.</param>
        /// <param name="producerSeq">Producer sequence.</param>
        /// <returns>
        /// <see langword="true"/> when the sequence is free. <see langword="false"/> when the sequence is
        /// already in flight or still has an incomplete durable remainder.
        /// </returns>
        /// <remarks>
        /// The reservation is process-local. Durable incomplete remainders remain after persist until
        /// every membership is confirmed. Call <see cref="ReleaseProducerSequences"/> after persist,
        /// abandon, or a failed assignment so a later valid retry of the same identity can proceed.
        /// </remarks>
        internal bool TryReserveProducerSequence(ulong producerId, ulong producerSeq)
        {
            var key = new ProducerOperationKey(producerId, producerSeq);
            if (!_inflightOperations.TryAdd(key, 0))
            {
                return false;
            }

            try
            {
                if (_store.HasIncompleteArticleOperation(producerId, producerSeq))
                {
                    _inflightOperations.TryRemove(key, out _);
                    return false;
                }

                return true;
            }
            catch
            {
                _inflightOperations.TryRemove(key, out _);
                throw;
            }
        }

        /// <summary>Releases producer-sequence reservations held by <paramref name="records"/>.</summary>
        /// <param name="records">Fresh memberships whose covering insert or abandon has finished.</param>
        internal void ReleaseProducerSequences(IReadOnlyList<AllocationRecord> records)
        {
            ulong? producerId = null;
            ulong? producerSeq = null;
            foreach (var record in records)
            {
                if (producerId == record.ProducerId && producerSeq == record.ProducerSeq)
                {
                    continue;
                }

                if (producerId is not null)
                {
                    _inflightOperations.TryRemove(new ProducerOperationKey(producerId.Value, producerSeq!.Value), out _);
                }

                producerId = record.ProducerId;
                producerSeq = record.ProducerSeq;
            }

            if (producerId is not null)
            {
                _inflightOperations.TryRemove(new ProducerOperationKey(producerId.Value, producerSeq!.Value), out _);
            }
        }

        /// <summary>Releases one producer-sequence reservation after a failed assignment.</summary>
        /// <param name="producerId">Producer identifier.</param>
        /// <param name="producerSeq">Producer sequence.</param>
        internal void ReleaseProducerSequence(ulong producerId, ulong producerSeq) =>
            _inflightOperations.TryRemove(new ProducerOperationKey(producerId, producerSeq), out _);

        /// <summary>Gets completed insert group-commit transactions.</summary>
        internal long InsertCommits => _store.InsertCommits;

        /// <summary>Gets insert requests covered by completed group-commit transactions.</summary>
        internal long InsertCommitRequests => _store.InsertCommitRequests;

        /// <summary>Gets completed confirmation group-commit transactions.</summary>
        internal long ConfirmCommits => _store.ConfirmCommits;

        /// <summary>Gets confirmation marks covered by completed group-commit transactions.</summary>
        internal long ConfirmCommitMarks => _store.ConfirmCommitMarks;

        /// <summary>Returns whether <paramref name="identity"/> is assigned and waiting for its covering insert.</summary>
        /// <param name="identity">64-byte identity hash.</param>
        /// <returns><see langword="true"/> when a concurrent allocation has not yet finished inserting the identity.</returns>
        internal bool IsInflight(ReadOnlySpan<byte> identity) => _inflight.ContainsKey(new IdentityKey(identity));

        /// <summary>Waits until the covering insert for <paramref name="identity"/> finishes, if it is in flight.</summary>
        /// <param name="identity">64-byte identity hash.</param>
        /// <param name="cancellationToken">Cancels the wait.</param>
        /// <returns>A task that completes when the identity is no longer in flight.</returns>
        internal async Task WaitForInflightAsync(ReadOnlyMemory<byte> identity, CancellationToken cancellationToken)
        {
            if (_inflight.TryGetValue(new IdentityKey(identity.Span), out var completion))
            {
                await completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Registers assigned identities before the covering insert so concurrent lookups wait.</summary>
        /// <param name="records">Newly allocated memberships that are not yet durable.</param>
        internal void RegisterInflight(IReadOnlyList<AllocationRecord> records)
        {
            foreach (var record in records)
            {
                var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (!_inflight.TryAdd(new IdentityKey(record.Identity), completion))
                {
                    throw new InvalidOperationException("Membership identity is already being inserted.");
                }
            }
        }

        /// <summary>Completes in-flight identity waits after the covering insert succeeds or fails.</summary>
        /// <param name="records">Memberships whose insert attempt has finished.</param>
        /// <param name="error">Insert failure, or <see langword="null"/> on success.</param>
        internal void CompleteInflight(IReadOnlyList<AllocationRecord> records, Exception? error)
        {
            foreach (var record in records)
            {
                if (_inflight.TryRemove(new IdentityKey(record.Identity), out var completion))
                {
                    if (error is null)
                    {
                        completion.TrySetResult();
                    }
                    else
                    {
                        completion.TrySetException(error);
                    }
                }
            }
        }

        /// <summary>Adds identities to the Bloom filter and waits for the durable SQLite commit.</summary>
        /// <param name="records">Newly allocated memberships.</param>
        internal void Insert(IReadOnlyList<AllocationRecord> records)
        {
            foreach (var record in records)
            {
                AddToBloom(record.Identity);
            }

            var insertStart = _metrics is null ? 0 : Stopwatch.GetTimestamp();
            var liveAdds = _store.Insert(records, CutoffUnixMs());
            if (_metrics is not null)
            {
                _metrics.RecordMembershipInsertDuration(Stopwatch.GetTimestamp() - insertStart);
            }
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
        /// Permanent retention leaves membership rows in place and does not scan the table to refresh the count.
        /// </remarks>
        internal int Expire()
        {
            if (_retention <= TimeSpan.Zero)
            {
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

        /// <summary>Producer identity and sequence used as an in-flight operation key.</summary>
        private readonly record struct ProducerOperationKey(ulong ProducerId, ulong ProducerSeq);

        /// <summary>Owned 64-byte identity used as an in-flight dictionary key.</summary>
        private readonly struct IdentityKey : IEquatable<IdentityKey>
        {
            /// <summary>Owned identity bytes.</summary>
            private readonly byte[] _bytes;

            /// <summary>Copies <paramref name="identity"/> into an owned key.</summary>
            /// <param name="identity">64-byte identity hash.</param>
            public IdentityKey(ReadOnlySpan<byte> identity)
            {
                _bytes = identity.ToArray();
            }

            /// <inheritdoc />
            public bool Equals(IdentityKey other) => _bytes.AsSpan().SequenceEqual(other._bytes);

            /// <inheritdoc />
            public override bool Equals(object? obj) => obj is IdentityKey other && Equals(other);

            /// <inheritdoc />
            public override int GetHashCode()
            {
                var hash = default(HashCode);
                hash.AddBytes(_bytes);
                return hash.ToHashCode();
            }
        }

        /// <summary>Compares owned identity keys by exact bytes.</summary>
        private sealed class IdentityKeyComparer : IEqualityComparer<IdentityKey>
        {
            /// <summary>Shared comparer instance.</summary>
            internal static readonly IdentityKeyComparer Instance = new();

            /// <inheritdoc />
            public bool Equals(IdentityKey x, IdentityKey y) => x.Equals(y);

            /// <inheritdoc />
            public int GetHashCode(IdentityKey obj) => obj.GetHashCode();
        }
    }
}
