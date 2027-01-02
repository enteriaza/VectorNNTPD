using System.Collections.Concurrent;
using System.Threading.Channels;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Single authoritative local writer for one ownership partition.
    /// </summary>
    /// <remarks>
    /// A successful <see cref="IngestAsync"/> means the expanded non-duplicate records are durable on the local log,
    /// producer-sequence state is durable, and exact duplicates were recognised.
    /// Concurrent batches admitted to the same partition share one writer and one durable commit.
    /// Cancellation before acceptance leaves the batch unwritten. Cancellation after acceptance still observes the durable outcome.
    /// Open acquires an exclusive process writer lock before log recovery. The MySQL generation fence
    /// remains a separate per-append check and does not replace that process exclusion.
    /// </remarks>
    public sealed class OverviewPartition : IAsyncDisposable
    {
        private readonly PartitionOptions _options;
        private readonly DurableAppendLog _log;
        private readonly ExclusiveWriterLock _writerLock;
        private readonly byte[]? _hostedGroupName;
        private readonly IdentityTable _identity = new();
        private readonly LocalServingIndex _serving = new();
        private readonly List<StoredRecord> _records = [];
        private readonly ConcurrentDictionary<uint, byte[]> _groupNames = new();
        private readonly ConcurrentDictionary<string, uint> _groupIds = new(StringComparer.Ordinal);
        private readonly Dictionary<ulong, ProducerSequenceEntry> _producers;
        private readonly ConcurrentDictionary<string, MembershipAssignment> _memberships = new(StringComparer.Ordinal);
        private readonly List<MembershipAssignment> _commitAssignments = [];
        private readonly Dictionary<uint, ulong> _nextArticleNumbers = [];
        private readonly HashSet<string> _groupPendingKeys = new(StringComparer.Ordinal);
        private readonly SemaphoreSlim _commitLock = new(1, 1);
        private readonly Channel<PendingIngest> _ingest;
        private readonly object _admissionGate = new();
        private readonly object _writerGate = new();
        private readonly Dictionary<ulong, ulong> _nextAdmitSeq = [];
        private readonly Dictionary<ulong, List<(ulong First, ulong Last)>> _inFlightProducerRanges = [];
        private TaskCompletionSource? _admitPulse;
        private CatalogueState _catalogue;
        private Task? _writer;
        private Exception? _writerFailure;
        private int _pendingBatches;
        private int _pendingBytes;
        private int _pendingRecords;
        private int _channelDepth;
        private TaskCompletionSource? _admissionPulse;
        private bool _published;
        private bool _closed;
        private ulong _generation;

        private OverviewPartition(
            PartitionOptions options,
            DurableAppendLog log,
            ExclusiveWriterLock writerLock,
            byte[]? hostedGroupName,
            Dictionary<ulong, ProducerSequenceEntry> producers,
            CatalogueState catalogue)
        {
            _options = options;
            _log = log;
            _writerLock = writerLock;
            _hostedGroupName = hostedGroupName;
            _producers = producers;
            _catalogue = catalogue;
            _generation = options.Generation;
            _published = catalogue.Published;
            foreach (var pair in catalogue.NextArticleNumbers)
            {
                _nextArticleNumbers[pair.Key] = pair.Value;
            }

            _ingest = Channel.CreateUnbounded<PendingIngest>(new UnboundedChannelOptions
            {
                SingleReader = true,
                SingleWriter = false,
            });
        }

        /// <summary>True after catalogue finalisation published article numbers.</summary>
        public bool IsPublished => _published;

        /// <summary>
        /// Returns the next producer sequence this partition will accept for <paramref name="producerId"/>.
        /// </summary>
        /// <param name="producerId">Stable producer identity.</param>
        /// <returns>One when the producer is new; otherwise last accepted sequence plus one.</returns>
        public ulong GetNextProducerSeq(ulong producerId)
        {
            if (!_producers.TryGetValue(producerId, out var entry))
            {
                return 1;
            }

            if (entry.LastSeq == ulong.MaxValue)
            {
                throw new OverviewStoreException("Producer sequence overflow.");
            }

            return entry.LastSeq + 1;
        }

        /// <summary>Returns the last accepted producer sequence, or zero when the producer is unknown.</summary>
        /// <param name="producerId">Stable producer identity.</param>
        /// <returns>The last durable accepted sequence, or zero.</returns>
        internal ulong GetLastAcceptedProducerSeq(ulong producerId) =>
            _producers.TryGetValue(producerId, out var entry) ? entry.LastSeq : 0UL;

        /// <summary>
        /// True when a prepare sidecar or a durable identity without a producer assignment remains.
        /// </summary>
        internal bool HasAmbiguousDurableState()
        {
            if (DurableFileStore.TryRead(PreparePath) is not null)
            {
                return true;
            }

            for (var i = 0; i < _records.Count; i++)
            {
                var record = _records[i];
                var payload = ReadPayload(record.LogSeq);
                if (!_memberships.ContainsKey(MembershipKey(payload.GroupId, payload.MessageId)))
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>
        /// Evaluates durable drain completion and persists it when every eligible sequence is committed.
        /// </summary>
        /// <returns>The observed drain status after the evaluation.</returns>
        internal async Task<OverviewDbDrainEvaluation> TryCompleteDrainAsync()
        {
            if (_options.Placement is null)
            {
                return OverviewDbDrainEvaluation.NotApplicable;
            }

            var live = await _options.Placement.GetPartitionAsync(_options.PartitionId).ConfigureAwait(false);
            if (live.State != OverviewDbPartitionState.Sealed)
            {
                return OverviewDbDrainEvaluation.Open;
            }

            if (live.DrainState == OverviewDbDrainState.Complete)
            {
                return OverviewDbDrainEvaluation.Complete;
            }

            await _commitLock.WaitAsync().ConfigureAwait(false);
            IOverviewDbAppendFence? fence = null;
            try
            {
                live = await _options.Placement.GetPartitionAsync(_options.PartitionId).ConfigureAwait(false);
                if (live.DrainState == OverviewDbDrainState.Complete)
                {
                    return OverviewDbDrainEvaluation.Complete;
                }

                if (live.State != OverviewDbPartitionState.Sealed || live.DrainState != OverviewDbDrainState.Draining)
                {
                    return OverviewDbDrainEvaluation.Open;
                }

                _generation = live.Generation;
                try
                {
                    fence = await _options.Placement.AcquireAppendFenceAsync(
                        _options.PartitionId,
                        _generation,
                        CancellationToken.None).ConfigureAwait(false);
                }
                catch (OverviewDbPlacementException ex) when (ex.Message.Contains("drain is complete", StringComparison.OrdinalIgnoreCase))
                {
                    return OverviewDbDrainEvaluation.Complete;
                }

                await ConfirmAppendFenceAsync(fence).ConfigureAwait(false);

                if (HasAmbiguousDurableState())
                {
                    return OverviewDbDrainEvaluation.BlockedAmbiguous;
                }

                var streams = await _options.Placement.GetProducerStreamsAsync(_options.PartitionId).ConfigureAwait(false);
                var pending = false;
                for (var i = 0; i < streams.Length; i++)
                {
                    if (GetLastAcceptedProducerSeq(streams[i].ProducerId) < streams[i].LastAssignedSeq)
                    {
                        pending = true;
                        break;
                    }
                }

                if (pending)
                {
                    var grantCoversNext = live.GrantHigh is { } grantHigh
                        && live.NextArticleNumber != 0
                        && live.NextArticleNumber <= grantHigh;
                    return grantCoversNext
                        ? OverviewDbDrainEvaluation.BlockedSequence
                        : OverviewDbDrainEvaluation.BlockedGrant;
                }

                await ConfirmAppendFenceAsync(fence).ConfigureAwait(false);
                var completed = await _options.Placement.MarkDrainCompleteAsync(
                    _options.PartitionId,
                    live.Generation).ConfigureAwait(false);
                return completed.DrainState == OverviewDbDrainState.Complete
                    ? OverviewDbDrainEvaluation.Complete
                    : OverviewDbDrainEvaluation.BlockedAmbiguous;
            }
            finally
            {
                if (fence is not null)
                {
                    await fence.DisposeAsync().ConfigureAwait(false);
                }

                _commitLock.Release();
            }
        }

        /// <summary>Stable partition identity.</summary>
        public ulong PartitionId => _options.PartitionId;

        /// <summary>Last log sequence included in a completed local acknowledgement.</summary>
        public ulong LastCommittedLogSeq => _catalogue.LastCommittedLogSeq;

        /// <summary>Recovered or ingested records in log order.</summary>
        public int RecordCount => _records.Count;

        /// <summary>
        /// Returns every recovered membership that has a durable article-number assignment.
        /// </summary>
        /// <returns>Independent membership copies ordered by log sequence.</returns>
        /// <exception cref="OverviewStoreException">
        /// Thrown when a recovered membership is missing a canonical group name or a durable article number.
        /// </exception>
        /// <remarks>
        /// The snapshot is taken from recovered in-memory state derived from the partition log,
        /// <c>catalogue.ovct</c>, and <c>memberships.ovma</c>. It does not allocate article numbers
        /// and does not treat a locator record as membership authority.
        /// </remarks>
        public OverviewPartitionMembership[] ListMemberships()
        {
            lock (_writerGate)
            {
                var memberships = new List<OverviewPartitionMembership>(_records.Count);
                var committed = _catalogue.LastCommittedLogSeq;
                for (var i = 0; i < _records.Count; i++)
                {
                    var record = _records[i];
                    if (record.LogSeq > committed)
                    {
                        continue;
                    }

                    if (record.ArticleNumber == 0)
                    {
                        throw new OverviewStoreException(
                            "Partition membership is missing a durable article number. Rebuild fails closed.");
                    }

                    if (!_groupNames.TryGetValue(record.GroupId, out var groupName))
                    {
                        throw new OverviewStoreException(
                            "Partition membership is missing a canonical newsgroup name. Rebuild fails closed.");
                    }

                    memberships.Add(new OverviewPartitionMembership
                    {
                        Newsgroup = groupName.ToArray(),
                        MessageId = record.MessageId.ToArray(),
                        ArticleNumber = record.ArticleNumber,
                    });
                }

                return [.. memberships];
            }
        }

        /// <summary>Serving-query counters used to prove indexed lookup paths.</summary>
        internal LocalServingIndex ServingIndex => _serving;

        /// <summary>Clears serving-query counters.</summary>
        internal void ResetServingCounters() => _serving.ResetCounters();

        /// <summary>
        /// Captures admitted unfinished work and writer-queue depth for benchmark sampling.
        /// </summary>
        /// <returns>The current admission and queue snapshot.</returns>
        /// <remarks>
        /// Production ingestion does not call this method. It does not change admission, linger, or acknowledgement.
        /// </remarks>
        internal PartitionQueueSnapshot GetQueueSnapshot()
        {
            lock (_admissionGate)
            {
                return new PartitionQueueSnapshot(_pendingBatches, _pendingRecords, _pendingBytes, Volatile.Read(ref _channelDepth));
            }
        }

        /// <summary>
        /// Opens or creates the partition, recovers the log, and rebuilds catalogue state.
        /// </summary>
        /// <param name="options">Partition configuration.</param>
        /// <returns>The opened partition.</returns>
        /// <exception cref="OverviewStoreException">
        /// Thrown when exclusive writer ownership cannot be established, or when recovery fails closed.
        /// </exception>
        /// <remarks>
        /// Exclusive ownership is acquired on <c>writer.ovlk</c> before the log is recovered.
        /// When a placement catalogue is supplied, the live owner check runs first and is not a process lease.
        /// </remarks>
        public static async Task<OverviewPartition> OpenAsync(PartitionOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            if (options.MaxPendingBatches < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "MaxPendingBatches must be at least 1.");
            }

            if (options.MaxPendingBytes < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "MaxPendingBytes must be at least 1.");
            }

            byte[]? hostedGroupName = null;
            if (options.Placement is not null)
            {
                var owner = await options.Placement.EnsureLocalOwnerAsync(options.PartitionId).ConfigureAwait(false);
                var newsgroup = await options.Placement.GetNewsgroupAsync(owner.NewsgroupId).ConfigureAwait(false);
                hostedGroupName = newsgroup.Name.ToArray();
                options = new PartitionOptions
                {
                    Directory = options.Directory,
                    PartitionId = options.PartitionId,
                    MaxPendingRecords = options.MaxPendingRecords,
                    CommitInterval = options.CommitInterval,
                    MaxSegmentBytes = options.MaxSegmentBytes,
                    MaxPendingBatches = options.MaxPendingBatches,
                    MaxPendingBytes = options.MaxPendingBytes,
                    Clock = options.Clock,
                    Storage = options.Storage,
                    CommitTrace = options.CommitTrace,
                    Placement = options.Placement,
                    Generation = owner.Generation,
                };
            }

            Directory.CreateDirectory(options.Directory);
            ExclusiveWriterLock writerLock;
            try
            {
                writerLock = ExclusiveWriterLock.Acquire(options.Directory);
            }
            catch (IOException ex)
            {
                throw new OverviewStoreException("Exclusive partition writer ownership could not be established. Open fails closed.", ex);
            }

            DurableAppendLog? log = null;
            try
            {
                var logDirectory = Path.Combine(options.Directory, "log");
                log = await DurableAppendLog.OpenAsync(new AppendLogOptions
                {
                    Directory = logDirectory,
                    PartitionId = options.PartitionId,
                    MaxPendingRecords = options.MaxPendingRecords,
                    CommitInterval = TimeSpan.Zero,
                    MaxSegmentBytes = options.MaxSegmentBytes,
                    Clock = options.Clock,
                    Storage = options.Storage,
                }).ConfigureAwait(false);

                var producers = LoadProducers(options);
                var catalogue = LoadCatalogue(options);
                catalogue = ApplyCatalogueJournal(options, catalogue);
                var partition = new OverviewPartition(options, log, writerLock, hostedGroupName, producers, catalogue);
                partition.LoadGroups();
                partition.LoadMemberships();
                partition.ReplayMembershipJournal();
                partition.RebuildFromLog();
                partition.RebuildServingIndexes();
                await partition.CompletePrepareAsync().ConfigureAwait(false);
                await partition.RepairPublishedNumbersAsync().ConfigureAwait(false);
                partition.RebuildServingIndexes();
                partition.VerifyOrRebuildDerivedIndexes();
                partition.StartWriter();
                await partition.TryCompleteDrainAsync().ConfigureAwait(false);
                return partition;
            }
            catch
            {
                if (log is not null)
                {
                    await log.DisposeAsync().ConfigureAwait(false);
                }

                writerLock.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Ingests one validated batch through the local partition writer.
        /// </summary>
        /// <param name="batch">Producer batch.</param>
        /// <param name="cancellationToken">Cancels only until the batch is accepted.</param>
        /// <returns>The durable ingest receipt.</returns>
        public async Task<IngestReceipt> IngestAsync(IngestionBatch batch, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(batch);
            cancellationToken.ThrowIfCancellationRequested();
            ThrowIfClosed();

            var encoded = EncodeBatch(batch);
            var batchCrc = Crc32C.Compute(encoded);
            RegisterInFlightProducerRange(batch);
            try
            {
                await PrepareDrainEligibilityAsync(batch, cancellationToken).ConfigureAwait(false);
                await AdmitAsync(encoded.Length, batch.Records.Length, cancellationToken).ConfigureAwait(false);
                var admittedSequence = false;
                try
                {
                    ThrowIfWriterFailed();
                    admittedSequence = await WaitForProducerAdmitAsync(batch, cancellationToken).ConfigureAwait(false);
                    var pending = new PendingIngest(batch, batchCrc, cancellationToken, _options.CommitTrace is null ? 0L : PartitionCommitTrace.Start());
                    Interlocked.Increment(ref _channelDepth);
                    if (!_ingest.Writer.TryWrite(pending))
                    {
                        Interlocked.Decrement(ref _channelDepth);
                        pending.Abandon();
                        ThrowIfWriterFailed();
                        throw new OverviewStoreException("The partition is closed.");
                    }

                    var receipt = await pending.Completion.Task.ConfigureAwait(false);
                    await TryCompleteDrainAsync().ConfigureAwait(false);
                    return receipt;
                }
                catch
                {
                    if (admittedSequence)
                    {
                        RewindProducerAdmit(batch.ProducerId);
                    }

                    throw;
                }
                finally
                {
                    ReleaseAdmission(encoded.Length, batch.Records.Length);
                }
            }
            finally
            {
                UnregisterInFlightProducerRange(batch);
            }
        }

        /// <summary>
        /// Publishes the catalogue after every membership already carries a NumberingService article number.
        /// </summary>
        /// <returns>A task that completes after publication is durable.</returns>
        public async Task FinaliseAsync()
        {
            ThrowIfClosed();
            await _commitLock.WaitAsync().ConfigureAwait(false);
            IOverviewDbAppendFence? fence = null;
            try
            {
                ThrowIfClosed();
                ThrowIfWriterLockLost();
                fence = await AcquireAppendFenceAsync().ConfigureAwait(false);
                await ConfirmAppendFenceAsync(fence).ConfigureAwait(false);
                if (_published)
                {
                    return;
                }

                for (var i = 0; i < _records.Count; i++)
                {
                    if (_records[i].ArticleNumber == 0)
                    {
                        throw new OverviewStoreException("Catalogue publication requires NumberingService article numbers.");
                    }
                }

                _published = true;
                PersistCatalogue(_catalogue.LastCommittedLogSeq);
                RebuildServingIndexes();
                PersistIdentity();
                PersistArticleIndex();
                await ConfirmAppendFenceAsync(fence).ConfigureAwait(false);
            }
            finally
            {
                if (fence is not null)
                {
                    await fence.DisposeAsync().ConfigureAwait(false);
                }

                _commitLock.Release();
            }
        }

        /// <summary>Looks up one numbered record by newsgroup name and article number.</summary>
        /// <param name="groupName">Canonical newsgroup name octets.</param>
        /// <param name="articleNumber">Local article number.</param>
        /// <returns>The hit, or null when the record is absent or unpublished.</returns>
        public OverviewHit? TryGetByArticleNumber(ReadOnlySpan<byte> groupName, ulong articleNumber)
        {
            if (!_published || articleNumber == 0 || articleNumber > OverviewDbLimits.MaxArticleNumber || !TryGetGroupId(groupName, out var groupId))
            {
                return null;
            }

            return _serving.TryGetLogSeq(groupId, articleNumber, out var logSeq) ? ToHit(logSeq, articleNumber) : null;
        }

        /// <summary>Looks up one record by newsgroup name and exact Message-ID octets.</summary>
        /// <param name="groupName">Canonical newsgroup name octets.</param>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <returns>The hit, or null when the identity is absent.</returns>
        /// <remarks>
        /// After publication the lookup uses a complete serving-index snapshot.
        /// A concurrent ingest rebuild cannot make a durable numbered membership disappear from that snapshot.
        /// </remarks>
        public OverviewHit? TryGetByMessageId(ReadOnlySpan<byte> groupName, ReadOnlySpan<byte> messageId)
        {
            if (!TryGetGroupId(groupName, out var groupId))
            {
                return null;
            }

            if (_published)
            {
                var candidates = _serving.FindIdentityCandidates(Fingerprint.Compute(messageId), groupId);
                for (var i = 0; i < candidates.Length; i++)
                {
                    if (!_serving.TryGetLogSeq(groupId, candidates[i], out var logSeq))
                    {
                        continue;
                    }

                    var payload = ReadPayload(logSeq);
                    if (payload.GroupId == groupId && payload.MessageId.AsSpan().SequenceEqual(messageId))
                    {
                        return ToHit(payload, candidates[i]);
                    }
                }

                return null;
            }

            var stored = _identity.Find(groupId, messageId);
            return stored is null ? null : ToHit(stored.LogSeq, stored.ArticleNumber);
        }

        /// <summary>Returns the original producer assignment for a durable membership, or null when unknown.</summary>
        /// <param name="groupName">Canonical newsgroup name octets.</param>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <returns>The original assignment, or null when the identity has no recorded assignment.</returns>
        internal MembershipAssignment? TryGetMembershipAssignment(ReadOnlySpan<byte> groupName, ReadOnlySpan<byte> messageId)
        {
            if (!TryGetGroupId(groupName, out var groupId))
            {
                return null;
            }

            return _memberships.TryGetValue(MembershipKey(groupId, messageId), out var assignment) ? assignment : null;
        }

        /// <summary>Returns numbered overview records for an inclusive article-number range.</summary>
        /// <param name="groupName">Canonical newsgroup name octets.</param>
        /// <param name="firstArticleNumber">First article number, inclusive.</param>
        /// <param name="lastArticleNumber">Last article number, inclusive.</param>
        /// <returns>Hits in article-number order.</returns>
        public OverviewHit[] QueryRange(ReadOnlySpan<byte> groupName, ulong firstArticleNumber, ulong lastArticleNumber) =>
            QueryRange(groupName, firstArticleNumber, lastArticleNumber, int.MaxValue);

        /// <summary>Returns a bounded inclusive article-number window in article-number order.</summary>
        /// <param name="groupName">Canonical newsgroup name octets.</param>
        /// <param name="firstArticleNumber">First article number, inclusive.</param>
        /// <param name="lastArticleNumber">Last article number, inclusive.</param>
        /// <param name="maxCount">Maximum hits to return.</param>
        /// <returns>Hits in article-number order.</returns>
        public OverviewHit[] QueryRange(ReadOnlySpan<byte> groupName, ulong firstArticleNumber, ulong lastArticleNumber, int maxCount)
        {
            if (!_published || !TryGetGroupId(groupName, out var groupId) || lastArticleNumber < firstArticleNumber)
            {
                return [];
            }

            if (maxCount < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(maxCount), "Range window must contain at least one hit.");
            }

            var entries = _serving.QueryRange(groupId, firstArticleNumber, lastArticleNumber, maxCount);
            var hits = new OverviewHit[entries.Length];
            for (var i = 0; i < entries.Length; i++)
            {
                hits[i] = ToHit(entries[i].LogSeq, entries[i].ArticleNumber);
            }

            return hits;
        }

        /// <summary>Resolves a previously ingested newsgroup name to its stable identity.</summary>
        /// <param name="groupName">Canonical newsgroup name octets.</param>
        /// <param name="groupId">Assigned identity on success.</param>
        /// <returns><see langword="true"/> when the group is known.</returns>
        public bool TryGetGroupId(ReadOnlySpan<byte> groupName, out uint groupId) =>
            _groupIds.TryGetValue(Convert.ToHexString(groupName), out groupId);

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            _closed = true;
            PulseAdmission();
            _ingest.Writer.TryComplete();
            if (_writer is not null)
            {
                await _writer.ConfigureAwait(false);
            }

            // A failed writer may have applied unacknowledged in-memory records. Recovery
            // must replay the durable log and journals rather than compacting that state.
            bool writerFailed;
            lock (_writerGate)
            {
                writerFailed = _writerFailure is not null;
            }

            if (!writerFailed)
            {
                CheckpointSidecars();
            }

            await _log.DisposeAsync().ConfigureAwait(false);
            _writerLock.Dispose();
            _commitLock.Dispose();
        }

        private void StartWriter()
        {
            _writer = Task.Run(WriterLoopAsync);
        }

        private async Task WriterLoopAsync()
        {
            var group = new List<PendingIngest>();
            try
            {
                while (await _ingest.Reader.WaitToReadAsync().ConfigureAwait(false))
                {
                    group.Clear();
                    if (!TryReadQueued(out var first))
                    {
                        continue;
                    }

                    if (!first.TryAccept())
                    {
                        first.Completion.TrySetCanceled(first.CancellationToken);
                        continue;
                    }

                    group.Add(first);
                    LingerTimingSample? linger = null;
                    if (_options.CommitTrace is not null)
                    {
                        var accept = PartitionCommitTrace.Start();
                        linger = new LingerTimingSample
                        {
                            FirstAdmitTimestamp = first.AdmitTimestamp,
                            FirstAcceptTimestamp = accept,
                            ConfiguredIntervalMs = _options.CommitInterval.TotalMilliseconds,
                        };
                    }

                    var fillStart = linger is null ? 0L : linger.FirstAcceptTimestamp;
                    var reason = await FillGroupAsync(group, linger).ConfigureAwait(false);
                    var fillMs = linger is null ? 0.0 : PartitionCommitTrace.ElapsedMs(fillStart);
                    var commitStart = linger is null ? 0L : PartitionCommitTrace.Start();
                    if (linger is not null)
                    {
                        linger.CommitStartTimestamp = commitStart;
                    }

                    var expanded = await CommitGroupAsync(group).ConfigureAwait(false);
                    if (_options.CommitTrace is not null && expanded >= 0)
                    {
                        var commitMs = PartitionCommitTrace.ElapsedMs(commitStart);
                        _options.CommitTrace.Record(new PartitionCommitSample(
                            CountRecords(group),
                            group.Count,
                            expanded,
                            reason,
                            fillMs,
                            commitMs));
                        if (linger is not null)
                        {
                            linger.CommitCompleteTimestamp = PartitionCommitTrace.Start();
                            _options.CommitTrace.RecordLinger(linger);
                        }
                    }

                    group.Clear();
                }
            }
            catch (Exception ex)
            {
                FailWriter(ex, group);
                while (TryReadQueued(out var leftover))
                {
                    leftover.Completion.TrySetException(WrapWriterFailure(ex));
                }
            }
        }

        private async Task<GroupCloseReason> FillGroupAsync(List<PendingIngest> group, LingerTimingSample? linger)
        {
            DrainQueued(group, linger);
            if (CountRecords(group) >= _options.MaxPendingRecords)
            {
                CloseLinger(linger);
                return GroupCloseReason.MaxRecords;
            }

            if (_options.MaxPendingRecords == 1 || _options.CommitInterval <= TimeSpan.Zero)
            {
                CloseLinger(linger);
                return GroupCloseReason.Immediate;
            }

            using var interval = new CancellationTokenSource();
            var timerStart = linger is null ? 0L : PartitionCommitTrace.Start();
            if (linger is not null)
            {
                linger.TimerWaitStartTimestamp = timerStart;
                linger.DeadlineTimestamp = timerStart + PartitionCommitTrace.TicksFromMs(_options.CommitInterval.TotalMilliseconds);
            }

            var delay = _options.Clock.DelayAsync(_options.CommitInterval, interval.Token);
            var reason = GroupCloseReason.LingerExpired;
            while (CountRecords(group) < _options.MaxPendingRecords)
            {
                if (TryReadQueued(out var next))
                {
                    TryAddAccepted(group, next, linger);
                    continue;
                }

                var read = _ingest.Reader.WaitToReadAsync().AsTask();
                var completed = await Task.WhenAny(read, delay).ConfigureAwait(false);
                if (completed == delay)
                {
                    if (linger is not null)
                    {
                        linger.TimerWaitCompleteTimestamp = PartitionCommitTrace.Start();
                    }

                    reason = GroupCloseReason.LingerExpired;
                    break;
                }

                if (!await read.ConfigureAwait(false))
                {
                    reason = GroupCloseReason.ChannelClosed;
                    break;
                }
            }

            if (CountRecords(group) >= _options.MaxPendingRecords)
            {
                reason = GroupCloseReason.MaxRecords;
            }

            var gapWait = _options.Clock.DelayAsync(_options.CommitInterval, CancellationToken.None);
            while (HasProducerSequenceGap(group) && CountRecords(group) < _options.MaxPendingRecords)
            {
                if (TryReadQueued(out var missing))
                {
                    TryAddAccepted(group, missing, linger);
                    continue;
                }

                var gapRead = _ingest.Reader.WaitToReadAsync().AsTask();
                var gapCompleted = await Task.WhenAny(gapRead, gapWait).ConfigureAwait(false);
                if (gapCompleted == gapWait)
                {
                    break;
                }

                if (!await gapRead.ConfigureAwait(false))
                {
                    reason = GroupCloseReason.ChannelClosed;
                    break;
                }
            }

            interval.Cancel();
            try
            {
                await delay.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }

            CloseLinger(linger);
            return reason;
        }

        private void CloseLinger(LingerTimingSample? linger)
        {
            if (linger is not null)
            {
                linger.CloseTimestamp = PartitionCommitTrace.Start();
                linger.ChannelDepthAtClose = Volatile.Read(ref _channelDepth);
            }
        }

        private bool TryReadQueued(out PendingIngest pending)
        {
            if (!_ingest.Reader.TryRead(out var next))
            {
                pending = null!;
                return false;
            }

            pending = next;
            Interlocked.Decrement(ref _channelDepth);
            return true;
        }

        private void DrainQueued(List<PendingIngest> group, LingerTimingSample? linger)
        {
            while (CountRecords(group) < _options.MaxPendingRecords && TryReadQueued(out var next))
            {
                TryAddAccepted(group, next, linger);
            }
        }

        private static void TryAddAccepted(List<PendingIngest> group, PendingIngest pending, LingerTimingSample? linger)
        {
            if (!pending.TryAccept())
            {
                pending.Completion.TrySetCanceled(pending.CancellationToken);
                return;
            }

            group.Add(pending);
            linger?.ArrivalTimestamps.Add(PartitionCommitTrace.Start());
        }

        private static int CountRecords(List<PendingIngest> group)
        {
            var count = 0;
            for (var i = 0; i < group.Count; i++)
            {
                count += group[i].Batch.Records.Length;
            }

            return count;
        }

        private async Task<int> CommitGroupAsync(List<PendingIngest> group)
        {
            await _commitLock.WaitAsync().ConfigureAwait(false);
            IOverviewDbAppendFence? fence = null;
            try
            {
                ThrowIfWriterFailed();
                ThrowIfWriterLockLost();
                fence = await AcquireAppendFenceAsync().ConfigureAwait(false);
                await ConfirmAppendFenceAsync(fence).ConfigureAwait(false);
                _groupPendingKeys.Clear();
                _commitAssignments.Clear();
                group.Sort(ComparePendingProducerSequence);
                var work = new List<PreparedIngest>(group.Count);
                var provisional = new Dictionary<ulong, ulong>();
                for (var i = 0; i < group.Count; i++)
                {
                    var pending = group[i];
                    try
                    {
                        if (TryIdempotentRetry(pending.Batch, pending.BatchCrc, out var retry))
                        {
                            pending.Completion.TrySetResult(retry);
                            continue;
                        }

                        await VerifyDrainEligibilityAsync(pending.Batch).ConfigureAwait(false);
                        EnforceProducerSequence(pending.Batch, provisional);
                        provisional[pending.Batch.ProducerId] = LastProducerSeq(pending.Batch);
                        var batchExpansions = ExpandNewRecords(pending.Batch, out var duplicates);
                        work.Add(new PreparedIngest(pending, batchExpansions, duplicates));
                    }
                    catch (OverviewStoreException ex)
                    {
                        pending.Completion.TrySetException(ex);
                    }
                }

                if (work.Count == 0)
                {
                    return -1;
                }

                var firstLogSeq = work.Exists(item => item.Expansions.Count > 0) ? _log.NextLogSequence : 0UL;
                var recordCount = 0;
                for (var i = 0; i < work.Count; i++)
                {
                    recordCount += work[i].Expansions.Count;
                }

                var leader = work[0];
                var assignedNumbers = new List<ulong>(recordCount);
                for (var i = 0; i < work.Count; i++)
                {
                    for (var e = 0; e < work[i].Expansions.Count; e++)
                    {
                        assignedNumbers.Add(work[i].Expansions[e].ArticleNumber);
                    }
                }

                var prepare = new PrepareRecord
                {
                    PartitionId = _options.PartitionId,
                    ProducerId = leader.Pending.Batch.ProducerId,
                    FirstProducerSeq = leader.Pending.Batch.FirstProducerSeq,
                    LastProducerSeq = LastProducerSeq(leader.Pending.Batch),
                    FirstLogSeq = firstLogSeq,
                    RecordCount = (uint)recordCount,
                    BatchCrc = leader.Pending.BatchCrc,
                    ArticleNumbers = [.. assignedNumbers],
                };
                DurableFileStore.WriteAtomic(PreparePath, SidecarCodec.EncodePrepare(prepare), _options.Storage);

                var expansions = new List<LogPayload>(recordCount);
                for (var i = 0; i < work.Count; i++)
                {
                    expansions.AddRange(work[i].Expansions);
                }

                var receipts = new AppendReceipt[expansions.Count];
                if (expansions.Count > 0)
                {
                    var tasks = new Task<AppendReceipt>[expansions.Count];
                    for (var i = 0; i < expansions.Count; i++)
                    {
                        tasks[i] = _log.AppendAsync(expansions[i], CancellationToken.None).AsTask();
                    }

                    var completed = await Task.WhenAll(tasks).ConfigureAwait(false);
                    completed.CopyTo(receipts, 0);
                    var previousCount = _records.Count;
                    ApplyAppended(expansions, receipts);
                    if (_published)
                    {
                        AppendServingIndexes(previousCount);
                    }
                }

                var receiptIndex = 0;
                for (var i = 0; i < work.Count; i++)
                {
                    var item = work[i];
                    RememberProducer(item.Pending.Batch.ProducerId, LastProducerSeq(item.Pending.Batch), item.Pending.BatchCrc);
                    var itemFirst = item.Expansions.Count == 0 ? 0UL : receipts[receiptIndex].LogSeq;
                    var itemLast = item.Expansions.Count == 0 ? 0UL : receipts[receiptIndex + item.Expansions.Count - 1].LogSeq;
                    receiptIndex += item.Expansions.Count;
                    item.Receipt = new IngestReceipt(itemFirst, itemLast, item.Expansions.Count, item.Duplicates, idempotentRetry: false);
                }

                PersistProducerState();
                PersistMembershipAssignments(snapshot: false);
                PersistCatalogue(recordCount == 0 ? _catalogue.LastCommittedLogSeq : receipts[^1].LogSeq, snapshot: false);
                DurableFileStore.DeleteIfExists(PreparePath, _options.Storage);
                await ConfirmAppendFenceAsync(fence).ConfigureAwait(false);
                ThrowIfWriterLockLost();
                for (var i = 0; i < work.Count; i++)
                {
                    work[i].Pending.Completion.TrySetResult(work[i].Receipt);
                }

                return recordCount;
            }
            catch (Exception ex)
            {
                var wrapped = WrapWriterFailure(ex);
                for (var i = 0; i < group.Count; i++)
                {
                    group[i].Completion.TrySetException(wrapped);
                }

                throw wrapped;
            }
            finally
            {
                if (fence is not null)
                {
                    await fence.DisposeAsync().ConfigureAwait(false);
                }

                _commitLock.Release();
            }
        }

        private void FailWriter(Exception error, List<PendingIngest> group)
        {
            var wrapped = WrapWriterFailure(error);
            lock (_writerGate)
            {
                _writerFailure = wrapped;
            }

            for (var i = 0; i < group.Count; i++)
            {
                group[i].Completion.TrySetException(wrapped);
            }
        }

        private void ThrowIfWriterFailed()
        {
            lock (_writerGate)
            {
                if (_writerFailure is not null)
                {
                    throw new OverviewStoreException("The partition writer has failed and must be reopened.", _writerFailure);
                }
            }
        }

        private static Exception WrapWriterFailure(Exception error) =>
            error as OverviewStoreException ?? new OverviewStoreException("The partition writer failed.", error);

        private string GroupsPath => Path.Combine(_options.Directory, "groups.ovgd");

        private string ProducersPath => Path.Combine(_options.Directory, "producers.ovps");

        private string CataloguePath => Path.Combine(_options.Directory, "catalogue.ovct");

        private string PreparePath => Path.Combine(_options.Directory, "prepare.ovpr");

        private string IdentityPath => Path.Combine(_options.Directory, "identity.ovix");

        private string ArticleIndexPath => Path.Combine(_options.Directory, "articles.ovan");

        private string MembershipsPath => Path.Combine(_options.Directory, "memberships.ovma");

        private void LoadGroups()
        {
            var bytes = DurableFileStore.TryRead(GroupsPath);
            if (bytes is null)
            {
                return;
            }

            foreach (var group in SidecarCodec.DecodeGroups(bytes))
            {
                _groupNames[group.GroupId] = group.Name;
                _groupIds[Convert.ToHexString(group.Name)] = group.GroupId;
            }
        }

        private void RebuildFromLog()
        {
            var assignments = new Dictionary<(uint GroupId, ulong LogSeq), ulong>();
            var assignedNumbers = new HashSet<(uint GroupId, ulong ArticleNumber)>();
            for (var i = 0; i < _catalogue.Assignments.Length; i++)
            {
                var assignment = _catalogue.Assignments[i];
                if (!assignments.TryAdd((assignment.GroupId, assignment.LogSeq), assignment.ArticleNumber)
                    || !assignedNumbers.Add((assignment.GroupId, assignment.ArticleNumber)))
                {
                    throw new OverviewStoreException("Duplicate article number in the durable catalogue. Recovery fails closed.");
                }
            }

            var recoveredCount = _log.RecordCount;
            for (var i = 0; i < recoveredCount; i++)
            {
                var logSeq = (ulong)i + 1;
                var payload = ReadPayload(logSeq);
                if (!_groupNames.ContainsKey(payload.GroupId))
                {
                    throw new OverviewStoreException($"Log record {payload.LogSeq} references unknown group {payload.GroupId}.");
                }

                assignments.TryGetValue((payload.GroupId, payload.LogSeq), out var articleNumber);
                AddStored(payload, articleNumber);
            }

            var recoveredLast = _records.Count == 0 ? 0UL : _records[^1].LogSeq;
            if (_catalogue.LastCommittedLogSeq > recoveredLast)
            {
                throw new OverviewStoreException("Catalogue commit watermark is ahead of the recovered log. Recovery fails closed.");
            }
        }

        private async Task CompletePrepareAsync()
        {
            var bytes = DurableFileStore.TryRead(PreparePath);
            if (bytes is null)
            {
                return;
            }

            var prepare = SidecarCodec.DecodePrepare(bytes);
            if (prepare.PartitionId != _options.PartitionId)
            {
                throw new OverviewStoreException("Prepare sidecar partition identity does not match.");
            }

            var nextSeq = _log.NextLogSequence;
            if (prepare.RecordCount == 0)
            {
                CompletePrepareProducer(prepare);
                ApplyPreparedArticleNumbers(prepare);
                if (_published)
                {
                    PersistCatalogue(_catalogue.LastCommittedLogSeq);
                    RebuildServingIndexes();
                    PersistIdentity();
                    PersistArticleIndex();
                }

                DurableFileStore.DeleteIfExists(PreparePath, _options.Storage);
                return;
            }

            var expectedEnd = prepare.FirstLogSeq + prepare.RecordCount;
            if (nextSeq == prepare.FirstLogSeq)
            {
                DurableFileStore.DeleteIfExists(PreparePath, _options.Storage);
                return;
            }

            if (nextSeq != expectedEnd)
            {
                throw new OverviewStoreException("Prepare sidecar does not match the recovered log. Recovery fails closed.");
            }

            CompletePrepareProducer(prepare);
            ApplyPreparedArticleNumbers(prepare);

            PersistCatalogue(_records.Count == 0 ? 0UL : _records[^1].LogSeq);
            RebuildServingIndexes();
            PersistIdentity();
            PersistArticleIndex();
            DurableFileStore.DeleteIfExists(PreparePath, _options.Storage);
        }

        private Task RepairPublishedNumbersAsync()
        {
            if (!_published)
            {
                return Task.CompletedTask;
            }

            for (var i = 0; i < _records.Count; i++)
            {
                if (_records[i].ArticleNumber == 0)
                {
                    throw new OverviewStoreException("Published membership is missing a NumberingService article number. Recovery fails closed.");
                }
            }

            return Task.CompletedTask;
        }

        private List<LogPayload> ExpandNewRecords(IngestionBatch batch, out int duplicates)
        {
            duplicates = 0;
            var expansions = new List<LogPayload>();
            var pending = new HashSet<string>(StringComparer.Ordinal);
            var groupsChanged = false;
            for (var i = 0; i < batch.Records.Length; i++)
            {
                var record = batch.Records[i];
                for (var g = 0; g < record.Newsgroups.Length; g++)
                {
                    if (_hostedGroupName is not null
                        && !record.Newsgroups[g].AsSpan().SequenceEqual(_hostedGroupName))
                    {
                        throw new OverviewStoreException(
                            "A hosted partition accepts memberships only for its catalogue newsgroup.");
                    }

                    var groupId = GetOrAddGroup(record.Newsgroups[g], ref groupsChanged);
                    var key = groupId + ":" + Convert.ToHexString(record.MessageId);
                    var existingIdentity = _identity.Find(groupId, record.MessageId);
                    if (existingIdentity is not null)
                    {
                        if (record.ArticleNumber != 0
                            && existingIdentity.ArticleNumber != 0
                            && existingIdentity.ArticleNumber != record.ArticleNumber)
                        {
                            throw new OverviewStoreException("Catalogue membership already stores a different article number for this identity.");
                        }

                        duplicates++;
                        continue;
                    }

                    if (!_groupPendingKeys.Add(key) || !pending.Add(key))
                    {
                        duplicates++;
                        continue;
                    }

                    if (record.ArticleNumber == 0)
                    {
                        throw new OverviewStoreException("Live catalogue ingest requires a NumberingService article number.");
                    }

                    for (var r = 0; r < _records.Count; r++)
                    {
                        if (_records[r].GroupId == groupId
                            && _records[r].ArticleNumber == record.ArticleNumber
                            && !_records[r].MessageId.AsSpan().SequenceEqual(record.MessageId))
                        {
                            throw new OverviewStoreException("Catalogue article number is already occupied by a different Message-ID.");
                        }
                    }

                    expansions.Add(new LogPayload
                    {
                        SourceKind = record.SourceKind,
                        DateMode = record.DateMode,
                        GroupId = groupId,
                        CanonicalUtc = record.CanonicalUtc,
                        Bytes = record.Bytes,
                        Lines = record.Lines,
                        Subject = record.Subject,
                        From = record.From,
                        MessageId = record.MessageId,
                        References = record.References,
                        DateRaw = record.DateRaw,
                        ArticleNumber = record.ArticleNumber,
                    });
                    _commitAssignments.Add(new MembershipAssignment
                    {
                        GroupId = groupId,
                        MessageId = record.MessageId,
                        ProducerId = batch.ProducerId,
                        ProducerSeq = record.ProducerSeq,
                    });
                }
            }

            if (groupsChanged)
            {
                PersistGroups();
            }

            return expansions;
        }

        private uint GetOrAddGroup(byte[] name, ref bool changed)
        {
            var key = Convert.ToHexString(name);
            if (_groupIds.TryGetValue(key, out var existing))
            {
                return existing;
            }

            var next = _groupIds.Count == 0 ? 1u : _groupIds.Values.Max() + 1;
            _groupIds[key] = next;
            _groupNames[next] = name;
            changed = true;
            return next;
        }

        private void ApplyAppended(List<LogPayload> expansions, AppendReceipt[] receipts)
        {
            for (var i = 0; i < expansions.Count; i++)
            {
                AddStored(WithSeq(expansions[i], receipts[i].LogSeq), expansions[i].ArticleNumber);
            }
        }

        private void AddStored(LogPayload payload, ulong articleNumber)
        {
            var stored = new StoredRecord
            {
                GroupId = payload.GroupId,
                LogSeq = payload.LogSeq,
                ArticleNumber = articleNumber,
                CanonicalUtc = payload.CanonicalUtc,
                MessageId = payload.MessageId,
            };
            _records.Add(stored);
            _identity.Add(stored);
        }

        private void ApplyPreparedArticleNumbers(PrepareRecord prepare)
        {
            if (prepare.RecordCount == 0 || prepare.ArticleNumbers.Length == 0)
            {
                return;
            }

            if (prepare.ArticleNumbers.Length != prepare.RecordCount)
            {
                throw new OverviewStoreException("Prepare sidecar article-number count does not match the recovered append.");
            }

            for (var i = 0; i < prepare.ArticleNumbers.Length; i++)
            {
                var logSeq = prepare.FirstLogSeq + (ulong)i;
                var index = (int)logSeq - 1;
                if (index < 0 || index >= _records.Count)
                {
                    throw new OverviewStoreException("Prepare sidecar article number refers to a missing log record.");
                }

                if (prepare.ArticleNumbers[i] == 0)
                {
                    throw new OverviewStoreException("Prepare sidecar is missing a NumberingService article number.");
                }

                if (_records[index].ArticleNumber != 0 && _records[index].ArticleNumber != prepare.ArticleNumbers[i])
                {
                    throw new OverviewStoreException("Recovered article number conflicts with the prepare sidecar.");
                }

                _records[index].ArticleNumber = prepare.ArticleNumbers[i];
            }
        }

        private Task<bool> NumberAppendedRecordsAsync()
        {
            for (var i = 0; i < _records.Count; i++)
            {
                if (_records[i].ArticleNumber == 0)
                {
                    throw new OverviewStoreException("OverviewDB does not allocate article numbers.");
                }
            }

            return Task.FromResult(false);
        }

        private async Task<IOverviewDbAppendFence?> AcquireAppendFenceAsync()
        {
            if (_options.Placement is null)
            {
                return null;
            }

            await ObserveLiveFenceGenerationAsync().ConfigureAwait(false);
            return await _options.Placement.AcquireAppendFenceAsync(
                _options.PartitionId,
                _generation,
                CancellationToken.None).ConfigureAwait(false);
        }

        /// <summary>
        /// Aligns the in-memory generation with the live catalogue before a durable append.
        /// </summary>
        /// <remarks>
        /// An Open partition still fails closed on a generation change. A Sealed owner adopts the
        /// live generation so Decision 3 drain can fence the catalogue after seal increments generation.
        /// Publisher frozen generation is unchanged.
        /// </remarks>
        private async Task ObserveLiveFenceGenerationAsync()
        {
            var live = await _options.Placement!.GetPartitionAsync(_options.PartitionId).ConfigureAwait(false);
            if (live.ServerId != _options.Placement.LocalServerId)
            {
                throw new OverviewStoreException("Local server is not the recorded partition owner.");
            }

            if (live.State == OverviewDbPartitionState.Sealed)
            {
                _generation = live.Generation;
                return;
            }

            if (live.Generation != _generation)
            {
                throw new OverviewStoreException("Partition generation does not match the live catalogue.");
            }
        }

        private static async Task ConfirmAppendFenceAsync(IOverviewDbAppendFence? fence)
        {
            if (fence is null)
            {
                return;
            }

            await fence.ConfirmHeldAsync(CancellationToken.None).ConfigureAwait(false);
        }

        private void ThrowIfWriterLockLost()
        {
            try
            {
                _writerLock.ThrowIfNotHeld();
            }
            catch (IOException ex)
            {
                throw new OverviewStoreException("Exclusive partition writer ownership has been lost. Writes fail closed.", ex);
            }
        }

        private async Task<ulong> StartingArticleNumberAsync(uint groupId)
        {
            if (_nextArticleNumbers.TryGetValue(groupId, out var next) && next != 0)
            {
                return next;
            }

            if (_options.Placement is null)
            {
                return 1;
            }

            var grant = await EnsureGroupGrantAsync(groupId).ConfigureAwait(false);
            return grant.GrantLow;
        }

        private Task<ulong> EnsureAssignableNumberAsync(uint groupId, ulong next) =>
            EnsureAssignableNumberAsync(groupId, next, grants: null);

        /// <summary>
        /// Confirms that <paramref name="next"/> is covered by a live grant.
        /// </summary>
        /// <param name="groupId">Newsgroup identity.</param>
        /// <param name="next">Candidate next article number.</param>
        /// <param name="grants">
        /// Optional commit-local grant cache. A cached grant is reused only while the candidate remains
        /// inside that live grant. Exhaustion or a missing entry re-reads the MySQL primary.
        /// </param>
        /// <returns>The assignable article number.</returns>
        private async Task<ulong> EnsureAssignableNumberAsync(
            uint groupId,
            ulong next,
            Dictionary<uint, OverviewDbGrantRecord>? grants)
        {
            if (_options.Placement is null)
            {
                return next;
            }

            OverviewDbGrantRecord grant;
            if (grants is not null
                && grants.TryGetValue(groupId, out var cached)
                && next != 0
                && next >= cached.GrantLow
                && next <= cached.GrantHigh)
            {
                grant = cached;
            }
            else
            {
                if (grants is not null
                    && grants.TryGetValue(groupId, out var exhausted)
                    && next > exhausted.GrantHigh)
                {
                    await PersistGrantConsumptionAsync(groupId, next).ConfigureAwait(false);
                }

                grant = await EnsureGroupGrantAsync(groupId).ConfigureAwait(false);
                grants?.Remove(groupId);
                grants?.Add(groupId, grant);
            }

            if (next == 0 || next < grant.GrantLow)
            {
                if (next != 0 && next < grant.GrantLow)
                {
                    throw new OverviewStoreException("Local article-number watermark is behind the current grant. Allocation fails closed.");
                }

                next = grant.GrantLow;
            }

            if (next > grant.GrantHigh)
            {
                await PersistGrantConsumptionAsync(groupId, next).ConfigureAwait(false);
                grant = await EnsureGroupGrantAsync(groupId).ConfigureAwait(false);
                grants?.Remove(groupId);
                grants?.Add(groupId, grant);
                next = grant.GrantLow;
            }

            if (next < grant.GrantLow || next > grant.GrantHigh)
            {
                throw new OverviewStoreException("Article-number grant does not cover the next assignment. Allocation fails closed.");
            }

            return next;
        }

        private async Task<OverviewDbGrantRecord> EnsureGroupGrantAsync(uint groupId)
        {
            if (_options.Placement is null)
            {
                throw new OverviewStoreException("Placement catalogue is required for grant allocation.");
            }

            if (!_groupNames.TryGetValue(groupId, out var name))
            {
                throw new OverviewStoreException("Newsgroup name is missing for grant allocation.");
            }

            var newsgroup = await _options.Placement.GetNewsgroupByNameAsync(name).ConfigureAwait(false);
            var live = await _options.Placement.GetPartitionAsync(_options.PartitionId).ConfigureAwait(false);
            if (live.State != OverviewDbPartitionState.Sealed && newsgroup.TailPartitionId != _options.PartitionId)
            {
                throw new OverviewStoreException("This partition is not the writable tail for the newsgroup.");
            }

            return await _options.Placement.EnsureGrantAsync(
                newsgroup.NewsgroupId,
                _options.PartitionId,
                _generation).ConfigureAwait(false);
        }

        private async Task PersistGrantConsumptionAsync(uint groupId, ulong next)
        {
            if (_options.Placement is null)
            {
                return;
            }

            await _options.Placement.PersistNextArticleNumberAsync(
                _options.PartitionId,
                _generation,
                next).ConfigureAwait(false);
            _ = groupId;
        }

        private bool TryIdempotentRetry(IngestionBatch batch, uint batchCrc, out IngestReceipt receipt)
        {
            receipt = default;
            if (!_producers.TryGetValue(batch.ProducerId, out var entry))
            {
                return false;
            }

            var last = LastProducerSeq(batch);
            if (last != entry.LastSeq || batch.FirstProducerSeq > entry.LastSeq)
            {
                return false;
            }

            if (batch.FirstProducerSeq + (ulong)batch.Records.Length - 1 != entry.LastSeq)
            {
                return false;
            }

            if (batchCrc != entry.LastBatchCrc)
            {
                throw new OverviewStoreException("Retry of the last producer sequence range has a different payload.");
            }

            receipt = new IngestReceipt(0, 0, 0, 0, idempotentRetry: true);
            return true;
        }

        /// <summary>
        /// Assigns Open-tail sequences before the append fence, and rejects ineligible sealed ingest.
        /// </summary>
        private async Task PrepareDrainEligibilityAsync(IngestionBatch batch, CancellationToken cancellationToken)
        {
            if (_options.Placement is null)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var live = await _options.Placement.GetPartitionAsync(_options.PartitionId, cancellationToken)
                .ConfigureAwait(false);
            if (live.DrainState == OverviewDbDrainState.Complete)
            {
                throw new OverviewStoreException("Sealed partition drain is complete. Further ingest is rejected.");
            }

            if (live.State == OverviewDbPartitionState.Open)
            {
                var lastSeq = LastProducerSeq(batch);
                await _options.Placement.AssignProducerSequenceRangeAsync(
                    _options.PartitionId,
                    batch.ProducerId,
                    batch.FirstProducerSeq,
                    lastSeq,
                    live.Generation,
                    cancellationToken).ConfigureAwait(false);

                return;
            }

            await VerifyDrainEligibilityAsync(batch).ConfigureAwait(false);
        }

        /// <summary>
        /// Re-reads the durable seal boundary while the append fence is held or about to be taken.
        /// </summary>
        private async Task VerifyDrainEligibilityAsync(IngestionBatch batch)
        {
            if (_options.Placement is null)
            {
                return;
            }

            var live = await _options.Placement.GetPartitionAsync(_options.PartitionId).ConfigureAwait(false);
            if (live.DrainState == OverviewDbDrainState.Complete)
            {
                throw new OverviewStoreException("Sealed partition drain is complete. Further ingest is rejected.");
            }

            if (live.State == OverviewDbPartitionState.Open)
            {
                return;
            }

            if (live.State != OverviewDbPartitionState.Sealed || live.DrainState != OverviewDbDrainState.Draining)
            {
                throw new OverviewStoreException("Partition is not open or sealed for drain.");
            }

            var lastSeq = LastProducerSeq(batch);
            var streams = await _options.Placement.GetProducerStreamsAsync(_options.PartitionId).ConfigureAwait(false);
            ulong assigned = 0;
            for (var i = 0; i < streams.Length; i++)
            {
                if (streams[i].ProducerId == batch.ProducerId)
                {
                    assigned = streams[i].LastAssignedSeq;
                    break;
                }
            }

            if (assigned < lastSeq)
            {
                throw new OverviewStoreException(
                    "Producer sequence was not assigned before the partition was sealed.");
            }
        }

        private void EnforceProducerSequence(IngestionBatch batch, Dictionary<ulong, ulong>? provisional = null)
        {
            ulong lastSeq;
            var known = false;
            if (provisional is not null && provisional.TryGetValue(batch.ProducerId, out var provisionalLast))
            {
                lastSeq = provisionalLast;
                known = true;
            }
            else if (_producers.TryGetValue(batch.ProducerId, out var entry))
            {
                lastSeq = entry.LastSeq;
                known = true;
            }
            else
            {
                lastSeq = 0;
            }

            if (!known)
            {
                if (batch.FirstProducerSeq != 1)
                {
                    throw new OverviewStoreException("A new producer must start at sequence 1.");
                }

                return;
            }

            if (lastSeq == ulong.MaxValue)
            {
                throw new OverviewStoreException("Producer sequence overflow.");
            }

            if (batch.FirstProducerSeq <= lastSeq)
            {
                throw new OverviewStoreException("Producer sequence is a duplicate or regression.");
            }

            if (batch.FirstProducerSeq != lastSeq + 1)
            {
                throw new OverviewStoreException("Producer sequence gap.");
            }
        }

        /// <summary>
        /// Waits until this producer may admit <paramref name="batch"/> in sequence order.
        /// </summary>
        /// <returns><see langword="true"/> when this call advanced the admit cursor.</returns>
        /// <remarks>
        /// A later sequence waits only while an earlier in-flight batch of the same producer can still
        /// fill the gap. A gap with no in-flight filler is admitted immediately so the writer can
        /// reject it. Waiting without that bound would hang a producer that never sends the missing
        /// sequence.
        /// </remarks>
        private async Task<bool> WaitForProducerAdmitAsync(IngestionBatch batch, CancellationToken cancellationToken)
        {
            if (batch.FirstProducerSeq <= GetLastAcceptedProducerSeq(batch.ProducerId))
            {
                return false;
            }

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Task wait;
                lock (_admissionGate)
                {
                    if (!_nextAdmitSeq.TryGetValue(batch.ProducerId, out var next))
                    {
                        next = GetNextProducerSeq(batch.ProducerId);
                        _nextAdmitSeq[batch.ProducerId] = next;
                    }

                    if (batch.FirstProducerSeq == next)
                    {
                        _nextAdmitSeq[batch.ProducerId] = LastProducerSeq(batch) == ulong.MaxValue
                            ? 0
                            : LastProducerSeq(batch) + 1;
                        PulseProducerAdmitUnlocked();
                        return true;
                    }

                    if (batch.FirstProducerSeq < next)
                    {
                        return false;
                    }

                    if (!HasInFlightEarlierProducerRangeUnlocked(batch.ProducerId, next, batch.FirstProducerSeq))
                    {
                        return false;
                    }

                    _admitPulse ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    wait = _admitPulse.Task;
                }

                await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Records one in-flight producer sequence range before admission wait.</summary>
        /// <param name="batch">Batch whose sequence range is now in flight.</param>
        private void RegisterInFlightProducerRange(IngestionBatch batch)
        {
            lock (_admissionGate)
            {
                if (!_inFlightProducerRanges.TryGetValue(batch.ProducerId, out var ranges))
                {
                    ranges = [];
                    _inFlightProducerRanges[batch.ProducerId] = ranges;
                }

                ranges.Add((batch.FirstProducerSeq, LastProducerSeq(batch)));
            }
        }

        /// <summary>Removes one completed or failed in-flight producer sequence range.</summary>
        /// <param name="batch">Batch whose sequence range is no longer in flight.</param>
        private void UnregisterInFlightProducerRange(IngestionBatch batch)
        {
            lock (_admissionGate)
            {
                if (_inFlightProducerRanges.TryGetValue(batch.ProducerId, out var ranges))
                {
                    var last = LastProducerSeq(batch);
                    for (var i = 0; i < ranges.Count; i++)
                    {
                        if (ranges[i].First == batch.FirstProducerSeq && ranges[i].Last == last)
                        {
                            ranges.RemoveAt(i);
                            break;
                        }
                    }

                    if (ranges.Count == 0)
                    {
                        _inFlightProducerRanges.Remove(batch.ProducerId);
                    }
                }

                PulseProducerAdmitUnlocked();
            }
        }

        /// <summary>
        /// True when an in-flight batch of <paramref name="producerId"/> can still fill
        /// <paramref name="next"/> before <paramref name="firstSeq"/>.
        /// </summary>
        private bool HasInFlightEarlierProducerRangeUnlocked(ulong producerId, ulong next, ulong firstSeq)
        {
            if (!_inFlightProducerRanges.TryGetValue(producerId, out var ranges))
            {
                return false;
            }

            for (var i = 0; i < ranges.Count; i++)
            {
                var range = ranges[i];
                if (range.First == firstSeq)
                {
                    continue;
                }

                if (range.Last >= next && range.First < firstSeq)
                {
                    return true;
                }
            }

            return false;
        }

        private void PulseProducerAdmitUnlocked()
        {
            var pulse = _admitPulse;
            _admitPulse = null;
            pulse?.TrySetResult();
        }

        /// <summary>Rewinds the admit cursor to the last durable accepted sequence after a failed ingest.</summary>
        private void RewindProducerAdmit(ulong producerId)
        {
            lock (_admissionGate)
            {
                _nextAdmitSeq[producerId] = GetNextProducerSeq(producerId);
                PulseProducerAdmitUnlocked();
            }
        }

        /// <summary>
        /// Returns whether the current group is missing an earlier sequence for a producer that already
        /// has a later sequence queued. Pipelined publishers can admit later sequences first.
        /// </summary>
        private bool HasProducerSequenceGap(List<PendingIngest> group)
        {
            var seen = new Dictionary<ulong, HashSet<ulong>>();
            for (var i = 0; i < group.Count; i++)
            {
                var batch = group[i].Batch;
                if (!seen.TryGetValue(batch.ProducerId, out var sequences))
                {
                    sequences = [];
                    seen[batch.ProducerId] = sequences;
                }

                var last = LastProducerSeq(batch);
                for (var seq = batch.FirstProducerSeq; seq <= last; seq++)
                {
                    sequences.Add(seq);
                }
            }

            foreach (var pair in seen)
            {
                var expected = GetNextProducerSeq(pair.Key);
                var max = expected == 0 ? 0 : expected - 1;
                foreach (var seq in pair.Value)
                {
                    if (seq > max)
                    {
                        max = seq;
                    }
                }

                for (var seq = expected; seq <= max; seq++)
                {
                    if (!pair.Value.Contains(seq))
                    {
                        return true;
                    }
                }
            }

            return false;
        }

        /// <summary>Orders a commit group so same-producer sequences apply in assignment order.</summary>
        private static int ComparePendingProducerSequence(PendingIngest left, PendingIngest right)
        {
            var producer = left.Batch.ProducerId.CompareTo(right.Batch.ProducerId);
            return producer != 0 ? producer : left.Batch.FirstProducerSeq.CompareTo(right.Batch.FirstProducerSeq);
        }

        private async Task AdmitAsync(int bytes, int records, CancellationToken cancellationToken)
        {
            var waitStart = _options.CommitTrace is null ? 0L : PartitionCommitTrace.Start();
            var waited = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                ThrowIfClosed();
                Task wait;
                lock (_admissionGate)
                {
                    var fits = _pendingBatches < _options.MaxPendingBatches
                        && (_pendingBatches == 0 || _pendingBytes + bytes <= _options.MaxPendingBytes);
                    if (fits)
                    {
                        _pendingBatches++;
                        _pendingBytes += bytes;
                        _pendingRecords += records;
                        if (_options.CommitTrace is not null)
                        {
                            _options.CommitTrace.RecordAdmission(waited ? PartitionCommitTrace.ElapsedMs(waitStart) : 0);
                        }

                        return;
                    }

                    waited = true;
                    _admissionPulse ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    wait = _admissionPulse.Task;
                }

                await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        private void ReleaseAdmission(int bytes, int records)
        {
            lock (_admissionGate)
            {
                _pendingBatches--;
                _pendingBytes -= bytes;
                _pendingRecords -= records;
                PulseAdmissionUnlocked();
            }
        }

        private void PulseAdmission()
        {
            lock (_admissionGate)
            {
                PulseAdmissionUnlocked();
            }
        }

        private void PulseAdmissionUnlocked()
        {
            var pulse = _admissionPulse;
            _admissionPulse = null;
            pulse?.TrySetResult();
        }

        private void PersistGroups()
        {
            var groups = _groupNames.OrderBy(pair => pair.Key).Select(pair => (pair.Key, pair.Value)).ToArray();
            DurableFileStore.WriteAtomic(GroupsPath, SidecarCodec.EncodeGroups(groups), _options.Storage);
        }

        private void CompletePrepareProducer(PrepareRecord prepare)
        {
            if (_producers.TryGetValue(prepare.ProducerId, out var existing) && existing.LastSeq > prepare.LastProducerSeq)
            {
                return;
            }

            PersistProducers(prepare.ProducerId, prepare.LastProducerSeq, prepare.BatchCrc);
        }

        private void PersistProducers(ulong producerId, ulong lastSeq, uint batchCrc)
        {
            RememberProducer(producerId, lastSeq, batchCrc);
            PersistProducerState();
        }

        private void RememberProducer(ulong producerId, ulong lastSeq, uint batchCrc)
        {
            _producers[producerId] = new ProducerSequenceEntry
            {
                ProducerId = producerId,
                LastSeq = lastSeq,
                LastBatchCrc = batchCrc,
            };
        }

        private void PersistProducerState()
        {
            var entries = _producers.Values.OrderBy(entry => entry.ProducerId).ToArray();
            DurableFileStore.WriteAtomic(ProducersPath, SidecarCodec.EncodeProducers(entries), _options.Storage);
        }

        private void LoadMemberships()
        {
            var bytes = DurableFileStore.TryRead(MembershipsPath);
            if (bytes is null)
            {
                return;
            }

            foreach (var assignment in SidecarCodec.DecodeMemberships(bytes))
            {
                var key = MembershipKey(assignment.GroupId, assignment.MessageId);
                if (!_memberships.TryAdd(key, assignment))
                {
                    throw new OverviewStoreException("Duplicate membership assignment. Recovery fails closed.");
                }
            }
        }

        private void PersistMembershipAssignments(bool snapshot)
        {
            for (var i = 0; i < _commitAssignments.Count; i++)
            {
                var assignment = _commitAssignments[i];
                _memberships[MembershipKey(assignment.GroupId, assignment.MessageId)] = assignment;
            }

            if (!snapshot)
            {
                PartitionSidecarJournal.AppendMemberships(_options.Directory, _commitAssignments, _options.Storage);
                return;
            }

            var entries = new MembershipAssignment[_memberships.Count];
            _memberships.Values.CopyTo(entries, 0);
            Array.Sort(entries, CompareMembershipAssignments);
            DurableFileStore.WriteAtomic(MembershipsPath, SidecarCodec.EncodeMemberships(entries), _options.Storage);
        }

        private void ReplayMembershipJournal()
        {
            PartitionSidecarJournal.ReplayMemberships(
                _options.Directory,
                _memberships,
                MembershipKey,
                _options.Storage);
        }

        private static string MembershipKey(uint groupId, ReadOnlySpan<byte> messageId) =>
            groupId.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + Convert.ToHexString(messageId);

        private void PersistCatalogue(ulong lastCommittedLogSeq, bool snapshot = true)
        {
            var previousSeq = _catalogue.LastCommittedLogSeq;
            ArticleAssignment[] assignments;
            List<ArticleAssignment>? appended = null;
            if (snapshot)
            {
                var collected = new List<ArticleAssignment>(_records.Count);
                for (var i = 0; i < _records.Count; i++)
                {
                    if (_records[i].ArticleNumber != 0)
                    {
                        collected.Add(new ArticleAssignment(_records[i].GroupId, _records[i].LogSeq, _records[i].ArticleNumber));
                    }
                }

                assignments = [.. collected];
            }
            else
            {
                appended = [];
                for (var i = _records.Count - 1; i >= 0; i--)
                {
                    if (_records[i].LogSeq <= previousSeq)
                    {
                        break;
                    }

                    if (_records[i].ArticleNumber != 0)
                    {
                        appended.Add(new ArticleAssignment(_records[i].GroupId, _records[i].LogSeq, _records[i].ArticleNumber));
                    }
                }

                appended.Reverse();
                assignments = new ArticleAssignment[_catalogue.Assignments.Length + appended.Count];
                _catalogue.Assignments.CopyTo(assignments, 0);
                appended.CopyTo(assignments, _catalogue.Assignments.Length);
            }

            _catalogue = new CatalogueState
            {
                Published = _published,
                LastCommittedLogSeq = lastCommittedLogSeq,
                NextArticleNumbers = new Dictionary<uint, ulong>(_nextArticleNumbers),
                Assignments = assignments,
            };
            if (snapshot)
            {
                DurableFileStore.WriteAtomic(CataloguePath, SidecarCodec.EncodeCatalogue(_catalogue), _options.Storage);
                PartitionSidecarJournal.WriteWatermark(
                    _options.Directory,
                    _published,
                    lastCommittedLogSeq,
                    _nextArticleNumbers,
                    _options.Storage);
                return;
            }

            PartitionSidecarJournal.AppendCatalogueAssignments(_options.Directory, appended!, _options.Storage);
            PartitionSidecarJournal.WriteWatermark(
                _options.Directory,
                _published,
                lastCommittedLogSeq,
                _nextArticleNumbers,
                _options.Storage);
            if (PartitionSidecarJournal.ShouldCheckpoint(_records.Count))
            {
                CheckpointSidecars();
            }
        }

        private void CheckpointSidecars()
        {
            if (_records.Count == 0 && !_published)
            {
                return;
            }

            PersistMembershipAssignments(snapshot: true);
            PersistCatalogue(_catalogue.LastCommittedLogSeq, snapshot: true);
            if (_published)
            {
                PersistIdentity();
                PersistArticleIndex();
            }

            PartitionSidecarJournal.TruncateJournals(_options.Directory, _options.Storage);
        }

        private static CatalogueState ApplyCatalogueJournal(PartitionOptions options, CatalogueState snapshot)
        {
            var assignments = PartitionSidecarJournal.ReplayCatalogueAssignments(
                options.Directory,
                snapshot,
                options.Storage);
            var watermark = PartitionSidecarJournal.TryReadWatermark(options.Directory);
            var journalsPresent = PartitionSidecarJournal.JournalsExist(options.Directory);
            if (watermark is null || (!journalsPresent && watermark.LastCommittedLogSeq <= snapshot.LastCommittedLogSeq))
            {
                return new CatalogueState
                {
                    Published = snapshot.Published,
                    LastCommittedLogSeq = snapshot.LastCommittedLogSeq,
                    NextArticleNumbers = snapshot.NextArticleNumbers,
                    Assignments = assignments,
                };
            }

            if (watermark.LastCommittedLogSeq < snapshot.LastCommittedLogSeq)
            {
                throw new OverviewStoreException("Catalogue watermark is behind the snapshot. Recovery fails closed.");
            }

            return new CatalogueState
            {
                Published = watermark.Published || snapshot.Published,
                LastCommittedLogSeq = watermark.LastCommittedLogSeq,
                NextArticleNumbers = watermark.NextArticleNumbers.Count == 0
                    ? snapshot.NextArticleNumbers
                    : watermark.NextArticleNumbers,
                Assignments = assignments,
            };
        }

        private void PersistIdentity()
        {
            if (!_published)
            {
                return;
            }

            DurableFileStore.WriteAtomic(IdentityPath, SidecarCodec.EncodeIdentitySnapshot(_serving.IdentityEntries()), _options.Storage);
        }

        private void PersistArticleIndex()
        {
            if (!_published)
            {
                return;
            }

            DurableFileStore.WriteAtomic(ArticleIndexPath, SidecarCodec.EncodeArticleIndex(_serving.ArticleEntries()), _options.Storage);
        }

        private void RebuildServingIndexes()
        {
            _serving.Rebuild(_records);
        }

        /// <summary>
        /// Adds newly numbered records to the serving snapshot, or rebuilds when the snapshot is empty.
        /// </summary>
        /// <param name="previousCount">Record count before the current durable append.</param>
        private void AppendServingIndexes(int previousCount)
        {
            if (previousCount <= 0 || previousCount >= _records.Count)
            {
                RebuildServingIndexes();
                return;
            }

            _serving.Append(_records.GetRange(previousCount, _records.Count - previousCount));
        }

        private static int CompareMembershipAssignments(MembershipAssignment left, MembershipAssignment right)
        {
            var group = left.GroupId.CompareTo(right.GroupId);
            return group != 0 ? group : left.MessageId.AsSpan().SequenceCompareTo(right.MessageId);
        }

        private void VerifyOrRebuildDerivedIndexes()
        {
            if (!_published)
            {
                return;
            }

            // Derived indexes are rewritten from the durable log and catalogue on every open.
            // A missing, truncated, CRC-invalid, or stale snapshot is replaced after that rebuild.
            // Ambiguous log or catalogue state fails closed before this method runs.
            PersistIdentity();
            PersistArticleIndex();
            CheckpointSidecars();
        }

        private OverviewHit ToHit(ulong logSeq, ulong articleNumber) => ToHit(ReadPayload(logSeq), articleNumber);

        private OverviewHit ToHit(LogPayload record, ulong articleNumber)
        {
            byte[] dateOctets;
            if (record.DateMode == DateMode.Raw)
            {
                dateOctets = record.DateRaw;
            }
            else
            {
                dateOctets = new byte[OverviewDbLimits.CanonicalDateLength];
                if (!CanonicalDate.TryFormat(record.CanonicalUtc, dateOctets))
                {
                    throw new OverviewStoreException("Canonical Date cannot be formatted.");
                }
            }

            var error = ServingCodec.TryBuildOverview(
                record.Subject,
                record.From,
                dateOctets,
                record.MessageId,
                record.References,
                record.Bytes,
                record.Lines,
                out var overview);
            if (error != ContractError.None)
            {
                throw new OverviewStoreException($"Overview encode failed: {error}.");
            }

            return new OverviewHit
            {
                Record = new OverviewRecord
                {
                    GroupId = record.GroupId,
                    GroupName = _groupNames[record.GroupId],
                    LogSeq = record.LogSeq,
                    ArticleNumber = articleNumber,
                    SourceKind = record.SourceKind,
                    DateMode = record.DateMode,
                    CanonicalUtc = record.CanonicalUtc,
                    Bytes = record.Bytes,
                    Lines = record.Lines,
                    MessageId = record.MessageId,
                    Subject = record.Subject,
                    From = record.From,
                    References = record.References,
                    DateRaw = record.DateRaw,
                },
                Overview = overview!,
            };
        }

        private LogPayload ReadPayload(ulong logSeq)
        {
            if (!_log.TryRead(logSeq, out var payload) || payload is null)
            {
                throw new OverviewStoreException($"Log sequence {logSeq} is missing. Recovery fails closed.");
            }

            return payload;
        }

        private static ulong TakeNextArticleNumber(ref ulong next, string overflowMessage)
        {
            if (next == 0 || next > OverviewDbLimits.MaxArticleNumber)
            {
                throw new OverviewStoreException(overflowMessage);
            }

            var assigned = next;
            next = next == ulong.MaxValue ? 0UL : next + 1;
            return assigned;
        }

        private static int CompareChronological(StoredRecord left, StoredRecord right)
        {
            var time = left.CanonicalUtc.CompareTo(right.CanonicalUtc);
            return time != 0 ? time : left.MessageId.AsSpan().SequenceCompareTo(right.MessageId);
        }

        private static byte[] EncodeBatch(IngestionBatch batch)
        {
            var error = IngestionCodec.GetEncodedSize(batch, out var size);
            if (error != ContractError.None)
            {
                throw new OverviewStoreException($"Ingestion batch is invalid: {error}.");
            }

            var encoded = new byte[size];
            error = IngestionCodec.TryEncode(batch, encoded, out _);
            if (error != ContractError.None)
            {
                throw new OverviewStoreException($"Ingestion batch encode failed: {error}.");
            }

            return encoded;
        }

        private static ulong LastProducerSeq(IngestionBatch batch) =>
            batch.FirstProducerSeq + (ulong)batch.Records.Length - 1;

        private static LogPayload WithSeq(LogPayload payload, ulong logSeq) =>
            new()
            {
                SourceKind = payload.SourceKind,
                DateMode = payload.DateMode,
                LogSeq = logSeq,
                GroupId = payload.GroupId,
                CanonicalUtc = payload.CanonicalUtc,
                Bytes = payload.Bytes,
                Lines = payload.Lines,
                Subject = payload.Subject,
                From = payload.From,
                MessageId = payload.MessageId,
                References = payload.References,
                DateRaw = payload.DateRaw,
                ArticleNumber = payload.ArticleNumber,
            };

        private static Dictionary<ulong, ProducerSequenceEntry> LoadProducers(PartitionOptions options)
        {
            var bytes = DurableFileStore.TryRead(Path.Combine(options.Directory, "producers.ovps"));
            return bytes is null ? [] : SidecarCodec.DecodeProducers(bytes);
        }

        private static CatalogueState LoadCatalogue(PartitionOptions options)
        {
            var bytes = DurableFileStore.TryRead(Path.Combine(options.Directory, "catalogue.ovct"));
            return bytes is null
                ? new CatalogueState
                {
                    Published = false,
                    LastCommittedLogSeq = 0,
                    NextArticleNumbers = [],
                    Assignments = [],
                }
                : SidecarCodec.DecodeCatalogue(bytes);
        }

        private void ThrowIfClosed()
        {
            if (_closed)
            {
                throw new OverviewStoreException("The partition is closed.");
            }

            ThrowIfWriterLockLost();
        }

        /// <summary>One admitted ingestion batch waiting for the partition writer.</summary>
        private sealed class PendingIngest
        {
            private readonly object _gate = new();
            private readonly CancellationTokenRegistration _registration;
            private bool _accepted;
            private bool _canceled;

            public PendingIngest(IngestionBatch batch, uint batchCrc, CancellationToken cancellationToken, long admitTimestamp)
            {
                Batch = batch;
                BatchCrc = batchCrc;
                CancellationToken = cancellationToken;
                AdmitTimestamp = admitTimestamp;
                Completion = new TaskCompletionSource<IngestReceipt>(TaskCreationOptions.RunContinuationsAsynchronously);
                if (cancellationToken.CanBeCanceled)
                {
                    _registration = cancellationToken.Register(static state => ((PendingIngest)state!).CancelBeforeAccept(), this);
                }
            }

            public IngestionBatch Batch { get; }

            public uint BatchCrc { get; }

            public CancellationToken CancellationToken { get; }

            public long AdmitTimestamp { get; }

            public TaskCompletionSource<IngestReceipt> Completion { get; }

            public bool TryAccept()
            {
                lock (_gate)
                {
                    if (_canceled || CancellationToken.IsCancellationRequested)
                    {
                        _canceled = true;
                        return false;
                    }

                    _accepted = true;
                }

                _registration.Dispose();
                return true;
            }

            public void Abandon()
            {
                _registration.Dispose();
            }

            private void CancelBeforeAccept()
            {
                lock (_gate)
                {
                    if (_accepted || _canceled)
                    {
                        return;
                    }

                    _canceled = true;
                }

                Completion.TrySetCanceled(CancellationToken);
            }
        }

        /// <summary>Admitted unfinished work and writer-queue depth at one sampling instant.</summary>
        internal readonly record struct PartitionQueueSnapshot(int PendingBatches, int PendingRecords, int PendingBytes, int ChannelDepth);

        /// <summary>Validated ingest work included in one durable group commit.</summary>
        private sealed class PreparedIngest
        {
            public PreparedIngest(PendingIngest pending, List<LogPayload> expansions, int duplicates)
            {
                Pending = pending;
                Expansions = expansions;
                Duplicates = duplicates;
            }

            public PendingIngest Pending { get; }

            public List<LogPayload> Expansions { get; }

            public int Duplicates { get; }

            public IngestReceipt Receipt { get; set; }
        }
    }
}
