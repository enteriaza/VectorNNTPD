using System.Globalization;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Local, single-copy durable store for one locator shard.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Open acquires shard-directory <see cref="ExclusiveWriterLock"/> before recovery.
    /// The lock is held for the store lifetime and is never deleted.
    /// A successful <see cref="UpsertAsync"/> means the covering log flush and sidecar update completed.
    /// </para>
    /// <para>
    /// The in-memory maps are derived from the authoritative <c>*.ovll</c> log.
    /// Hash collisions never merge Message-ID identity. Conflicts fail closed and are never overwritten.
    /// </para>
    /// <para>
    /// All public operations are serialised by one gate. Concurrent callers observe sequential outcomes.
    /// Concurrent inserts that arrive while a durable commit is pending share one log flush and one
    /// sidecar replacement. The first waiter schedules that flush on the thread pool so sibling
    /// admissions can join the same batch. A record is acknowledged only after that shared durable
    /// boundary completes.
    /// Dispose racing with an operation either lets that operation finish first or causes the operation
    /// to observe a closed store and throw. The store is not a distributed durability acknowledgement.
    /// </para>
    /// </remarks>
    public sealed class LocatorShardStore : IAsyncDisposable
    {
        private readonly LocatorShardOptions _options;
        private readonly ExclusiveWriterLock _writerLock;
        private readonly Dictionary<byte[], List<LocatorMembershipReference>> _byMessageId;
        private readonly Dictionary<MembershipIdentity, LocatorMembershipReference> _byIdentity;
        private readonly object _gate = new();
        private readonly List<PendingLocatorUpsert> _pendingUpserts = [];
        private FileStream? _stream;
        private int _upsertFlushScheduled;
        private ulong _segmentId;
        private ulong _nextLogSeq;
        private long _segmentBytes;
        private Exception? _failure;
        private bool _closed;

        private LocatorShardStore(
            LocatorShardOptions options,
            ExclusiveWriterLock writerLock,
            FileStream stream,
            ulong segmentId,
            ulong nextLogSeq,
            long segmentBytes,
            Dictionary<byte[], List<LocatorMembershipReference>> byMessageId,
            Dictionary<MembershipIdentity, LocatorMembershipReference> byIdentity)
        {
            _options = options;
            _writerLock = writerLock;
            _stream = stream;
            _segmentId = segmentId;
            _nextLogSeq = nextLogSeq;
            _segmentBytes = segmentBytes;
            _byMessageId = byMessageId;
            _byIdentity = byIdentity;
        }

        /// <summary>Physical shard identity.</summary>
        public ulong ShardId => _options.ShardId;

        /// <summary>Absolute shard directory.</summary>
        public string DirectoryPath { get; private init; } = string.Empty;

        /// <summary>Number of unique logical membership references in the derived index.</summary>
        public int MembershipCount
        {
            get
            {
                lock (_gate)
                {
                    return _byIdentity.Count;
                }
            }
        }

        /// <summary>
        /// Returns the shard directory for <paramref name="dataDirectory"/> and <paramref name="shardId"/>.
        /// </summary>
        /// <param name="dataDirectory">OverviewDB data directory.</param>
        /// <param name="shardId">Physical shard identity.</param>
        /// <returns>Shard directory path.</returns>
        public static string ShardDirectory(string dataDirectory, ulong shardId)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
            return Path.Combine(dataDirectory, "locator", $"{shardId:x16}");
        }

        /// <summary>
        /// Opens or creates the shard, acquires exclusive writer ownership, and rebuilds the derived index.
        /// </summary>
        /// <param name="options">Shard configuration.</param>
        /// <returns>The opened store.</returns>
        /// <exception cref="LocatorShardException">
        /// Thrown when exclusive writer ownership cannot be established, or when recovery fails closed.
        /// </exception>
        /// <remarks>
        /// Recovery inspects the complete log directory before treating a shard as empty.
        /// Unrecognised locator files, unexpected directory contents, a first segment whose identity is not 1,
        /// and a torn acknowledged suffix all fail closed without creating a replacement empty log.
        /// </remarks>
        public static Task<LocatorShardStore> OpenAsync(LocatorShardOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(options.DataDirectory);
            if (options.MaxSegmentBytes < LocatorLimits.SegmentHeaderBytes + LocatorLimits.FramePrefixBytes + LocatorLimits.MinPayloadBytes)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "MaxSegmentBytes is smaller than one header and one minimum frame.");
            }

            return OpenDirectoryAsync(options, ShardDirectory(options.DataDirectory, options.ShardId));
        }

        /// <summary>
        /// Opens a locator store at an explicit directory. Used for isolated rebuild staging.
        /// </summary>
        /// <param name="options">Shard configuration. The shard identity must match the recovered sidecar.</param>
        /// <param name="shardDirectory">Absolute directory that will hold <c>writer.ovlk</c>, the log, and sidecars.</param>
        /// <returns>The opened store.</returns>
        /// <exception cref="LocatorShardException">
        /// Thrown when exclusive writer ownership cannot be established, or when recovery fails closed.
        /// </exception>
        /// <remarks>
        /// Staging directories are never the authoritative shard directory. Publication moves a verified
        /// staging directory into the authoritative path only after rebuild verification succeeds.
        /// </remarks>
        internal static Task<LocatorShardStore> OpenDirectoryAsync(LocatorShardOptions options, string shardDirectory)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(shardDirectory);
            if (options.MaxSegmentBytes < LocatorLimits.SegmentHeaderBytes + LocatorLimits.FramePrefixBytes + LocatorLimits.MinPayloadBytes)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "MaxSegmentBytes is smaller than one header and one minimum frame.");
            }

            Directory.CreateDirectory(shardDirectory);
            ExclusiveWriterLock writerLock;
            try
            {
                writerLock = ExclusiveWriterLock.Acquire(shardDirectory);
            }
            catch (IOException ex)
            {
                throw new LocatorShardException("Exclusive locator shard writer ownership could not be established. Open fails closed.", ex);
            }

            try
            {
                var store = Recover(options, shardDirectory, writerLock);
                return Task.FromResult(store);
            }
            catch (LocatorShardException)
            {
                writerLock.Dispose();
                throw;
            }
            catch (Exception ex)
            {
                writerLock.Dispose();
                throw new LocatorShardException("Locator shard recovery failed. Open fails closed.", ex);
            }
        }

        /// <summary>
        /// Looks up every membership reference stored for the exact Message-ID octets.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <returns>Independent membership references, or an empty list when none are present.</returns>
        /// <exception cref="LocatorShardException">Thrown when the store is closed or has failed.</exception>
        /// <remarks>
        /// A miss is returned only from a recovered open store. Storage failure is not reported as absence.
        /// Each returned reference is an independent copy. Mutating a returned array cannot change stored identity.
        /// Results are ordered by canonical newsgroup octets, then <c>PartitionId</c>, then article number.
        /// Lookup uses the derived in-memory Message-ID index rebuilt from the authoritative log.
        /// It does not scan every log record.
        /// </remarks>
        public IReadOnlyList<LocatorMembershipReference> Lookup(ReadOnlySpan<byte> messageId)
        {
            ThrowIfUnavailable();
            if (!ContractRules.IsAcceptableMessageId(messageId))
            {
                throw new LocatorShardException("Locator lookup rejected an invalid Message-ID.");
            }

            lock (_gate)
            {
                ThrowIfUnavailableUnlocked();
                if (!_byMessageId.GetAlternateLookup<ReadOnlySpan<byte>>().TryGetValue(messageId, out var references))
                {
                    return [];
                }

                var copy = new LocatorMembershipReference[references.Count];
                for (var i = 0; i < references.Count; i++)
                {
                    copy[i] = references[i].Clone();
                }

                Array.Sort(copy, CompareLookupOrder);
                return copy;
            }
        }

        /// <summary>
        /// Inserts or confirms one membership reference.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        /// <param name="partitionId">Stable partition identity.</param>
        /// <param name="articleNumber">Unsigned 64-bit article number.</param>
        /// <param name="cancellationToken">Cancels only until the durable write starts.</param>
        /// <returns>Inserted or already present after durability is established.</returns>
        /// <exception cref="LocatorShardException">
        /// Thrown when the fields are invalid, a membership identity conflict is detected, or durability fails.
        /// </exception>
        /// <remarks>
        /// Caller-owned arrays are copied before the store retains them.
        /// The operation is serialised with lookup, other upserts, and dispose.
        /// </remarks>
        public async ValueTask<LocatorUpsertStatus> UpsertAsync(
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ThrowIfUnavailable();
            var error = LocatorRecordCodec.Validate(messageId.Span, newsgroup.Span, partitionId, articleNumber);
            if (error != ContractError.None)
            {
                throw new LocatorShardException($"Locator upsert rejected: {error}.");
            }

            var incoming = new LocatorMembershipReference(messageId.Span, newsgroup.Span, partitionId, articleNumber);
            PendingLocatorUpsert pending;
            var startFlush = false;
            lock (_gate)
            {
                ThrowIfUnavailableUnlocked();
                ThrowIfWriterLockLost();
                var identity = new MembershipIdentity(incoming.MessageIdBytes, incoming.NewsgroupBytes);
                if (_byIdentity.TryGetValue(identity, out var existing))
                {
                    if (existing.PartitionId == incoming.PartitionId && existing.ArticleNumber == incoming.ArticleNumber)
                    {
                        return LocatorUpsertStatus.AlreadyPresent;
                    }

                    throw new LocatorShardException(
                        "Locator membership identity conflict. The existing PartitionId or article number will not be overwritten.");
                }

                pending = new PendingLocatorUpsert(incoming);
                _pendingUpserts.Add(pending);
                if (_upsertFlushScheduled == 0)
                {
                    _upsertFlushScheduled = 1;
                    startFlush = true;
                }
            }

            if (startFlush)
            {
                await Task.Run(FlushPendingUpserts).ConfigureAwait(false);
            }

            return await pending.Completion.Task.ConfigureAwait(false);
        }

        /// <inheritdoc />
        /// <remarks>
        /// Dispose is serialised with lookup and upsert. It closes the append stream and releases the writer lock.
        /// </remarks>
        public ValueTask DisposeAsync()
        {
            lock (_gate)
            {
                if (_closed)
                {
                    return ValueTask.CompletedTask;
                }

                _closed = true;
                for (var i = 0; i < _pendingUpserts.Count; i++)
                {
                    _pendingUpserts[i].Completion.TrySetException(
                        new LocatorShardException("Locator shard is closed."));
                }

                _pendingUpserts.Clear();
                if (_stream is not null)
                {
                    _stream.Dispose();
                    _stream = null;
                }

                _writerLock.Dispose();
            }

            return ValueTask.CompletedTask;
        }

        /// <summary>Last committed locator log sequence recovered or written by this store.</summary>
        internal ulong LastCommittedLogSeq
        {
            get
            {
                lock (_gate)
                {
                    return _nextLogSeq == 0 ? 0 : _nextLogSeq - 1;
                }
            }
        }

        /// <summary>Returns independent copies of every derived membership reference.</summary>
        /// <returns>Membership references currently present in the recovered index.</returns>
        internal LocatorMembershipReference[] SnapshotMemberships()
        {
            lock (_gate)
            {
                ThrowIfUnavailableUnlocked();
                var copy = new LocatorMembershipReference[_byIdentity.Count];
                var index = 0;
                foreach (var reference in _byIdentity.Values)
                {
                    copy[index++] = reference.Clone();
                }

                return copy;
            }
        }

        /// <summary>
        /// Sets the next implicit log sequence for a focused overflow test.
        /// </summary>
        /// <param name="nextLogSeq">Sequence that the next successful append would consume.</param>
        internal void SetNextLogSequenceForTests(ulong nextLogSeq)
        {
            lock (_gate)
            {
                _nextLogSeq = nextLogSeq;
            }
        }

        private static LocatorShardStore Recover(LocatorShardOptions options, string shardDirectory, ExclusiveWriterLock writerLock)
        {
            FileStream? stream = null;
            try
            {
                InspectShardDirectory(shardDirectory);
                var logDirectory = Path.Combine(shardDirectory, "log");
                var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
                LocatorShardState? sidecar = null;
                var sidecarBytes = DurableFileStore.TryRead(sidecarPath);
                if (sidecarBytes is not null)
                {
                    sidecar = LocatorShardStateCodec.Decode(sidecarBytes);
                    if (sidecar.ShardId != options.ShardId)
                    {
                        throw new LocatorShardException($"Locator sidecar shard identity {sidecar.ShardId} does not match {options.ShardId}.");
                    }
                }

                if (!Directory.Exists(logDirectory))
                {
                    if (sidecar is not null && sidecar.LastCommittedLogSeq > 0)
                    {
                        throw new LocatorShardException("Locator sidecar watermark is ahead of a missing shard log. Recovery fails closed.");
                    }
                }
                else
                {
                    InspectLogDirectory(logDirectory);
                }

                var segments = Directory.Exists(logDirectory) ? ListSegments(logDirectory) : [];
                if (segments.Count == 0)
                {
                    if (sidecar is not null && sidecar.LastCommittedLogSeq > 0)
                    {
                        throw new LocatorShardException("Locator sidecar watermark is ahead of a missing shard log. Recovery fails closed.");
                    }

                    Directory.CreateDirectory(logDirectory);
                    InspectLogDirectory(logDirectory);
                    CreateSegment(options, logDirectory, 1, 1);
                    WriteSidecar(options, sidecarPath, 0);
                    var emptyPath = Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(1));
                    stream = new FileStream(emptyPath, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                    stream.Position = LocatorLimits.SegmentHeaderBytes;
                    var emptyStore = new LocatorShardStore(
                        options,
                        writerLock,
                        stream,
                        1,
                        1,
                        LocatorLimits.SegmentHeaderBytes,
                        new Dictionary<byte[], List<LocatorMembershipReference>>(ByteArrayComparer.Instance),
                        new Dictionary<MembershipIdentity, LocatorMembershipReference>())
                    {
                        DirectoryPath = shardDirectory,
                    };
                    stream = null;
                    return emptyStore;
                }

                if (segments[0].Id != 1)
                {
                    throw new LocatorShardException(
                        $"Locator first recognised segment identity {segments[0].Id} is not 1. Recovery fails closed.");
                }

                var byMessageId = new Dictionary<byte[], List<LocatorMembershipReference>>(ByteArrayComparer.Instance);
                var byIdentity = new Dictionary<MembershipIdentity, LocatorMembershipReference>();
                ulong nextSeq = 1;
                ulong segmentId = 1;
                long segmentBytes = LocatorLimits.SegmentHeaderBytes;
                ulong? committedWatermark = sidecar is null ? null : sidecar.LastCommittedLogSeq;

                for (var i = 0; i < segments.Count; i++)
                {
                    var expectedId = 1UL + (ulong)i;
                    if (segments[i].Id != expectedId)
                    {
                        throw new LocatorShardException($"Locator segment identity gap: expected {expectedId}, found {segments[i].Id}.");
                    }

                    var recovered = LocatorSegmentRecovery.Recover(
                        segments[i].Path,
                        options.ShardId,
                        segments[i].Id,
                        allowTornTail: i == segments.Count - 1,
                        options.Storage,
                        i == segments.Count - 1 ? committedWatermark : null);
                    if (i == 0 && recovered.Header.FirstLogSeq != 1)
                    {
                        throw new LocatorShardException($"Locator segment {segments[i].Id} first_log_seq {recovered.Header.FirstLogSeq} does not start at 1.");
                    }

                    if (i > 0 && recovered.Header.FirstLogSeq != nextSeq)
                    {
                        throw new LocatorShardException($"Locator segment {segments[i].Id} first_log_seq {recovered.Header.FirstLogSeq} does not follow {nextSeq}.");
                    }

                    foreach (var record in recovered.Records)
                    {
                        ApplyRecovered(byMessageId, byIdentity, record);
                    }

                    nextSeq = recovered.NextLogSeq;
                    segmentId = segments[i].Id;
                    segmentBytes = recovered.ValidLength;
                }

                var recoveredLastSeq = nextSeq - 1;
                if (sidecar is not null && sidecar.LastCommittedLogSeq > recoveredLastSeq)
                {
                    throw new LocatorShardException(
                        $"Locator sidecar watermark {sidecar.LastCommittedLogSeq} is ahead of recovered log sequence {recoveredLastSeq}. Recovery fails closed.");
                }

                var path = Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(segmentId));
                stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                stream.Position = segmentBytes;
                if (sidecar is null || sidecar.LastCommittedLogSeq != recoveredLastSeq)
                {
                    WriteSidecar(options, sidecarPath, recoveredLastSeq);
                }

                var store = new LocatorShardStore(options, writerLock, stream, segmentId, nextSeq, segmentBytes, byMessageId, byIdentity)
                {
                    DirectoryPath = shardDirectory,
                };
                stream = null;
                return store;
            }
            finally
            {
                stream?.Dispose();
            }
        }

        private static void ApplyRecovered(
            Dictionary<byte[], List<LocatorMembershipReference>> byMessageId,
            Dictionary<MembershipIdentity, LocatorMembershipReference> byIdentity,
            LocatorMembershipReference record)
        {
            var identity = new MembershipIdentity(record.MessageIdBytes, record.NewsgroupBytes);
            if (byIdentity.TryGetValue(identity, out var existing))
            {
                if (existing.PartitionId == record.PartitionId && existing.ArticleNumber == record.ArticleNumber)
                {
                    return;
                }

                throw new LocatorShardException(
                    "Locator log contains a membership identity conflict. Recovery fails closed.");
            }

            if (!byMessageId.TryGetValue(record.MessageIdBytes, out var list))
            {
                list = [];
                byMessageId[record.MessageIdBytes] = list;
                identity = new MembershipIdentity(record.MessageIdBytes, record.NewsgroupBytes);
            }
            else
            {
                identity = new MembershipIdentity(list[0].MessageIdBytes, record.NewsgroupBytes);
            }

            byIdentity[identity] = record;
            list.Add(record);
        }

        private void FlushPendingUpserts()
        {
            while (true)
            {
                PendingLocatorUpsert[] batch;
                lock (_gate)
                {
                    if (_pendingUpserts.Count == 0)
                    {
                        _upsertFlushScheduled = 0;
                        return;
                    }

                    batch = [.. _pendingUpserts];
                    _pendingUpserts.Clear();
                }

                try
                {
                    CommitBatch(batch);
                }
                catch (Exception ex)
                {
                    for (var i = 0; i < batch.Length; i++)
                    {
                        batch[i].Completion.TrySetException(ex);
                    }
                }
            }
        }

        private void CommitBatch(PendingLocatorUpsert[] batch)
        {
            lock (_gate)
            {
                ThrowIfUnavailableUnlocked();
                ThrowIfWriterLockLost();
                var inserted = new List<LocatorMembershipReference>(batch.Length);
                for (var i = 0; i < batch.Length; i++)
                {
                    var incoming = batch[i].Reference;
                    var identity = new MembershipIdentity(incoming.MessageIdBytes, incoming.NewsgroupBytes);
                    if (_byIdentity.TryGetValue(identity, out var existing))
                    {
                        if (existing.PartitionId == incoming.PartitionId && existing.ArticleNumber == incoming.ArticleNumber)
                        {
                            batch[i].Status = LocatorUpsertStatus.AlreadyPresent;
                            continue;
                        }

                        batch[i].Failure = new LocatorShardException(
                            "Locator membership identity conflict. The existing PartitionId or article number will not be overwritten.");
                        continue;
                    }

                    var duplicateInBatch = false;
                    for (var j = 0; j < inserted.Count; j++)
                    {
                        if (inserted[j].MessageId.AsSpan().SequenceEqual(incoming.MessageId)
                            && inserted[j].Newsgroup.AsSpan().SequenceEqual(incoming.Newsgroup))
                        {
                            if (inserted[j].PartitionId == incoming.PartitionId && inserted[j].ArticleNumber == incoming.ArticleNumber)
                            {
                                batch[i].Status = LocatorUpsertStatus.AlreadyPresent;
                            }
                            else
                            {
                                batch[i].Failure = new LocatorShardException(
                                    "Locator membership identity conflict. The existing PartitionId or article number will not be overwritten.");
                            }

                            duplicateInBatch = true;
                            break;
                        }
                    }

                    if (duplicateInBatch)
                    {
                        continue;
                    }

                    AppendFrame(incoming);
                    inserted.Add(incoming);
                    batch[i].Status = LocatorUpsertStatus.Inserted;
                }

                if (inserted.Count > 0)
                {
                    try
                    {
                        _options.Storage.FlushFile(_stream!);
                        WriteSidecar(_options, Path.Combine(DirectoryPath, LocatorShardStateCodec.FileName), _nextLogSeq - 1);
                    }
                    catch (Exception ex)
                    {
                        throw MarkWriterFailed(ex);
                    }

                    for (var i = 0; i < inserted.Count; i++)
                    {
                        Index(inserted[i]);
                    }
                }

                for (var i = 0; i < batch.Length; i++)
                {
                    if (batch[i].Failure is { } failure)
                    {
                        batch[i].Completion.TrySetException(failure);
                    }
                    else
                    {
                        batch[i].Completion.TrySetResult(batch[i].Status);
                    }
                }
            }
        }

        private void AppendFrame(LocatorMembershipReference reference)
        {
            var sizeError = LocatorRecordCodec.GetFrameSize(reference, out var frameBytes);
            if (sizeError != ContractError.None)
            {
                throw new LocatorShardException($"Locator frame encode failed: {sizeError}.");
            }

            if (_nextLogSeq == ulong.MaxValue)
            {
                _failure = new LocatorShardException("Locator log sequence overflow.");
                throw (LocatorShardException)_failure;
            }

            if (_segmentBytes > LocatorLimits.SegmentHeaderBytes && _segmentBytes + frameBytes > _options.MaxSegmentBytes)
            {
                try
                {
                    Rollover();
                }
                catch (Exception ex)
                {
                    throw MarkWriterFailed(ex);
                }
            }

            if (_segmentBytes + frameBytes > _options.MaxSegmentBytes)
            {
                throw new LocatorShardException("A single locator frame exceeds MaxSegmentBytes.");
            }

            var frame = new byte[frameBytes];
            var encodeError = LocatorRecordCodec.TryEncodeFrame(reference, frame, out _);
            if (encodeError != ContractError.None)
            {
                throw new LocatorShardException($"Locator frame encode failed: {encodeError}.");
            }

            try
            {
                _stream!.Write(frame);
                _segmentBytes += frameBytes;
            }
            catch (Exception ex)
            {
                throw MarkWriterFailed(ex);
            }

            _nextLogSeq++;
        }

        private void CommitNew(LocatorMembershipReference reference)
        {
            AppendFrame(reference);
            try
            {
                _options.Storage.FlushFile(_stream!);
                WriteSidecar(_options, Path.Combine(DirectoryPath, LocatorShardStateCodec.FileName), _nextLogSeq - 1);
            }
            catch (Exception ex)
            {
                throw MarkWriterFailed(ex);
            }

            Index(reference);
        }

        private void Index(LocatorMembershipReference reference)
        {
            if (!_byMessageId.TryGetValue(reference.MessageIdBytes, out var list))
            {
                list = [];
                _byMessageId[reference.MessageIdBytes] = list;
            }

            var stored = list.Count == 0
                ? reference
                : new LocatorMembershipReference(list[0].MessageIdBytes, reference.NewsgroupBytes, reference.PartitionId, reference.ArticleNumber);
            list.Add(stored);
            _byIdentity[new MembershipIdentity(stored.MessageIdBytes, stored.NewsgroupBytes)] = stored;
        }

        /// <summary>
        /// Closes the full active segment and creates the next identity with a matching first log sequence.
        /// </summary>
        /// <remarks>
        /// A crash after the new header is durable and before any frame is appended leaves a header-only final segment.
        /// Recovery treats that segment as empty and continues from the previous committed sequence.
        /// After the active stream is disposed, this method publishes the next stream only when every
        /// replacement step has succeeded. A failure leaves <c>_stream</c> unusable or unset so the
        /// caller can mark the writer failed. The previous committed segment is not rewritten here.
        /// </remarks>
        private void Rollover()
        {
            FileStream? next = null;
            var activeClosed = false;
            try
            {
                var active = _stream ?? throw new LocatorShardException("Locator rollover found no active append stream.");
                _options.Storage.FlushFile(active);
                _stream = null;
                active.Dispose();
                activeClosed = true;

                var nextSegmentId = _segmentId + 1;
                var logDirectory = Path.Combine(DirectoryPath, "log");
                CreateSegment(_options, logDirectory, nextSegmentId, _nextLogSeq);
                var path = Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(nextSegmentId));
                next = OpenAppendStream(path);
                next.Position = LocatorLimits.SegmentHeaderBytes;
                _stream = next;
                next = null;
                _segmentId = nextSegmentId;
                _segmentBytes = LocatorLimits.SegmentHeaderBytes;
            }
            catch
            {
                if (next is not null)
                {
                    if (ReferenceEquals(_stream, next))
                    {
                        _stream = null;
                    }

                    DisposeQuietly(next);
                }
                else if (activeClosed && _stream is not null)
                {
                    var published = _stream;
                    _stream = null;
                    DisposeQuietly(published);
                }

                throw;
            }
        }

        /// <summary>
        /// Opens the current locator segment for append after recovery or rollover.
        /// </summary>
        /// <param name="path">Recognised segment path.</param>
        /// <returns>A read-write stream positioned by the caller.</returns>
        private static FileStream OpenAppendStream(string path) =>
            new(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);

        /// <summary>
        /// Marks the live writer failed and returns the public <see cref="LocatorShardException"/>.
        /// </summary>
        /// <param name="exception">Original write, rollover, or durability failure.</param>
        /// <returns>The exception that the public operation must throw.</returns>
        /// <remarks>
        /// Subsequent lookup and upsert throw while this failure remains set. Reopen is required.
        /// </remarks>
        private LocatorShardException MarkWriterFailed(Exception exception)
        {
            _failure = exception is LocatorShardException locator
                ? locator
                : new LocatorShardException("The locator shard writer failed.", exception);
            return (LocatorShardException)_failure;
        }

        /// <summary>
        /// Disposes a stream created during a failed rollover without hiding the original failure.
        /// </summary>
        /// <param name="stream">Unpublished append stream, if one was opened.</param>
        private static void DisposeQuietly(FileStream? stream)
        {
            if (stream is null)
            {
                return;
            }

            try
            {
                stream.Dispose();
            }
            catch (Exception)
            {
                // Preserve the original rollover failure.
            }
        }

        private static void CreateSegment(LocatorShardOptions options, string logDirectory, ulong segmentId, ulong firstLogSeq)
        {
            var path = Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(segmentId));
            var header = new byte[LocatorLimits.SegmentHeaderBytes];
            var error = LocatorLogCodec.TryEncodeHeader(
                new LocatorSegmentHeader
                {
                    ShardId = options.ShardId,
                    SegmentId = segmentId,
                    FirstLogSeq = firstLogSeq,
                    CreatedUnix = (ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                },
                header);
            if (error != ContractError.None)
            {
                throw new LocatorShardException($"Unable to encode locator segment header: {error}.");
            }

            using (var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                stream.Write(header);
                options.Storage.FlushFile(stream);
            }

            options.Storage.FlushDirectory(logDirectory);
        }

        private static void WriteSidecar(LocatorShardOptions options, string sidecarPath, ulong lastCommittedLogSeq)
        {
            DurableFileStore.WriteAtomic(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState
                {
                    ShardId = options.ShardId,
                    LastCommittedLogSeq = lastCommittedLogSeq,
                }),
                options.Storage);
        }

        /// <summary>
        /// Fails closed when the shard directory contains anything other than the accepted Stage 2 entries.
        /// </summary>
        /// <param name="shardDirectory">Shard directory that already holds <c>writer.ovlk</c>.</param>
        /// <remarks>
        /// Accepted files are <c>writer.ovlk</c>, <c>state.ovls</c>, leftover <c>state.ovls.tmp</c> from an interrupted
        /// sidecar replacement, and unused derived <c>index.ovli</c>. The only accepted subdirectory is <c>log</c>.
        /// </remarks>
        private static void InspectShardDirectory(string shardDirectory)
        {
            foreach (var entry in Directory.GetFileSystemEntries(shardDirectory))
            {
                var name = Path.GetFileName(entry);
                if (Directory.Exists(entry))
                {
                    if (!string.Equals(name, "log", StringComparison.Ordinal))
                    {
                        throw new LocatorShardException($"Locator shard directory contains unexpected directory '{name}'. Recovery fails closed.");
                    }

                    continue;
                }

                if (name is "writer.ovlk" or "state.ovls" or "state.ovls.tmp" or "index.ovli" or "rebuild.ovlc" or "rebuild.ovlc.tmp")
                {
                    continue;
                }

                throw new LocatorShardException($"Locator shard directory contains unexpected file '{name}'. Recovery fails closed.");
            }
        }

        /// <summary>
        /// Fails closed when the log directory contains anything other than recognised locator segments.
        /// </summary>
        /// <param name="logDirectory">Shard <c>log</c> directory.</param>
        /// <remarks>
        /// The only accepted files are <c>{segmentId:x16}.ovll</c>. Subdirectories, temporary names, and any other
        /// <c>*.ovll</c> filename make authoritative log state ambiguous and fail closed.
        /// </remarks>
        private static void InspectLogDirectory(string logDirectory)
        {
            foreach (var entry in Directory.GetFileSystemEntries(logDirectory))
            {
                var name = Path.GetFileName(entry);
                if (Directory.Exists(entry))
                {
                    throw new LocatorShardException($"Locator log directory contains unexpected directory '{name}'. Recovery fails closed.");
                }

                if (!TryParseSegmentFileName(name, out _))
                {
                    throw new LocatorShardException($"Locator log directory contains unrecognised file '{name}'. Recovery fails closed.");
                }
            }
        }

        private static List<(ulong Id, string Path)> ListSegments(string directory)
        {
            var list = new List<(ulong Id, string Path)>();
            var seen = new HashSet<ulong>();
            foreach (var path in Directory.GetFiles(directory))
            {
                var name = Path.GetFileName(path);
                if (!TryParseSegmentFileName(name, out var id))
                {
                    throw new LocatorShardException($"Locator log directory contains unrecognised file '{name}'. Recovery fails closed.");
                }

                if (!seen.Add(id))
                {
                    throw new LocatorShardException($"Locator log directory contains duplicate segment identity {id}. Recovery fails closed.");
                }

                list.Add((id, path));
            }

            list.Sort((left, right) => left.Id.CompareTo(right.Id));
            return list;
        }

        /// <summary>
        /// Parses an exact locator segment file name.
        /// </summary>
        /// <param name="fileName">Directory entry name.</param>
        /// <param name="segmentId">Parsed identity when the name conforms.</param>
        /// <returns><see langword="true"/> when <paramref name="fileName"/> is <c>{id:x16}.ovll</c>.</returns>
        private static bool TryParseSegmentFileName(string fileName, out ulong segmentId)
        {
            segmentId = 0;
            if (fileName.Length != 16 + ".ovll".Length
                || !fileName.EndsWith(".ovll", StringComparison.Ordinal))
            {
                return false;
            }

            var stem = fileName[..16];
            if (!ulong.TryParse(stem, NumberStyles.HexNumber, CultureInfo.InvariantCulture, out segmentId))
            {
                return false;
            }

            return string.Equals(fileName, LocatorSegmentRecovery.FileName(segmentId), StringComparison.Ordinal);
        }

        private static int CompareLookupOrder(LocatorMembershipReference left, LocatorMembershipReference right)
        {
            var group = left.NewsgroupSpan.SequenceCompareTo(right.NewsgroupSpan);
            if (group != 0)
            {
                return group;
            }

            var partition = left.PartitionId.CompareTo(right.PartitionId);
            return partition != 0 ? partition : left.ArticleNumber.CompareTo(right.ArticleNumber);
        }

        private void ThrowIfUnavailable()
        {
            lock (_gate)
            {
                ThrowIfUnavailableUnlocked();
            }
        }

        private void ThrowIfUnavailableUnlocked()
        {
            if (_failure is not null)
            {
                throw new LocatorShardException("The locator shard writer has failed and must be reopened.", _failure);
            }

            if (_closed)
            {
                throw new LocatorShardException("The locator shard store is closed.");
            }
        }

        private void ThrowIfWriterLockLost()
        {
            try
            {
                _writerLock.ThrowIfNotHeld();
            }
            catch (IOException ex)
            {
                throw new LocatorShardException("Exclusive locator shard writer ownership has been lost. Writes fail closed.", ex);
            }
        }

        /// <summary>One queued locator insert waiting for the shared durable commit boundary.</summary>
        private sealed class PendingLocatorUpsert
        {
            public PendingLocatorUpsert(LocatorMembershipReference reference)
            {
                Reference = reference;
                Completion = new TaskCompletionSource<LocatorUpsertStatus>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            public LocatorMembershipReference Reference { get; }

            public TaskCompletionSource<LocatorUpsertStatus> Completion { get; }

            public LocatorUpsertStatus Status { get; set; }

            public Exception? Failure { get; set; }
        }
    }
}
