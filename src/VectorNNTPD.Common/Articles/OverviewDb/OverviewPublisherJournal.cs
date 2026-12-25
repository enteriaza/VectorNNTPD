using System.Buffers.Binary;
using System.IO.Hashing;
using System.Security.Cryptography;
using System.Text;

namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Durable OverviewDB publisher journal. Logical acceptance and membership state are append-only.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Format version 2 freezes one logical article and one membership record per canonical
    /// newsgroup. Version-1 journals are upgraded by a crash-safe rewrite that leaves the
    /// original file as <c>journal.v1.ovdj</c>. Version-1 records are never reinterpreted as version 2.
    /// </para>
    /// <para>
    /// Record checksums are IEEE CRC-32 (<see cref="Crc32"/>), not OverviewDB CRC-32C.
    /// A torn trailing record is truncated. A complete record that fails validation fails closed.
    /// RabbitMQ confirmation remains distinct from OverviewDB membership durability.
    /// </para>
    /// </remarks>
    internal sealed class OverviewPublisherJournal : IDisposable
    {
        /// <summary>Historical E1 partition identity. Version-2 membership records carry the live tail.</summary>
        public const ulong InitialPartitionId = 1;

        /// <summary>On-disk journal file name.</summary>
        public const string JournalFileName = "journal.ovdj";

        /// <summary>On-disk producer identity file name.</summary>
        public const string ProducerIdFileName = "producer.id";

        /// <summary>Backup name of a version-1 journal after a successful upgrade.</summary>
        public const string Version1BackupFileName = "journal.v1.ovdj";

        private const uint Magic = 0x4A44564F; // OVDJ little-endian
        private const ushort FormatVersion1 = 1;
        private const ushort FormatVersion2 = 2;
        private const byte RecordSubmit = 1;
        private const byte RecordPublished = 2;
        private const byte RecordLogicalSubmit = 10;
        private const byte RecordMembership = 11;
        private const byte RecordLogicalCompleted = 12;
        private const int HeaderBytes = 44;
        private const int PayloadLengthOffset = 40;
        private const int MaxPayloadBytes = 1_048_576;
        private const int ProducerIdFileBytes = 12;

        private readonly string _directory;
        private readonly string _journalPath;
        private readonly object _gate = new();
        private readonly Dictionary<ulong, OverviewJournalEntry> _pending = [];
        private readonly Dictionary<ulong, OverviewJournalMembership[]> _memberships = [];
        private readonly Dictionary<ulong, ulong> _nextPartitionSeq = [];
        private FileStream _stream;
        private ulong _nextLogicalSeq;
        private int _deferFlush;
        private bool _unflushed;
        private bool _disposed;
        private bool _faulted;

        private OverviewPublisherJournal(string directory, ulong producerId, FileStream stream)
        {
            _directory = directory;
            _journalPath = Path.Combine(directory, JournalFileName);
            ProducerId = producerId;
            _stream = stream;
            _nextLogicalSeq = 1;
        }

        /// <summary>Stable non-zero producer identity for this installation.</summary>
        public ulong ProducerId { get; }

        /// <summary>Historical E1 partition identity retained for logical RabbitMQ payloads.</summary>
        public ulong PartitionId => InitialPartitionId;

        /// <summary>Gets the journal directory.</summary>
        public string DirectoryPath => _directory;

        /// <summary>Opens or creates the journal in <paramref name="directory"/>.</summary>
        /// <param name="directory">Durable journal directory.</param>
        /// <returns>The recovered journal.</returns>
        /// <exception cref="InvalidOperationException">Thrown when identity or journal bytes are corrupt.</exception>
        public static OverviewPublisherJournal Open(string directory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(directory);
            Directory.CreateDirectory(directory);
            var producerId = LoadOrCreateProducerId(directory);
            CompleteInterruptedUpgrade(directory);
            var journalPath = Path.Combine(directory, JournalFileName);
            if (!File.Exists(journalPath))
            {
                using (var created = new FileStream(journalPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    created.Flush(flushToDisk: true);
                }
            }

            var journal = new OverviewPublisherJournal(
                directory,
                producerId,
                new FileStream(journalPath, FileMode.Open, FileAccess.ReadWrite, FileShare.None));
            try
            {
                journal.RecoverOrUpgrade();
                return journal;
            }
            catch
            {
                journal.Dispose();
                throw;
            }
        }

        /// <summary>Returns pending logical submissions in logical-sequence order.</summary>
        /// <returns>A snapshot of unpublished journal entries.</returns>
        public OverviewJournalEntry[] GetPending()
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                return [.. _pending.Values.OrderBy(static entry => entry.ProducerSeq)];
            }
        }

        /// <summary>
        /// Defers durable journal flushes until <see cref="FlushDeferred"/> or <see cref="EndDeferredFlush"/>.
        /// </summary>
        /// <remarks>
        /// Records are still appended and checksummed. They are not a crash-recovery boundary until a
        /// later flush. Callers must flush attempted state before remote publication and committed state
        /// before acknowledging a logical article.
        /// </remarks>
        public void BeginDeferredFlush()
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                _deferFlush++;
            }
        }

        /// <summary>Flushes deferred journal bytes to disk without ending the deferred region.</summary>
        public void FlushDeferred()
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                FlushUnflushedUnlocked();
            }
        }

        /// <summary>Ends one deferred-flush region and flushes any remaining journal bytes.</summary>
        public void EndDeferredFlush()
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                if (_deferFlush == 0)
                {
                    throw new InvalidOperationException("OverviewDB journal deferred flush is not active.");
                }

                _deferFlush--;
                if (_deferFlush == 0)
                {
                    FlushUnflushedUnlocked();
                }
            }
        }

        /// <summary>Returns one pending or completed logical entry when it is still pending.</summary>
        public OverviewJournalEntry? GetLogical(ulong logicalSeq)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                return _pending.TryGetValue(logicalSeq, out var entry) ? entry : null;
            }
        }

        /// <summary>Returns the frozen memberships of one logical article.</summary>
        public OverviewJournalMembership[] GetMemberships(ulong logicalSeq)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                return _memberships.TryGetValue(logicalSeq, out var memberships)
                    ? [.. memberships]
                    : [];
            }
        }

        /// <summary>Returns one frozen membership, or null when it is absent.</summary>
        public OverviewJournalMembership? GetMembership(ulong logicalSeq, byte[] newsgroup)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                return FindMembershipUnlocked(logicalSeq, newsgroup);
            }
        }

        /// <summary>
        /// Canonicalises, freezes the target membership set, assigns the next logical sequence,
        /// and durably appends one submission.
        /// </summary>
        /// <param name="record">Accepted CanonicalV1 article.</param>
        /// <returns>The durable journal entry.</returns>
        public OverviewJournalEntry Append(in ArticleRecord record)
        {
            var canonical = OverviewArticleCanonicaliser.Canonicalise(record);
            var frozen = FreezeGroups(canonical.Newsgroups);
            lock (_gate)
            {
                ThrowIfUnavailable();
                if (_nextLogicalSeq == 0)
                {
                    throw new InvalidOperationException("OverviewDB producer sequence overflow.");
                }

                var seq = _nextLogicalSeq;
                var payload = OverviewArticleV1Codec.Encode(canonical, ProducerId, seq);
                var created = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                var bytes = EncodeRecord(FormatVersion2, RecordLogicalSubmit, ProducerId, 0, seq, created, EncodeLogicalPayload(frozen, payload));
                try
                {
                    AppendAndFlush(bytes);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException)
                {
                    if (TryRecoverAfterFailedAppend(seq, out var recovered))
                    {
                        return recovered;
                    }

                    _faulted = true;
                    throw new InvalidOperationException("OverviewDB journal append failed.", ex);
                }

                var entry = new OverviewJournalEntry(ProducerId, InitialPartitionId, seq, payload, created);
                _pending.Add(seq, entry);
                _memberships[seq] = CreateUnresolved(seq, frozen);
                _nextLogicalSeq = seq == ulong.MaxValue ? 0 : seq + 1;
                return entry;
            }
        }

        /// <summary>
        /// Records a successful publisher confirm. This is not OverviewDB ingestion acknowledgement.
        /// </summary>
        /// <param name="producerSeq">Logical sequence of the confirmed submission.</param>
        public void MarkPublished(ulong producerSeq) => MarkLogicalCompleted(producerSeq);

        /// <summary>Marks a logical article complete after every frozen membership is durable.</summary>
        public void MarkLogicalCompleted(ulong logicalSeq)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                if (!_pending.ContainsKey(logicalSeq))
                {
                    return;
                }

                var created = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                var bytes = EncodeRecord(FormatVersion2, RecordLogicalCompleted, ProducerId, 0, logicalSeq, created, []);
                AppendState(bytes, logicalSeq);
                _pending.Remove(logicalSeq);
            }
        }

        /// <summary>Persists a resolved tail assignment. Existing frozen values cannot change.</summary>
        public void RecordMembershipResolved(
            ulong logicalSeq,
            byte[] newsgroup,
            ulong newsgroupId,
            ulong partitionId,
            int serverId,
            ulong generation)
        {
            UpdateMembership(logicalSeq, newsgroup, current =>
            {
                if (current.State is OverviewJournalMembershipState.Committed or OverviewJournalMembershipState.Rejected)
                {
                    return current;
                }

                if (current.PartitionId != 0
                    && (current.PartitionId != partitionId
                        || current.Generation != generation
                        || current.NewsgroupId != newsgroupId
                        || current.ServerId != serverId))
                {
                    throw new InvalidOperationException("A frozen membership assignment cannot be changed.");
                }

                return current.With(
                    newsgroupId: newsgroupId,
                    partitionId: partitionId,
                    serverId: serverId,
                    generation: generation,
                    state: current.ProducerSeq == 0
                        ? OverviewJournalMembershipState.Resolved
                        : current.State);
            });
        }

        /// <summary>Returns the next partition producer sequence that this journal will freeze.</summary>
        /// <param name="partitionId">Frozen partition identity.</param>
        /// <returns>One when the partition has no frozen sequence; otherwise last frozen sequence plus one.</returns>
        public ulong GetNextPartitionSequence(ulong partitionId)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                if (partitionId == 0)
                {
                    throw new InvalidOperationException("A membership sequence cannot be assigned before the tail is resolved.");
                }

                if (!_nextPartitionSeq.TryGetValue(partitionId, out var next))
                {
                    next = 1;
                }

                if (next == 0)
                {
                    throw new InvalidOperationException("OverviewDB partition producer sequence overflow.");
                }

                return next;
            }
        }

        /// <summary>Assigns the next partition producer sequence if one is not already frozen.</summary>
        public void AssignMembershipSequence(ulong logicalSeq, byte[] newsgroup) =>
            AssignMembershipSequence(logicalSeq, newsgroup, producerSeq: 0);

        /// <summary>
        /// Freezes <paramref name="producerSeq"/> when it is the next sequence on the partition stream.
        /// </summary>
        /// <param name="logicalSeq">Logical article sequence.</param>
        /// <param name="newsgroup">Canonical newsgroup name octets.</param>
        /// <param name="producerSeq">Catalogue-assigned sequence, or zero to use the journal next sequence.</param>
        public void AssignMembershipSequence(ulong logicalSeq, byte[] newsgroup, ulong producerSeq)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                var current = RequireMembershipUnlocked(logicalSeq, newsgroup);
                if (current.ProducerSeq != 0)
                {
                    if (producerSeq != 0 && current.ProducerSeq != producerSeq)
                    {
                        throw new InvalidOperationException("A frozen membership producer sequence cannot be changed.");
                    }

                    return;
                }

                if (current.PartitionId == 0)
                {
                    throw new InvalidOperationException("A membership sequence cannot be assigned before the tail is resolved.");
                }

                if (!_nextPartitionSeq.TryGetValue(current.PartitionId, out var next))
                {
                    next = 1;
                }

                if (next == 0)
                {
                    throw new InvalidOperationException("OverviewDB partition producer sequence overflow.");
                }

                if (producerSeq == 0)
                {
                    producerSeq = next;
                }
                else if (producerSeq != next)
                {
                    throw new InvalidOperationException("A frozen membership producer sequence must match the next partition sequence.");
                }

                var updated = current.With(producerSeq: producerSeq, state: OverviewJournalMembershipState.Assigned);
                PersistMembershipUnlocked(updated);
                _nextPartitionSeq[current.PartitionId] = producerSeq == ulong.MaxValue ? 0 : producerSeq + 1;
            }
        }

        /// <summary>Records that publication of a frozen membership was attempted.</summary>
        public void RecordMembershipAttempted(ulong logicalSeq, byte[] newsgroup)
        {
            UpdateMembership(logicalSeq, newsgroup, current =>
            {
                if (current.IsComplete)
                {
                    return current;
                }

                if (current.ProducerSeq == 0 || current.PartitionId == 0)
                {
                    throw new InvalidOperationException("A membership cannot be attempted before its assignment is frozen.");
                }

                return current.With(state: OverviewJournalMembershipState.Attempted);
            });
        }

        /// <summary>
        /// Records the authoritative NumberingService article number without completing catalogue settlement.
        /// </summary>
        /// <param name="logicalSeq">Logical article sequence.</param>
        /// <param name="newsgroup">Canonical newsgroup name octets.</param>
        /// <param name="articleNumber">Non-zero article number returned by NMRB.</param>
        /// <remarks>
        /// The number cannot change later. Journal settlement still requires OverviewDB to confirm
        /// the same identity and number. This is not OverviewDB catalogue durability.
        /// </remarks>
        public void RecordMembershipAllocated(ulong logicalSeq, byte[] newsgroup, ulong articleNumber)
        {
            if (articleNumber == 0)
            {
                throw new InvalidOperationException("An allocated membership requires a non-zero article number.");
            }

            UpdateMembership(logicalSeq, newsgroup, current =>
            {
                if (current.ArticleNumber != 0 && current.ArticleNumber != articleNumber)
                {
                    throw new InvalidOperationException("A frozen membership article number cannot be changed.");
                }

                if (current.IsComplete)
                {
                    return current;
                }

                return current.With(articleNumber: articleNumber);
            });
        }

        /// <summary>Records a durable or already-present membership. The article number cannot change later.</summary>
        public void RecordMembershipCommitted(ulong logicalSeq, byte[] newsgroup, ulong articleNumber, ulong producerSeq)
        {
            if (articleNumber == 0)
            {
                throw new InvalidOperationException("A committed membership requires a non-zero article number.");
            }

            UpdateMembership(logicalSeq, newsgroup, current =>
            {
                if (current.ArticleNumber != 0 && current.ArticleNumber != articleNumber)
                {
                    throw new InvalidOperationException("A frozen membership article number cannot be changed.");
                }

                if (current.ProducerSeq != 0 && producerSeq != 0 && current.ProducerSeq != producerSeq)
                {
                    throw new InvalidOperationException("A frozen membership producer sequence cannot be changed.");
                }

                return current.With(
                    articleNumber: articleNumber,
                    producerSeq: producerSeq == 0 ? current.ProducerSeq : producerSeq,
                    state: OverviewJournalMembershipState.Committed);
            });
        }

        /// <summary>Records a retryable or permanent membership failure without changing a frozen assignment.</summary>
        public void RecordMembershipFailed(ulong logicalSeq, byte[] newsgroup, string reason, bool rejected)
        {
            UpdateMembership(logicalSeq, newsgroup, current =>
            {
                if (current.IsComplete)
                {
                    return current;
                }

                return current.With(
                    state: rejected ? OverviewJournalMembershipState.Rejected : OverviewJournalMembershipState.FailedRetryable,
                    retryCount: current.RetryCount + 1,
                    lastFailure: reason);
            });
        }

        /// <inheritdoc />
        public void Dispose()
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                FlushUnflushedUnlocked();
                _disposed = true;
                _stream.Dispose();
            }
        }

        private void RecoverOrUpgrade()
        {
            lock (_gate)
            {
                var length = _stream.Length;
                if (length == 0)
                {
                    RecoverVersion2Unlocked();
                    return;
                }

                if (length < HeaderBytes + 4)
                {
                    TruncateTornTail(0);
                    RecoverVersion2Unlocked();
                    return;
                }

                _stream.Position = 0;
                var header = new byte[HeaderBytes];
                ReadExact(header);
                var payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(PayloadLengthOffset));
                if (payloadLen > MaxPayloadBytes)
                {
                    throw new InvalidOperationException("OverviewDB journal record payload length is invalid.");
                }

                var version = BinaryPrimitives.ReadUInt16LittleEndian(header.AsSpan(4));
                if (version == FormatVersion1)
                {
                    UpgradeVersion1Unlocked();
                    return;
                }

                if (version != FormatVersion2)
                {
                    throw new InvalidOperationException("OverviewDB journal format version is not supported.");
                }

                RecoverVersion2Unlocked();
            }
        }

        private void RecoverVersion2Unlocked()
        {
            _pending.Clear();
            _memberships.Clear();
            _nextPartitionSeq.Clear();
            var length = _stream.Length;
            _stream.Position = 0;
            var offset = 0L;
            ulong lastLogical = 0;
            while (offset < length)
            {
                if (!TryReadRecord(length, offset, FormatVersion2, out var record, out var torn))
                {
                    if (torn)
                    {
                        TruncateTornTail(offset);
                        break;
                    }
                }

                ApplyVersion2(record, ref lastLogical);
                offset += record.Length;
            }

            _nextLogicalSeq = lastLogical == ulong.MaxValue ? 0 : lastLogical + 1;
            if (lastLogical == 0)
            {
                _nextLogicalSeq = 1;
            }

            _stream.Position = _stream.Length;
            _faulted = false;
        }

        private void UpgradeVersion1Unlocked()
        {
            var recovered = ReadVersion1Records();
            _stream.Dispose();
            var upgradePath = _journalPath + ".upgrade";
            using (var upgrade = new FileStream(upgradePath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                foreach (var item in recovered)
                {
                    var decoded = OverviewArticleV1Codec.Decode(item.Payload);
                    var frozen = FreezeGroups([.. decoded.Newsgroups]);
                    var submit = EncodeRecord(
                        FormatVersion2,
                        RecordLogicalSubmit,
                        ProducerId,
                        0,
                        item.ProducerSeq,
                        item.CreatedUnixMs,
                        EncodeLogicalPayload(frozen, item.Payload));
                    upgrade.Write(submit);
                    if (item.Published)
                    {
                        var completed = EncodeRecord(
                            FormatVersion2,
                            RecordLogicalCompleted,
                            ProducerId,
                            0,
                            item.ProducerSeq,
                            item.CreatedUnixMs,
                            []);
                        upgrade.Write(completed);
                    }
                }

                upgrade.Flush(flushToDisk: true);
            }

            var backup = Path.Combine(_directory, Version1BackupFileName);
            if (File.Exists(_journalPath))
            {
                File.Move(_journalPath, backup, overwrite: false);
            }

            File.Move(upgradePath, _journalPath, overwrite: false);
            _stream = new FileStream(_journalPath, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            RecoverVersion2Unlocked();
        }

        private List<Version1Record> ReadVersion1Records()
        {
            var records = new List<Version1Record>();
            var pending = new Dictionary<ulong, Version1Record>();
            var length = _stream.Length;
            _stream.Position = 0;
            var offset = 0L;
            ulong lastSubmit = 0;
            while (offset < length)
            {
                if (!TryReadRecord(length, offset, FormatVersion1, out var record, out var torn))
                {
                    if (torn)
                    {
                        break;
                    }
                }

                var type = record[6];
                var producerId = BinaryPrimitives.ReadUInt64LittleEndian(record.AsSpan(8));
                var partitionId = BinaryPrimitives.ReadUInt64LittleEndian(record.AsSpan(16));
                var seq = BinaryPrimitives.ReadUInt64LittleEndian(record.AsSpan(24));
                var created = BinaryPrimitives.ReadInt64LittleEndian(record.AsSpan(32));
                var payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(record.AsSpan(PayloadLengthOffset));
                if (producerId != ProducerId || partitionId != InitialPartitionId || seq == 0)
                {
                    throw new InvalidOperationException("OverviewDB journal record identity does not match this installation.");
                }

                if (type == RecordSubmit)
                {
                    if (seq != lastSubmit + 1)
                    {
                        throw new InvalidOperationException("OverviewDB journal producer sequence is not contiguous.");
                    }

                    var payload = record.AsSpan(HeaderBytes, (int)payloadLen).ToArray();
                    var decoded = OverviewArticleV1Codec.Decode(payload);
                    if (decoded.ProducerId != producerId || decoded.ProducerSeq != seq)
                    {
                        throw new InvalidOperationException("OverviewDB journal payload identity does not match the record.");
                    }

                    pending[seq] = new Version1Record(seq, payload, created, Published: false);
                    lastSubmit = seq;
                }
                else if (type == RecordPublished && payloadLen == 0)
                {
                    if (pending.TryGetValue(seq, out var existing))
                    {
                        pending[seq] = existing with { Published = true };
                    }
                }
                else
                {
                    throw new InvalidOperationException("OverviewDB journal record type is invalid.");
                }

                offset += record.Length;
            }

            foreach (var item in pending.Values.OrderBy(static value => value.ProducerSeq))
            {
                records.Add(item);
            }

            return records;
        }

        private bool TryReadRecord(long length, long offset, ushort expectedVersion, out byte[] record, out bool torn)
        {
            record = [];
            torn = false;
            if (length - offset < HeaderBytes + 4)
            {
                torn = true;
                return false;
            }

            var header = new byte[HeaderBytes];
            ReadExact(header);
            var payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(PayloadLengthOffset));
            if (payloadLen > MaxPayloadBytes)
            {
                throw new InvalidOperationException("OverviewDB journal record payload length is invalid.");
            }

            var recordLen = HeaderBytes + (int)payloadLen + 4;
            if (length - offset < recordLen)
            {
                torn = true;
                return false;
            }

            record = new byte[recordLen];
            header.CopyTo(record, 0);
            if (payloadLen > 0)
            {
                ReadExact(record.AsSpan(HeaderBytes, (int)payloadLen));
            }

            ReadExact(record.AsSpan(HeaderBytes + (int)payloadLen, 4));
            ValidateRecord(record, expectedVersion);
            return true;
        }

        private void ApplyVersion2(byte[] record, ref ulong lastLogical)
        {
            var type = record[6];
            var producerId = BinaryPrimitives.ReadUInt64LittleEndian(record.AsSpan(8));
            var seq = BinaryPrimitives.ReadUInt64LittleEndian(record.AsSpan(24));
            var created = BinaryPrimitives.ReadInt64LittleEndian(record.AsSpan(32));
            var payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(record.AsSpan(PayloadLengthOffset));
            if (producerId != ProducerId || seq == 0)
            {
                throw new InvalidOperationException("OverviewDB journal record identity does not match this installation.");
            }

            var payload = record.AsSpan(HeaderBytes, (int)payloadLen).ToArray();
            if (type == RecordLogicalSubmit)
            {
                if (seq != lastLogical + 1)
                {
                    throw new InvalidOperationException("OverviewDB journal producer sequence is not contiguous.");
                }

                DecodeLogicalPayload(payload, out var frozen, out var protobuf);
                var decoded = OverviewArticleV1Codec.Decode(protobuf);
                if (decoded.ProducerId != producerId || decoded.ProducerSeq != seq)
                {
                    throw new InvalidOperationException("OverviewDB journal payload identity does not match the record.");
                }

                _pending[seq] = new OverviewJournalEntry(producerId, InitialPartitionId, seq, protobuf, created);
                _memberships[seq] = CreateUnresolved(seq, frozen);
                lastLogical = seq;
                return;
            }

            if (type == RecordMembership)
            {
                var membership = DecodeMembership(payload);
                if (membership.LogicalSeq != seq)
                {
                    throw new InvalidOperationException("OverviewDB journal membership identity does not match the record.");
                }

                ReplaceMembershipUnlocked(membership);
                if (membership.PartitionId != 0 && membership.ProducerSeq != 0)
                {
                    var next = membership.ProducerSeq == ulong.MaxValue ? 0 : membership.ProducerSeq + 1;
                    if (!_nextPartitionSeq.TryGetValue(membership.PartitionId, out var current) || membership.ProducerSeq >= current)
                    {
                        _nextPartitionSeq[membership.PartitionId] = next;
                    }
                }

                return;
            }

            if (type != RecordLogicalCompleted || payloadLen != 0)
            {
                throw new InvalidOperationException("OverviewDB journal record type is invalid.");
            }

            _pending.Remove(seq);
        }

        private bool TryRecoverAfterFailedAppend(ulong expectedSeq, out OverviewJournalEntry recovered)
        {
            recovered = null!;
            try
            {
                RecoverVersion2Unlocked();
            }
            catch (InvalidOperationException)
            {
                return false;
            }

            return _pending.TryGetValue(expectedSeq, out recovered!);
        }

        private void UpdateMembership(ulong logicalSeq, byte[] newsgroup, Func<OverviewJournalMembership, OverviewJournalMembership> update)
        {
            lock (_gate)
            {
                ThrowIfUnavailable();
                var current = RequireMembershipUnlocked(logicalSeq, newsgroup);
                var updated = update(current);
                if (!ReferenceEquals(updated, current) && !SameMembership(current, updated))
                {
                    PersistMembershipUnlocked(updated);
                }
            }
        }

        private void PersistMembershipUnlocked(OverviewJournalMembership membership)
        {
            var created = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var bytes = EncodeRecord(
                FormatVersion2,
                RecordMembership,
                ProducerId,
                membership.PartitionId,
                membership.LogicalSeq,
                created,
                EncodeMembership(membership));
            AppendState(bytes, membership.LogicalSeq);
            ReplaceMembershipUnlocked(membership);
        }

        private void AppendState(byte[] bytes, ulong logicalSeq)
        {
            try
            {
                AppendAndFlush(bytes);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException)
            {
                try
                {
                    RecoverVersion2Unlocked();
                }
                catch (InvalidOperationException)
                {
                    _faulted = true;
                    throw new InvalidOperationException("OverviewDB journal publication-state append failed.", ex);
                }

                if (StateAppendSucceeded(bytes, logicalSeq))
                {
                    return;
                }

                _faulted = true;
                throw new InvalidOperationException("OverviewDB journal publication-state append failed.", ex);
            }
        }

        /// <summary>True when recovery observed the intended durable state after a failed append.</summary>
        private bool StateAppendSucceeded(byte[] bytes, ulong logicalSeq)
        {
            var type = bytes[6];
            if (type == RecordLogicalCompleted)
            {
                return !_pending.ContainsKey(logicalSeq);
            }

            if (type != RecordMembership)
            {
                return false;
            }

            var payloadLen = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(PayloadLengthOffset));
            var expected = DecodeMembership(bytes.AsSpan(HeaderBytes, (int)payloadLen).ToArray());
            var current = FindMembershipUnlocked(logicalSeq, expected.Newsgroup);
            return current is not null && SameMembership(current, expected);
        }

        private OverviewJournalMembership RequireMembershipUnlocked(ulong logicalSeq, byte[] newsgroup) =>
            FindMembershipUnlocked(logicalSeq, newsgroup)
            ?? throw new InvalidOperationException("OverviewDB journal membership is not present.");

        private OverviewJournalMembership? FindMembershipUnlocked(ulong logicalSeq, byte[] newsgroup)
        {
            if (!_memberships.TryGetValue(logicalSeq, out var memberships))
            {
                return null;
            }

            for (var i = 0; i < memberships.Length; i++)
            {
                if (memberships[i].Newsgroup.AsSpan().SequenceEqual(newsgroup))
                {
                    return memberships[i];
                }
            }

            return null;
        }

        private void ReplaceMembershipUnlocked(OverviewJournalMembership membership)
        {
            if (!_memberships.TryGetValue(membership.LogicalSeq, out var memberships))
            {
                throw new InvalidOperationException("OverviewDB journal membership is not present.");
            }

            for (var i = 0; i < memberships.Length; i++)
            {
                if (memberships[i].Newsgroup.AsSpan().SequenceEqual(membership.Newsgroup))
                {
                    memberships[i] = membership;
                    return;
                }
            }

            throw new InvalidOperationException("OverviewDB journal membership is not present.");
        }

        private static bool SameMembership(OverviewJournalMembership left, OverviewJournalMembership right) =>
            left.State == right.State
            && left.ArticleNumber == right.ArticleNumber
            && left.ProducerSeq == right.ProducerSeq
            && left.PartitionId == right.PartitionId
            && left.Generation == right.Generation
            && left.RetryCount == right.RetryCount
            && string.Equals(left.LastFailure, right.LastFailure, StringComparison.Ordinal);

        private static OverviewJournalMembership[] CreateUnresolved(ulong logicalSeq, byte[][] frozen)
        {
            var memberships = new OverviewJournalMembership[frozen.Length];
            for (var i = 0; i < frozen.Length; i++)
            {
                memberships[i] = new OverviewJournalMembership(
                    logicalSeq,
                    frozen[i],
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    OverviewJournalMembershipState.Unresolved,
                    0,
                    null);
            }

            return memberships;
        }

        private static byte[][] FreezeGroups(byte[][] newsgroups)
        {
            var frozen = new byte[newsgroups.Length][];
            for (var i = 0; i < newsgroups.Length; i++)
            {
                frozen[i] = newsgroups[i];
            }

            Array.Sort(frozen, static (left, right) => left.AsSpan().SequenceCompareTo(right.AsSpan()));
            return frozen;
        }

        private static byte[] EncodeLogicalPayload(byte[][] frozen, byte[] protobuf)
        {
            var size = 2 + 4;
            for (var i = 0; i < frozen.Length; i++)
            {
                size += 2 + frozen[i].Length;
            }

            size += protobuf.Length;
            var payload = new byte[size];
            var offset = 0;
            BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(offset), (ushort)frozen.Length);
            offset += 2;
            for (var i = 0; i < frozen.Length; i++)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(offset), (ushort)frozen[i].Length);
                offset += 2;
                frozen[i].CopyTo(payload.AsSpan(offset));
                offset += frozen[i].Length;
            }

            BinaryPrimitives.WriteUInt32LittleEndian(payload.AsSpan(offset), (uint)protobuf.Length);
            offset += 4;
            protobuf.CopyTo(payload.AsSpan(offset));
            return payload;
        }

        private static void DecodeLogicalPayload(byte[] payload, out byte[][] frozen, out byte[] protobuf)
        {
            if (payload.Length < 6)
            {
                throw new InvalidOperationException("OverviewDB journal logical payload is invalid.");
            }

            var offset = 0;
            var count = BinaryPrimitives.ReadUInt16LittleEndian(payload.AsSpan(offset));
            offset += 2;
            frozen = new byte[count][];
            for (var i = 0; i < count; i++)
            {
                if (offset + 2 > payload.Length)
                {
                    throw new InvalidOperationException("OverviewDB journal logical payload is invalid.");
                }

                var length = BinaryPrimitives.ReadUInt16LittleEndian(payload.AsSpan(offset));
                offset += 2;
                if (offset + length > payload.Length)
                {
                    throw new InvalidOperationException("OverviewDB journal logical payload is invalid.");
                }

                frozen[i] = payload.AsSpan(offset, length).ToArray();
                offset += length;
            }

            if (offset + 4 > payload.Length)
            {
                throw new InvalidOperationException("OverviewDB journal logical payload is invalid.");
            }

            var protoLen = BinaryPrimitives.ReadUInt32LittleEndian(payload.AsSpan(offset));
            offset += 4;
            if (offset + protoLen != payload.Length)
            {
                throw new InvalidOperationException("OverviewDB journal logical payload is invalid.");
            }

            protobuf = payload.AsSpan(offset, (int)protoLen).ToArray();
        }

        private static byte[] EncodeMembership(OverviewJournalMembership membership)
        {
            var reason = membership.LastFailure is null ? [] : Encoding.UTF8.GetBytes(membership.LastFailure);
            var payload = new byte[8 + 2 + membership.Newsgroup.Length + 8 + 8 + 4 + 8 + 8 + 8 + 1 + 4 + 2 + reason.Length];
            var offset = 0;
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset), membership.LogicalSeq);
            offset += 8;
            BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(offset), (ushort)membership.Newsgroup.Length);
            offset += 2;
            membership.Newsgroup.CopyTo(payload.AsSpan(offset));
            offset += membership.Newsgroup.Length;
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset), membership.NewsgroupId);
            offset += 8;
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset), membership.PartitionId);
            offset += 8;
            BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(offset), membership.ServerId);
            offset += 4;
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset), membership.Generation);
            offset += 8;
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset), membership.ArticleNumber);
            offset += 8;
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset), membership.ProducerSeq);
            offset += 8;
            payload[offset++] = (byte)membership.State;
            BinaryPrimitives.WriteInt32LittleEndian(payload.AsSpan(offset), membership.RetryCount);
            offset += 4;
            BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(offset), (ushort)reason.Length);
            offset += 2;
            reason.CopyTo(payload.AsSpan(offset));
            return payload;
        }

        private static OverviewJournalMembership DecodeMembership(byte[] payload)
        {
            if (payload.Length < 8 + 2)
            {
                throw new InvalidOperationException("OverviewDB journal membership payload is invalid.");
            }

            var offset = 0;
            var logicalSeq = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset));
            offset += 8;
            var nameLen = BinaryPrimitives.ReadUInt16LittleEndian(payload.AsSpan(offset));
            offset += 2;
            if (offset + nameLen + 8 + 8 + 4 + 8 + 8 + 8 + 1 + 4 + 2 > payload.Length)
            {
                throw new InvalidOperationException("OverviewDB journal membership payload is invalid.");
            }

            var name = payload.AsSpan(offset, nameLen).ToArray();
            offset += nameLen;
            var newsgroupId = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset));
            offset += 8;
            var partitionId = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset));
            offset += 8;
            var serverId = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(offset));
            offset += 4;
            var generation = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset));
            offset += 8;
            var articleNumber = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset));
            offset += 8;
            var producerSeq = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset));
            offset += 8;
            var state = (OverviewJournalMembershipState)payload[offset++];
            var retryCount = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(offset));
            offset += 4;
            var reasonLen = BinaryPrimitives.ReadUInt16LittleEndian(payload.AsSpan(offset));
            offset += 2;
            if (offset + reasonLen != payload.Length)
            {
                throw new InvalidOperationException("OverviewDB journal membership payload is invalid.");
            }

            var reason = reasonLen == 0 ? null : Encoding.UTF8.GetString(payload, offset, reasonLen);
            return new OverviewJournalMembership(
                logicalSeq,
                name,
                newsgroupId,
                partitionId,
                serverId,
                generation,
                articleNumber,
                producerSeq,
                state,
                retryCount,
                reason);
        }

        private static void ValidateRecord(byte[] record, ushort expectedVersion)
        {
            if (BinaryPrimitives.ReadUInt32LittleEndian(record) != Magic
                || BinaryPrimitives.ReadUInt16LittleEndian(record.AsSpan(4)) != expectedVersion
                || record[7] != 0)
            {
                throw new InvalidOperationException("OverviewDB journal record header is invalid.");
            }

            var expected = BinaryPrimitives.ReadUInt32LittleEndian(record.AsSpan(record.Length - 4));
            var actual = IeeeCrc32(record.AsSpan(0, record.Length - 4));
            if (expected != actual)
            {
                throw new InvalidOperationException("OverviewDB journal record checksum is invalid.");
            }
        }

        private void AppendAndFlush(byte[] bytes)
        {
            _stream.Position = _stream.Length;
            _stream.Write(bytes);
            if (_deferFlush > 0)
            {
                _unflushed = true;
                return;
            }

            _stream.Flush(flushToDisk: true);
            _unflushed = false;
        }

        private void FlushUnflushedUnlocked()
        {
            if (!_unflushed)
            {
                return;
            }

            _stream.Flush(flushToDisk: true);
            _unflushed = false;
        }

        private void TruncateTornTail(long offset)
        {
            _stream.SetLength(offset);
            _stream.Flush(flushToDisk: true);
        }

        private void ReadExact(Span<byte> destination)
        {
            var read = 0;
            while (read < destination.Length)
            {
                var n = _stream.Read(destination[read..]);
                if (n == 0)
                {
                    throw new InvalidOperationException("OverviewDB journal ended unexpectedly.");
                }

                read += n;
            }
        }

        private void ThrowIfUnavailable()
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_faulted)
            {
                throw new InvalidOperationException("OverviewDB publisher journal is unusable after a failed durable write.");
            }
        }

        private static byte[] EncodeRecord(
            ushort version,
            byte type,
            ulong producerId,
            ulong partitionId,
            ulong seq,
            long created,
            byte[] payload)
        {
            var bytes = new byte[HeaderBytes + payload.Length + 4];
            BinaryPrimitives.WriteUInt32LittleEndian(bytes, Magic);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), version);
            bytes[6] = type;
            bytes[7] = 0;
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(8), producerId);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(16), partitionId);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(24), seq);
            BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(32), created);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(PayloadLengthOffset), (uint)payload.Length);
            payload.CopyTo(bytes.AsSpan(HeaderBytes));
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(bytes.Length - 4), IeeeCrc32(bytes.AsSpan(0, bytes.Length - 4)));
            return bytes;
        }

        /// <summary>Writes one version-1 submit record. Used only by compatibility tests.</summary>
        internal static byte[] EncodeVersion1Submit(ulong producerId, ulong seq, long created, byte[] payload) =>
            EncodeRecord(FormatVersion1, RecordSubmit, producerId, InitialPartitionId, seq, created, payload);

        /// <summary>Writes one version-1 published record. Used only by compatibility tests.</summary>
        internal static byte[] EncodeVersion1Published(ulong producerId, ulong seq, long created) =>
            EncodeRecord(FormatVersion1, RecordPublished, producerId, InitialPartitionId, seq, created, []);

        private static uint IeeeCrc32(ReadOnlySpan<byte> data) => Crc32.HashToUInt32(data);

        private static void CompleteInterruptedUpgrade(string directory)
        {
            var journalPath = Path.Combine(directory, JournalFileName);
            var upgradePath = journalPath + ".upgrade";
            var backupPath = Path.Combine(directory, Version1BackupFileName);
            if (!File.Exists(journalPath) && File.Exists(upgradePath) && File.Exists(backupPath))
            {
                File.Move(upgradePath, journalPath, overwrite: false);
                return;
            }

            if (!File.Exists(journalPath) && File.Exists(backupPath) && !File.Exists(upgradePath))
            {
                throw new InvalidOperationException("OverviewDB journal upgrade was interrupted before the version-2 file was installed.");
            }
        }

        private static ulong LoadOrCreateProducerId(string directory)
        {
            var path = Path.Combine(directory, ProducerIdFileName);
            var temp = path + ".tmp";
            if (File.Exists(path))
            {
                return ReadProducerId(path);
            }

            if (File.Exists(temp))
            {
                try
                {
                    var recovered = ReadProducerId(temp);
                    File.Move(temp, path, overwrite: false);
                    return recovered;
                }
                catch (InvalidOperationException)
                {
                    File.Delete(temp);
                }
            }

            ulong created;
            Span<byte> raw = stackalloc byte[8];
            do
            {
                RandomNumberGenerator.Fill(raw);
                created = BinaryPrimitives.ReadUInt64LittleEndian(raw);
            }
            while (created == 0);

            var file = new byte[ProducerIdFileBytes];
            BinaryPrimitives.WriteUInt64LittleEndian(file, created);
            BinaryPrimitives.WriteUInt32LittleEndian(file.AsSpan(8), IeeeCrc32(file.AsSpan(0, 8)));
            using (var stream = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                stream.Write(file);
                stream.Flush(flushToDisk: true);
            }

            File.Move(temp, path, overwrite: false);
            return created;
        }

        private static ulong ReadProducerId(string path)
        {
            var bytes = File.ReadAllBytes(path);
            if (bytes.Length != ProducerIdFileBytes)
            {
                throw new InvalidOperationException("OverviewDB producer identity file is corrupt.");
            }

            var id = BinaryPrimitives.ReadUInt64LittleEndian(bytes);
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(8));
            if (id == 0 || crc != IeeeCrc32(bytes.AsSpan(0, 8)))
            {
                throw new InvalidOperationException("OverviewDB producer identity file is corrupt.");
            }

            return id;
        }

        private readonly record struct Version1Record(ulong ProducerSeq, byte[] Payload, long CreatedUnixMs, bool Published);
    }

    /// <summary>One durable OverviewDB publisher submission.</summary>
    internal sealed class OverviewJournalEntry
    {
        /// <summary>Creates a recovered or newly appended journal entry.</summary>
        public OverviewJournalEntry(ulong producerId, ulong partitionId, ulong producerSeq, byte[] payload, long createdUnixMs)
        {
            ProducerId = producerId;
            PartitionId = partitionId;
            ProducerSeq = producerSeq;
            Payload = payload;
            CreatedUnixMs = createdUnixMs;
        }

        /// <summary>Stable producer identity.</summary>
        public ulong ProducerId { get; }

        /// <summary>Historical E1 partition identity for the logical RabbitMQ payload.</summary>
        public ulong PartitionId { get; }

        /// <summary>Logical producer sequence assigned once to this submission.</summary>
        public ulong ProducerSeq { get; }

        /// <summary>Exact serialized protobuf payload.</summary>
        public byte[] Payload { get; }

        /// <summary>UTC creation time in Unix milliseconds.</summary>
        public long CreatedUnixMs { get; }
    }
}
