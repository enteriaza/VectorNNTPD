using System.Collections.Concurrent;
using System.Diagnostics;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Simulator
{
    /// <summary>
    /// Durable simulated membership state and callback outbox.
    /// Commit and callback obligation become durable together after a batched flush.
    /// </summary>
    /// <remarks>
    /// Duplicate identity keeps the originally stored article number. An occupied article number
    /// with a different identity, or a stale owner generation, produces <see cref="NmcbEventKind.RejectedStale"/>.
    /// Replay stops at the first truncated or CRC-failed SIM1 frame and reconstructs undispatched outbox rows.
    /// </remarks>
    internal sealed class SimulatorStore : IDisposable
    {
        /// <summary>Simulator data directory that holds <c>simulator.log</c>.</summary>
        private readonly string _directory;

        /// <summary>Durable append-only SIM1 log path.</summary>
        private readonly string _logPath;

        /// <summary>Serializes in-memory membership, outbox, and log writes.</summary>
        private readonly object _gate = new();

        /// <summary>Memberships keyed by group hash and article number.</summary>
        private readonly Dictionary<MembershipKey, StoredMembership> _memberships = [];

        /// <summary>Memberships keyed by group hash and Message-ID hash.</summary>
        private readonly Dictionary<IdentityKey, StoredMembership> _identities = [];

        /// <summary>Per-group availability watermarks and last owner generation.</summary>
        private readonly Dictionary<HashKey, GroupRow> _groups = [];

        /// <summary>Undispatched callback outbox rows in insertion order.</summary>
        private readonly List<PendingOutbox> _pending = [];

        /// <summary>Commits waiting for the batch writer. Unused when batching has not started.</summary>
        private readonly List<PendingCommit> _queued = [];

        /// <summary>Append stream for the durable log. Opened after replay.</summary>
        private readonly FileStream _logStream;

        /// <summary>Cancels the batch writer. Null until <see cref="StartBatching"/>.</summary>
        private CancellationTokenSource? _batchCts;

        /// <summary>Long-running batch writer task. Null until <see cref="StartBatching"/>.</summary>
        private Task? _batchLoop;

        /// <summary>Next outbox identifier. Replayed from the log.</summary>
        private long _nextOutboxId = 1;

        /// <summary>Maximum commits coalesced into one persist batch. Raised to at least 1 on start.</summary>
        private int _batchRecords = 256;

        /// <summary>Batch linger interval in milliseconds. Raised to at least 1 on start.</summary>
        private int _batchIntervalMs = 2;

        /// <summary>True after the data directory has been flushed at least once.</summary>
        private bool _directoryFlushed;

        /// <summary>Optional persist-batch counters attached by the live simulator.</summary>
        private Diagnostics.SimulatorMetrics? _metrics;

        /// <summary>Opens or creates the simulator data directory and replays the durable log.</summary>
        /// <param name="directory">Directory that will contain <c>simulator.log</c>. Created if missing.</param>
        internal SimulatorStore(string directory)
        {
            _directory = directory;
            Directory.CreateDirectory(_directory);
            _logPath = Path.Combine(_directory, "simulator.log");
            var created = !File.Exists(_logPath);
            Replay();
            _logStream = DurableFile.OpenAppendStream(_logPath);
            if (created)
            {
                DurableFile.FlushToDisk(_logStream);
                DurableFile.FlushDirectory(_directory);
            }

            _directoryFlushed = true;
        }

        /// <summary>Attaches optional persist-batch counters used by the development simulator.</summary>
        /// <param name="metrics">Counters updated by persist and commit-wait paths.</param>
        internal void AttachMetrics(Diagnostics.SimulatorMetrics metrics) => _metrics = metrics;

        /// <summary>Gets the number of retained simulated memberships.</summary>
        internal int MembershipCount
        {
            get
            {
                lock (_gate)
                {
                    return _memberships.Count;
                }
            }
        }

        /// <summary>Starts the batched commit writer used by the live simulator path.</summary>
        /// <param name="batchRecords">Maximum commits per persist batch. Values below 1 become 1.</param>
        /// <param name="batchIntervalMs">Linger interval in milliseconds. Values below 1 become 1.</param>
        /// <remarks>A second call is a no-op. After this returns, <see cref="CommitAsync"/> queues work instead of persisting inline.</remarks>
        internal void StartBatching(int batchRecords, int batchIntervalMs)
        {
            if (_batchLoop is not null)
            {
                return;
            }

            _batchRecords = Math.Max(1, batchRecords);
            _batchIntervalMs = Math.Max(1, batchIntervalMs);
            _batchCts = new CancellationTokenSource();
            _batchLoop = Task.Factory.StartNew(
                () => RunBatchLoop(_batchCts.Token),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
        }

        /// <summary>Applies one numbered membership and records the callback obligation atomically.</summary>
        /// <param name="record">Numbered membership to commit.</param>
        /// <returns>The callback frame produced by the commit.</returns>
        internal NmcbFrame Commit(NmobRecord record) => CommitAsync(record).GetAwaiter().GetResult();

        /// <summary>Queues a generation-aware commit and completes after the containing batch is durable.</summary>
        /// <param name="record">Numbered membership to commit.</param>
        /// <returns>A task that completes with the callback frame after the persist flush.</returns>
        internal Task<NmcbFrame> CommitAsync(NmobRecord record)
        {
            if (_batchLoop is null)
            {
                lock (_gate)
                {
                    var callback = ApplyCommitAlreadyLocked(record);
                    PersistBatchAlreadyLocked([callback]);
                    return Task.FromResult(callback);
                }
            }

            var pending = new PendingCommit(record);
            lock (_gate)
            {
                _queued.Add(pending);
                Monitor.Pulse(_gate);
            }

            return AwaitCommitAsync(pending);
        }

        /// <summary>Awaits batch completion and records commit-wait duration when metrics are attached.</summary>
        /// <param name="pending">Queued commit.</param>
        /// <returns>The callback frame produced for <paramref name="pending"/>.</returns>
        private async Task<NmcbFrame> AwaitCommitAsync(PendingCommit pending)
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var callback = await pending.Completion.Task.ConfigureAwait(false);
            _metrics?.RecordCommitWait(System.Diagnostics.Stopwatch.GetTimestamp() - started);
            return callback;
        }

        /// <summary>Waits until a pending callback exists or the wait is cancelled.</summary>
        /// <param name="cancellationToken">Cancels the short delay used when the outbox is empty.</param>
        /// <returns>A task that completes when pending work may exist or cancellation is requested.</returns>
        /// <remarks>An empty outbox waits one millisecond; this is a poll, not a durable signal.</remarks>
        internal async Task WaitForPendingAsync(CancellationToken cancellationToken)
        {
            if (LoadPending(1).Count > 0)
            {
                return;
            }

            await Task.Delay(1, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Records a group snapshot callback.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <param name="groupOctets">Original group octets to echo on the callback.</param>
        internal void EnqueueSnapshot(byte[] groupHash, byte[] groupOctets)
        {
            lock (_gate)
            {
                var group = LoadGroupAlreadyLocked(groupHash);
                var frame = new NmcbFrame
                {
                    EventKind = NmcbEventKind.GroupSnapshot,
                    Flags = group.AvailableHigh == 0 ? (byte)0 : (byte)1,
                    AvailabilityVersion = group.AvailabilityVersion,
                    OwnerGeneration = group.LastOwnerGeneration,
                    AllocationGeneration = 0,
                    ArticleNumber = 0,
                    PreviousAllocationGeneration = 0,
                    StoredGeneration = 0,
                    AvailableHigh = group.AvailableHigh,
                    GroupHash = groupHash,
                    MessageIdHash = NmcbCodec.EmptyHash(),
                    PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                    StoredMessageIdHash = NmcbCodec.EmptyHash(),
                    GroupOctets = groupOctets,
                    MessageIdOctets = [],
                    PreviousMessageIdOctets = [],
                    StoredMessageIdOctets = [],
                };
                EnqueueAlreadyLocked(frame);
                PersistBatchAlreadyLocked([frame]);
            }
        }

        /// <summary>Records a current-state callback for one article number.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <param name="groupOctets">Original group octets to echo on the callback.</param>
        /// <param name="articleNumber">Article number whose stored state is reported. Missing memberships report zeros.</param>
        internal void EnqueueCurrentState(byte[] groupHash, byte[] groupOctets, ulong articleNumber)
        {
            lock (_gate)
            {
                var group = LoadGroupAlreadyLocked(groupHash);
                _memberships.TryGetValue(new MembershipKey(groupHash, articleNumber), out var existing);
                var frame = new NmcbFrame
                {
                    EventKind = NmcbEventKind.CurrentState,
                    Flags = group.AvailableHigh == 0 ? (byte)0 : (byte)1,
                    AvailabilityVersion = group.AvailabilityVersion,
                    OwnerGeneration = existing?.OwnerGeneration ?? 0,
                    AllocationGeneration = existing?.Generation ?? 0,
                    ArticleNumber = articleNumber,
                    PreviousAllocationGeneration = 0,
                    StoredGeneration = existing?.Generation ?? 0,
                    AvailableHigh = group.AvailableHigh,
                    GroupHash = groupHash,
                    MessageIdHash = existing?.MessageIdHash ?? NmcbCodec.EmptyHash(),
                    PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                    StoredMessageIdHash = existing?.MessageIdHash ?? NmcbCodec.EmptyHash(),
                    GroupOctets = groupOctets,
                    MessageIdOctets = existing?.MessageIdOctets ?? [],
                    PreviousMessageIdOctets = [],
                    StoredMessageIdOctets = existing?.MessageIdOctets ?? [],
                };
                EnqueueAlreadyLocked(frame);
                PersistBatchAlreadyLocked([frame]);
            }
        }

        /// <summary>Loads pending outbox payloads.</summary>
        /// <param name="limit">Maximum rows to return. Values below 1 become 1.</param>
        /// <returns>Pending identifiers and encoded NMCB payloads, in insertion order.</returns>
        internal List<(long Id, byte[] Payload)> LoadPending(int limit = 128)
        {
            lock (_gate)
            {
                var take = Math.Max(1, limit);
                var rows = new List<(long, byte[])>(Math.Min(take, _pending.Count));
                foreach (var item in _pending)
                {
                    if (rows.Count >= take)
                    {
                        break;
                    }

                    rows.Add((item.Id, item.Payload));
                }

                return rows;
            }
        }

        /// <summary>Marks several outbox rows dispatched after publication success.</summary>
        /// <param name="ids">Outbox identifiers to remove and record as dispatched in the durable log.</param>
        internal void MarkDispatched(IReadOnlyList<long> ids)
        {
            if (ids.Count == 0)
            {
                return;
            }

            lock (_gate)
            {
                var dispatched = new HashSet<long>(ids);
                _pending.RemoveAll(item => dispatched.Contains(item.Id));
                foreach (var id in ids)
                {
                    AppendDispatchedAlreadyLocked(id);
                }

                FlushLogAlreadyLocked();
            }
        }

        /// <inheritdoc />
        /// <remarks>
        /// Stops the batch writer, cancels queued commits, and disposes the log stream.
        /// </remarks>
        public void Dispose()
        {
            if (_batchCts is not null)
            {
                _batchCts.Cancel();
                lock (_gate)
                {
                    Monitor.PulseAll(_gate);
                }

                try
                {
                    _batchLoop?.GetAwaiter().GetResult();
                }
                catch (OperationCanceledException)
                {
                }

                _batchCts.Dispose();
            }

            lock (_gate)
            {
                foreach (var pending in _queued)
                {
                    pending.Completion.TrySetCanceled();
                }

                _queued.Clear();
                _logStream.Dispose();
            }
        }

        /// <summary>
        /// Applies one numbered membership under <see cref="_gate"/> and enqueues the resulting callback.
        /// Caller must persist the returned frame.
        /// </summary>
        /// <param name="record">Numbered membership to apply.</param>
        /// <returns>Committed, duplicate-identity, or rejected-stale callback.</returns>
        /// <exception cref="InvalidOperationException">Group octets fail <see cref="GroupName.TryValidate"/>.</exception>
        private NmcbFrame ApplyCommitAlreadyLocked(NmobRecord record)
        {
            var overview = OverviewArticleV1Codec.Decode(record.OverviewPayload.Span);
            if (!GroupName.TryValidate(record.GroupOctets, out var groupError))
            {
                throw new InvalidOperationException(groupError);
            }

            var group = LoadGroupAlreadyLocked(record.GroupHash, record.GroupOctets);
            if (record.OwnerGeneration < group.LastOwnerGeneration)
            {
                var stale = BuildRejected(record, overview.MessageId, group, storedGeneration: 0, storedHash: NmcbCodec.EmptyHash(), storedOctets: []);
                EnqueueAlreadyLocked(stale);
                return stale;
            }

            var identityKey = new IdentityKey(record.GroupHash, record.MessageIdHash);
            if (_identities.TryGetValue(identityKey, out var storedIdentity)
                && storedIdentity.MessageIdOctets.AsSpan().SequenceEqual(overview.MessageId)
                && storedIdentity.GroupOctets.AsSpan().SequenceEqual(record.GroupOctets))
            {
                group.LastOwnerGeneration = Math.Max(group.LastOwnerGeneration, record.OwnerGeneration);
                SaveGroupAlreadyLocked(record.GroupHash, group);
                var duplicate = BuildDuplicate(record, overview.MessageId, group, storedIdentity);
                EnqueueAlreadyLocked(duplicate);
                return duplicate;
            }

            var membershipKey = new MembershipKey(record.GroupHash, record.ArticleNumber);
            if (_memberships.TryGetValue(membershipKey, out var occupant))
            {
                if (occupant.Generation == record.AllocationGeneration
                    && occupant.MessageIdHash.AsSpan().SequenceEqual(record.MessageIdHash))
                {
                    group.LastOwnerGeneration = Math.Max(group.LastOwnerGeneration, record.OwnerGeneration);
                    SaveGroupAlreadyLocked(record.GroupHash, group);
                    var committed = BuildCommitted(record, overview.MessageId, group);
                    EnqueueAlreadyLocked(committed);
                    return committed;
                }

                var fault = BuildRejected(record, overview.MessageId, group, occupant.Generation, occupant.MessageIdHash, occupant.MessageIdOctets);
                EnqueueAlreadyLocked(fault);
                return fault;
            }

            var stored = new StoredMembership
            {
                Generation = record.AllocationGeneration,
                OwnerGeneration = record.OwnerGeneration,
                ArticleNumber = record.ArticleNumber,
                GroupHash = group.GroupHash,
                MessageIdHash = record.MessageIdHash,
                GroupOctets = group.GroupOctets,
                MessageIdOctets = overview.MessageId,
            };
            _memberships[membershipKey] = stored;
            _identities[identityKey] = stored;
            group.AvailableHigh = Math.Max(group.AvailableHigh, record.ArticleNumber);
            group.AvailabilityVersion++;
            group.LastOwnerGeneration = Math.Max(group.LastOwnerGeneration, record.OwnerGeneration);
            SaveGroupAlreadyLocked(record.GroupHash, group);
            var created = BuildCommitted(record, overview.MessageId, group);
            EnqueueAlreadyLocked(created);
            return created;
        }

        /// <summary>Coalesces queued commits, persists them, and completes each pending commit.</summary>
        /// <param name="cancellationToken">Stops the loop when dispose cancels batching.</param>
        private void RunBatchLoop(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    PendingCommit[] batch;
                    lock (_gate)
                    {
                        while (_queued.Count == 0 && !cancellationToken.IsCancellationRequested)
                        {
                            Monitor.Wait(_gate, _batchIntervalMs);
                        }

                        if (cancellationToken.IsCancellationRequested)
                        {
                            break;
                        }

                        if (_queued.Count < _batchRecords)
                        {
                            var lingerUntil = Environment.TickCount64 + _batchIntervalMs;
                            while (_queued.Count < _batchRecords && !cancellationToken.IsCancellationRequested)
                            {
                                var remaining = lingerUntil - Environment.TickCount64;
                                if (remaining <= 0)
                                {
                                    break;
                                }

                                Monitor.Wait(_gate, (int)Math.Max(1, remaining));
                            }
                        }

                        var take = Math.Min(_batchRecords, _queued.Count);
                        if (take == 0)
                        {
                            continue;
                        }

                        batch = [.. _queued.GetRange(0, take)];
                        _queued.RemoveRange(0, take);
                    }

                    try
                    {
                        lock (_gate)
                        {
                            var callbacks = new List<NmcbFrame>(batch.Length);
                            foreach (var pending in batch)
                            {
                                pending.Callback = ApplyCommitAlreadyLocked(pending.Record);
                                callbacks.Add(pending.Callback);
                            }

                            var persistStart = System.Diagnostics.Stopwatch.GetTimestamp();
                            PersistBatchAlreadyLocked(callbacks);
                            _metrics?.RecordPersistDuration(System.Diagnostics.Stopwatch.GetTimestamp() - persistStart);
                            _metrics?.RecordPersistBatch(callbacks.Count);
                        }

                        foreach (var pending in batch)
                        {
                            pending.Completion.TrySetResult(pending.Callback!);
                        }
                    }
                    catch (Exception ex)
                    {
                        foreach (var pending in batch)
                        {
                            pending.Completion.TrySetException(ex);
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Appends commit or callback records for each frame and flushes the log.
        /// Committed and duplicate-identity frames persist membership; other kinds persist the callback only.
        /// </summary>
        /// <param name="callbacks">Frames already applied to in-memory state.</param>
        private void PersistBatchAlreadyLocked(IReadOnlyList<NmcbFrame> callbacks)
        {
            foreach (var callback in callbacks)
            {
                if (callback.EventKind is NmcbEventKind.Committed or NmcbEventKind.DuplicateIdentity)
                {
                    AppendCommitAlreadyLocked(callback);
                }
                else
                {
                    AppendCallbackAlreadyLocked(callback);
                }
            }

            FlushLogAlreadyLocked();
        }

        /// <summary>Encodes a callback and appends it to the in-memory outbox with the next identifier.</summary>
        /// <param name="frame">Callback frame to enqueue.</param>
        private void EnqueueAlreadyLocked(NmcbFrame frame)
        {
            var payload = NmcbCodec.Encode(frame);
            _pending.Add(new PendingOutbox(_nextOutboxId, payload));
            _nextOutboxId++;
        }

        /// <summary>Appends a kind-1 commit record containing membership and the callback payload.</summary>
        /// <param name="callback">Committed or duplicate-identity callback.</param>
        private void AppendCommitAlreadyLocked(NmcbFrame callback)
        {
            var membership = _memberships.TryGetValue(new MembershipKey(callback.GroupHash, callback.ArticleNumber), out var stored)
                ? stored
                : _identities[new IdentityKey(callback.GroupHash, callback.MessageIdHash)];
            var payload = EncodeCommit(membership, callback);
            AppendRecordAlreadyLocked(1, payload);
        }

        /// <summary>Appends a kind-2 callback-only record.</summary>
        /// <param name="callback">Snapshot, current-state, or rejected callback.</param>
        private void AppendCallbackAlreadyLocked(NmcbFrame callback) =>
            AppendRecordAlreadyLocked(2, NmcbCodec.Encode(callback));

        /// <summary>Appends a kind-3 dispatched record for one outbox identifier.</summary>
        /// <param name="id">Outbox identifier that became durable after a successful confirm.</param>
        private void AppendDispatchedAlreadyLocked(long id)
        {
            var payload = new byte[8];
            NumberingBinary.WriteUInt64(payload, (ulong)id);
            AppendRecordAlreadyLocked(3, payload);
        }

        /// <summary>Writes one SIM1 frame: magic, kind, payload length, payload, CRC-32C trailer.</summary>
        /// <param name="kind">Record kind: 1 commit, 2 callback, 3 dispatched.</param>
        /// <param name="payload">Kind-specific payload.</param>
        private void AppendRecordAlreadyLocked(byte kind, ReadOnlySpan<byte> payload)
        {
            var frame = new byte[4 + 1 + 4 + payload.Length + 4];
            "SIM1"u8.CopyTo(frame);
            frame[4] = kind;
            NumberingBinary.WriteUInt32(frame.AsSpan(5), (uint)payload.Length);
            payload.CopyTo(frame.AsSpan(9));
            NumberingCrc.WriteTrailer(frame);
            DurableFile.Append(_logStream, frame);
        }

        /// <summary>Flushes the log to disk and, once, flushes the data directory.</summary>
        private void FlushLogAlreadyLocked()
        {
            DurableFile.FlushToDisk(_logStream);
            if (!_directoryFlushed)
            {
                DurableFile.FlushDirectory(_directory);
                _directoryFlushed = true;
            }
        }

        /// <summary>
        /// Rebuilds memberships, groups, and undispatched outbox rows from <c>simulator.log</c>.
        /// Stops at the first incomplete, truncated, or CRC-failed frame.
        /// </summary>
        private void Replay()
        {
            if (!File.Exists(_logPath))
            {
                return;
            }

            var bytes = File.ReadAllBytes(_logPath);
            var offset = 0;
            var pending = new Dictionary<long, byte[]>();
            long nextId = 1;
            while (offset + 13 <= bytes.Length)
            {
                if (!bytes.AsSpan(offset, 4).SequenceEqual("SIM1"u8))
                {
                    break;
                }

                var kind = bytes[offset + 4];
                var length = NumberingBinary.ReadUInt32(bytes.AsSpan(offset + 5));
                var frameLength = 9 + (int)length + 4;
                if (offset + frameLength > bytes.Length || !NumberingCrc.TrailerMatches(bytes.AsSpan(offset, frameLength)))
                {
                    break;
                }

                var payload = bytes.AsSpan(offset + 9, (int)length);
                if (kind == 1)
                {
                    ApplyPersistedCommit(payload);
                    pending[nextId] = NmcbCodec.Encode(DecodeCommitCallback(payload));
                    nextId++;
                }
                else if (kind == 2)
                {
                    pending[nextId] = payload.ToArray();
                    nextId++;
                }
                else if (kind == 3 && payload.Length == 8)
                {
                    pending.Remove((long)NumberingBinary.ReadUInt64(payload));
                }

                offset += frameLength;
            }

            foreach (var pair in pending.OrderBy(static item => item.Key))
            {
                _pending.Add(new PendingOutbox(pair.Key, pair.Value));
            }

            _nextOutboxId = nextId;
        }

        /// <summary>Applies a persisted kind-1 membership into in-memory indexes.</summary>
        /// <param name="payload">Kind-1 payload.</param>
        private void ApplyPersistedCommit(ReadOnlySpan<byte> payload)
        {
            var stored = DecodeCommitMembership(payload);
            var membershipKey = new MembershipKey(stored.GroupHash, stored.ArticleNumber);
            _memberships[membershipKey] = stored;
            _identities[new IdentityKey(stored.GroupHash, stored.MessageIdHash)] = stored;
            var group = LoadGroupAlreadyLocked(stored.GroupHash, stored.GroupOctets);
            group.AvailableHigh = Math.Max(group.AvailableHigh, stored.ArticleNumber);
            group.AvailabilityVersion = Math.Max(group.AvailabilityVersion, stored.AvailabilityVersion);
            group.LastOwnerGeneration = Math.Max(group.LastOwnerGeneration, stored.OwnerGeneration);
            SaveGroupAlreadyLocked(stored.GroupHash, group);
        }

        /// <summary>Encodes membership, availability, and the callback frame into a kind-1 payload.</summary>
        /// <param name="membership">Stored membership after the commit.</param>
        /// <param name="callback">Callback produced by the commit.</param>
        /// <returns>Encoded kind-1 payload.</returns>
        private static byte[] EncodeCommit(StoredMembership membership, NmcbFrame callback)
        {
            var callbackBytes = NmcbCodec.Encode(callback);
            var size = 32 + 8 + 8 + 8 + 32 + 2 + membership.GroupOctets.Length + 2 + membership.MessageIdOctets.Length + 8 + 8 + callbackBytes.Length;
            var payload = new byte[size];
            membership.GroupHash.CopyTo(payload.AsSpan());
            NumberingBinary.WriteUInt64(payload.AsSpan(32), membership.ArticleNumber);
            NumberingBinary.WriteUInt64(payload.AsSpan(40), membership.Generation);
            NumberingBinary.WriteUInt64(payload.AsSpan(48), membership.OwnerGeneration);
            membership.MessageIdHash.CopyTo(payload.AsSpan(56));
            NumberingBinary.WriteUInt16(payload.AsSpan(88), (ushort)membership.GroupOctets.Length);
            membership.GroupOctets.CopyTo(payload.AsSpan(90));
            var offset = 90 + membership.GroupOctets.Length;
            NumberingBinary.WriteUInt16(payload.AsSpan(offset), (ushort)membership.MessageIdOctets.Length);
            membership.MessageIdOctets.CopyTo(payload.AsSpan(offset + 2));
            offset += 2 + membership.MessageIdOctets.Length;
            NumberingBinary.WriteUInt64(payload.AsSpan(offset), callback.AvailableHigh);
            NumberingBinary.WriteUInt64(payload.AsSpan(offset + 8), callback.AvailabilityVersion);
            callbackBytes.CopyTo(payload.AsSpan(offset + 16));
            return payload;
        }

        /// <summary>Decodes membership fields from a kind-1 payload.</summary>
        /// <param name="payload">Kind-1 payload.</param>
        /// <returns>Stored membership used to restore indexes.</returns>
        private static StoredMembership DecodeCommitMembership(ReadOnlySpan<byte> payload)
        {
            var groupLength = NumberingBinary.ReadUInt16(payload[88..]);
            var groupOctets = payload.Slice(90, groupLength).ToArray();
            var messageLength = NumberingBinary.ReadUInt16(payload[(90 + groupLength)..]);
            var messageOctets = payload.Slice(92 + groupLength, messageLength).ToArray();
            var trailer = 92 + groupLength + messageLength;
            return new StoredMembership
            {
                GroupHash = payload[..32].ToArray(),
                ArticleNumber = NumberingBinary.ReadUInt64(payload[32..]),
                Generation = NumberingBinary.ReadUInt64(payload[40..]),
                OwnerGeneration = NumberingBinary.ReadUInt64(payload[48..]),
                MessageIdHash = payload.Slice(56, 32).ToArray(),
                GroupOctets = groupOctets,
                MessageIdOctets = messageOctets,
                AvailabilityVersion = NumberingBinary.ReadUInt64(payload[(trailer + 8)..]),
            };
        }

        /// <summary>Decodes the callback frame stored at the end of a kind-1 payload.</summary>
        /// <param name="payload">Kind-1 payload.</param>
        /// <returns>The single NMCB frame encoded in the payload trailer.</returns>
        private static NmcbFrame DecodeCommitCallback(ReadOnlySpan<byte> payload)
        {
            var groupLength = NumberingBinary.ReadUInt16(payload[88..]);
            var messageLength = NumberingBinary.ReadUInt16(payload[(90 + groupLength)..]);
            var callbackOffset = 92 + groupLength + messageLength + 16;
            AssertDecode(payload[callbackOffset..], out var frame);
            return frame;
        }

        /// <summary>Decodes a single-record NMCB body used by replay.</summary>
        /// <param name="body">Encoded NMCB body.</param>
        /// <param name="frame">Decoded first record.</param>
        /// <exception cref="InvalidOperationException">The body is malformed or does not contain exactly one record.</exception>
        private static void AssertDecode(ReadOnlySpan<byte> body, out NmcbFrame frame)
        {
            if (!NmcbCodec.TryDecode(body.ToArray(), 2_097_152, out var batch, out var error) || batch is null || batch.Records.Count != 1)
            {
                throw new InvalidOperationException(error);
            }

            frame = batch.Records[0];
        }

        /// <summary>Loads or creates a group row without supplying group octets.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <returns>The in-memory group row.</returns>
        private GroupRow LoadGroupAlreadyLocked(byte[] groupHash) => LoadGroupAlreadyLocked(groupHash, []);

        /// <summary>Loads or creates a group row, filling empty group octets when supplied.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <param name="groupOctets">Original group octets, or empty when unknown.</param>
        /// <returns>The in-memory group row.</returns>
        private GroupRow LoadGroupAlreadyLocked(byte[] groupHash, byte[] groupOctets)
        {
            var key = new HashKey(groupHash);
            if (_groups.TryGetValue(key, out var group))
            {
                if (group.GroupOctets.Length == 0 && groupOctets.Length > 0)
                {
                    group.GroupHash = groupHash;
                    group.GroupOctets = groupOctets;
                }

                return group;
            }

            group = new GroupRow
            {
                GroupHash = groupHash,
                GroupOctets = groupOctets,
            };
            _groups[key] = group;
            return group;
        }

        /// <summary>Stores the current group row under its hash key.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <param name="group">Updated group row.</param>
        private void SaveGroupAlreadyLocked(byte[] groupHash, GroupRow group) => _groups[new HashKey(groupHash)] = group;

        /// <summary>Builds a committed callback for a newly stored or redelivered identical membership.</summary>
        /// <param name="record">Incoming NMOB record.</param>
        /// <param name="messageIdOctets">Message-ID octets decoded from the overview payload.</param>
        /// <param name="group">Group row after the commit.</param>
        /// <returns>A committed NMCB frame.</returns>
        private static NmcbFrame BuildCommitted(NmobRecord record, byte[] messageIdOctets, GroupRow group) =>
            new()
            {
                EventKind = NmcbEventKind.Committed,
                Flags = 1,
                AvailabilityVersion = group.AvailabilityVersion,
                OwnerGeneration = record.OwnerGeneration,
                AllocationGeneration = record.AllocationGeneration,
                ArticleNumber = record.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = 0,
                AvailableHigh = group.AvailableHigh,
                GroupHash = record.GroupHash,
                MessageIdHash = record.MessageIdHash,
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = NmcbCodec.EmptyHash(),
                GroupOctets = record.GroupOctets,
                MessageIdOctets = messageIdOctets,
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = [],
            };

        /// <summary>Builds a duplicate-identity callback that keeps the originally stored article number.</summary>
        /// <param name="record">Incoming NMOB record.</param>
        /// <param name="messageIdOctets">Message-ID octets decoded from the overview payload.</param>
        /// <param name="group">Group row after owner-generation update.</param>
        /// <param name="stored">Originally stored membership.</param>
        /// <returns>A duplicate-identity NMCB frame.</returns>
        private static NmcbFrame BuildDuplicate(NmobRecord record, byte[] messageIdOctets, GroupRow group, StoredMembership stored) =>
            new()
            {
                EventKind = NmcbEventKind.DuplicateIdentity,
                Flags = 1,
                AvailabilityVersion = group.AvailabilityVersion,
                OwnerGeneration = record.OwnerGeneration,
                AllocationGeneration = record.AllocationGeneration,
                ArticleNumber = stored.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = stored.Generation,
                AvailableHigh = group.AvailableHigh,
                GroupHash = record.GroupHash,
                MessageIdHash = record.MessageIdHash,
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = stored.MessageIdHash,
                GroupOctets = record.GroupOctets,
                MessageIdOctets = messageIdOctets,
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = stored.MessageIdOctets,
            };

        /// <summary>Builds a rejected-stale callback for a stale owner generation or occupied article number.</summary>
        /// <param name="record">Incoming NMOB record.</param>
        /// <param name="messageIdOctets">Message-ID octets decoded from the overview payload.</param>
        /// <param name="group">Current group row.</param>
        /// <param name="storedGeneration">Generation of the occupying membership, or 0 when none.</param>
        /// <param name="storedHash">Message-ID hash of the occupying membership, or empty.</param>
        /// <param name="storedOctets">Message-ID octets of the occupying membership, or empty.</param>
        /// <returns>A rejected-stale NMCB frame.</returns>
        private static NmcbFrame BuildRejected(
            NmobRecord record,
            byte[] messageIdOctets,
            GroupRow group,
            ulong storedGeneration,
            byte[] storedHash,
            byte[] storedOctets) =>
            new()
            {
                EventKind = NmcbEventKind.RejectedStale,
                Flags = group.AvailableHigh == 0 ? (byte)0 : (byte)1,
                AvailabilityVersion = group.AvailabilityVersion,
                OwnerGeneration = record.OwnerGeneration,
                AllocationGeneration = record.AllocationGeneration,
                ArticleNumber = record.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = storedGeneration,
                AvailableHigh = group.AvailableHigh,
                GroupHash = record.GroupHash,
                MessageIdHash = record.MessageIdHash,
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = storedHash,
                GroupOctets = record.GroupOctets,
                MessageIdOctets = messageIdOctets,
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = storedOctets,
            };

        /// <summary>Queued commit waiting for the batch writer to persist and complete.</summary>
        private sealed class PendingCommit
        {
            /// <summary>Creates a pending commit for <paramref name="record"/>.</summary>
            /// <param name="record">Numbered membership to commit.</param>
            internal PendingCommit(NmobRecord record)
            {
                Record = record;
                Completion = new TaskCompletionSource<NmcbFrame>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            /// <summary>Gets the numbered membership being committed.</summary>
            internal NmobRecord Record { get; }

            /// <summary>
            /// Callback produced after apply, or <see langword="null"/> until the persist batch finishes.
            /// </summary>
            internal NmcbFrame? Callback { get; set; }

            /// <summary>Gets the completion source signaled after the persist flush or a batch failure.</summary>
            internal TaskCompletionSource<NmcbFrame> Completion { get; }
        }

        /// <summary>One undispatched outbox row.</summary>
        /// <param name="Id">Monotonic outbox identifier.</param>
        /// <param name="Payload">Encoded single-record NMCB body.</param>
        private readonly record struct PendingOutbox(long Id, byte[] Payload);

        /// <summary>In-memory simulated membership retained for identity and article-number lookup.</summary>
        private sealed class StoredMembership
        {
            /// <summary>Gets the allocation generation stored with the membership.</summary>
            internal required ulong Generation { get; init; }

            /// <summary>Gets the owner generation that stored the membership.</summary>
            internal required ulong OwnerGeneration { get; init; }

            /// <summary>Gets the stored article number.</summary>
            internal required ulong ArticleNumber { get; init; }

            /// <summary>Gets the group hash.</summary>
            internal required byte[] GroupHash { get; init; }

            /// <summary>Gets the Message-ID hash.</summary>
            internal required byte[] MessageIdHash { get; init; }

            /// <summary>Gets the original group octets.</summary>
            internal required byte[] GroupOctets { get; init; }

            /// <summary>Gets the original Message-ID octets.</summary>
            internal required byte[] MessageIdOctets { get; init; }

            /// <summary>Gets the availability version stored with the commit, used during replay.</summary>
            internal ulong AvailabilityVersion { get; init; }
        }

        /// <summary>Per-group availability watermark and last observed owner generation.</summary>
        private sealed class GroupRow
        {
            /// <summary>32-byte group hash of the simulated group.</summary>
            internal byte[] GroupHash { get; set; } = [];

            /// <summary>Exact original group octets used for identity comparison.</summary>
            internal byte[] GroupOctets { get; set; } = [];

            /// <summary>Highest stored available article number. Zero means the group is empty.</summary>
            internal ulong AvailableHigh { get; set; }

            /// <summary>Availability version incremented on each new commit.</summary>
            internal ulong AvailabilityVersion { get; set; }

            /// <summary>Highest owner generation that successfully committed to this group. Older generations are rejected.</summary>
            internal ulong LastOwnerGeneration { get; set; }
        }

        /// <summary>Dictionary key for group hash plus article number. Equality compares hash octets.</summary>
        private readonly struct MembershipKey : IEquatable<MembershipKey>
        {
            /// <summary>Group hash octets.</summary>
            private readonly byte[] _groupHash;

            /// <summary>Article number.</summary>
            private readonly ulong _articleNumber;

            /// <summary>Creates a membership key.</summary>
            /// <param name="groupHash">Group hash octets. The array is retained, not copied.</param>
            /// <param name="articleNumber">Article number.</param>
            internal MembershipKey(byte[] groupHash, ulong articleNumber)
            {
                _groupHash = groupHash;
                _articleNumber = articleNumber;
            }

            /// <inheritdoc />
            public bool Equals(MembershipKey other) =>
                _articleNumber == other._articleNumber && _groupHash.AsSpan().SequenceEqual(other._groupHash);

            /// <inheritdoc />
            public override bool Equals(object? obj) => obj is MembershipKey other && Equals(other);

            /// <inheritdoc />
            public override int GetHashCode()
            {
                var hash = new HashCode();
                hash.AddBytes(_groupHash);
                hash.Add(_articleNumber);
                return hash.ToHashCode();
            }
        }

        /// <summary>Dictionary key for group hash plus Message-ID hash. Equality compares both octet arrays.</summary>
        private readonly struct IdentityKey : IEquatable<IdentityKey>
        {
            /// <summary>Group hash octets.</summary>
            private readonly byte[] _groupHash;

            /// <summary>Message-ID hash octets.</summary>
            private readonly byte[] _messageIdHash;

            /// <summary>Creates an identity key.</summary>
            /// <param name="groupHash">Group hash octets. The array is retained, not copied.</param>
            /// <param name="messageIdHash">Message-ID hash octets. The array is retained, not copied.</param>
            internal IdentityKey(byte[] groupHash, byte[] messageIdHash)
            {
                _groupHash = groupHash;
                _messageIdHash = messageIdHash;
            }

            /// <inheritdoc />
            public bool Equals(IdentityKey other) =>
                _groupHash.AsSpan().SequenceEqual(other._groupHash) && _messageIdHash.AsSpan().SequenceEqual(other._messageIdHash);

            /// <inheritdoc />
            public override bool Equals(object? obj) => obj is IdentityKey other && Equals(other);

            /// <inheritdoc />
            public override int GetHashCode()
            {
                var hash = new HashCode();
                hash.AddBytes(_groupHash);
                hash.AddBytes(_messageIdHash);
                return hash.ToHashCode();
            }
        }

        /// <summary>Dictionary key wrapping a hash octet array.</summary>
        private readonly struct HashKey : IEquatable<HashKey>
        {
            /// <summary>Hash octets.</summary>
            private readonly byte[] _bytes;

            /// <summary>Creates a hash key.</summary>
            /// <param name="bytes">Hash octets. The array is retained, not copied.</param>
            internal HashKey(byte[] bytes) => _bytes = bytes;

            /// <inheritdoc />
            public bool Equals(HashKey other) => _bytes.AsSpan().SequenceEqual(other._bytes);

            /// <inheritdoc />
            public override bool Equals(object? obj) => obj is HashKey other && Equals(other);

            /// <inheritdoc />
            public override int GetHashCode()
            {
                var hash = new HashCode();
                hash.AddBytes(_bytes);
                return hash.ToHashCode();
            }
        }
    }
}
