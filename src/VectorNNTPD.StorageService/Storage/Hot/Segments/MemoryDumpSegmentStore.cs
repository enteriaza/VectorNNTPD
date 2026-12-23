using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Double-buffered in-memory segment store with asynchronous sequential disk dump.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Exactly two fixed-capacity buffers exist: one active for appends, one optional sealed buffer
    /// owned by the single dump worker. When the active segment cannot fit the next record it is
    /// sealed under the append gate (shared pending rotation). Dump-slot and reader waits happen
    /// outside the gate; any waiter may complete the swap and publish into the capacity-1 dump
    /// channel. Disk I/O runs on the dump worker. Concurrent publishers join one pending rotation
    /// rather than serialising behind the gate — never a third buffer.
    /// </para>
    /// <para>
    /// Articles are logically published when their complete record is in the active buffer and the
    /// index entry is installed. Record octets follow <see cref="SegmentRecordFormat"/>:
    /// <c>REC1</c> header + stuffed payload + IEEE CRC-32 of the stored payload + <c>END1</c> trailer.
    /// The active RAM segment is intentionally volatile across process death. Sealed segments become
    /// disk-backed only after sequential write of the sealed buffer + atomic <c>.hsg</c> rename, then
    /// SQLite commit of the published location (including <c>FileLengthBytes</c>).
    /// <see cref="MemoryDumpPersistenceMode"/> controls durability of the sealed segment file:
    /// <see cref="MemoryDumpPersistenceMode.FlushBeforePublish"/> force-flushes the temp file
    /// (<c>FlushAsync</c> then <c>Flush(true)</c>) before close/rename/SQLite;
    /// <see cref="MemoryDumpPersistenceMode.NoForcedFlush"/> relies on OS page cache until later
    /// writeback; <see cref="MemoryDumpPersistenceMode.DeferredFlush"/> may <c>Flush(true)</c>
    /// already-published paths in the background (does not hold a segment buffer or the dump slot).
    /// Forced flush requests durable writeback through the OS; it does not prove the storage device
    /// will survive power loss if the hardware incorrectly acknowledges the flush.
    /// </para>
    /// <para>
    /// Retention toward <see cref="MemoryDumpSegmentOptions.LogicalMaxBytes"/> runs oldest-first
    /// after successful publication. Accounted lengths are SQLite <c>FileLengthBytes</c> (or measured
    /// file length when the index is disabled) — not a sum of payload sizes. Temporary overage is
    /// allowed; dumps never fail for retention. Hot eviction tombstones via
    /// <see cref="DiskSegmentLeaseTracker"/> so open <c>ARTICLE</c> streams finish before delete.
    /// </para>
    /// <para>
    /// <see cref="OpenReadAsync"/> resolves RAM → cold → hot disk under a disk or memory reader lease.
    /// It does <strong>not</strong> call <c>StorageVolumeIoGate.TryAdmit</c>; availability is
    /// path-specific (lease + filesystem open). Migration destination fail-closed uses
    /// <c>IJbodMigrationDestinationHealth</c> on the migration writer (outside this type). Cold-tier
    /// file copy writes a same-directory <c>.hsg.mig.tmp</c> then renames; this store installs the
    /// published cold path and later deletes the hot source after leases drain.
    /// </para>
    /// </remarks>
    public sealed class MemoryDumpSegmentStore : IHotArticleStore, IAsyncDisposable
    {
        /// <summary>Validated construction options (root, capacity, persistence, attribution).</summary>
        private readonly MemoryDumpSegmentOptions _options;

        /// <summary>Structured logger for retention, inventory, and dump failure events.</summary>
        private readonly ILogger _logger;

        /// <summary>Durable published-index; may be a no-op <c>NullStorageSqliteIndex</c> in tests.</summary>
        private readonly IStorageSqliteIndex _sqlite;

        /// <summary>Configured cold JBOD destinations <c>(VolumeId, absolute path)</c> for location install.</summary>
        private readonly IReadOnlyList<(string VolumeId, string JbodPath)> _coldDestinations;

        /// <summary>In-memory published article locator table (RAM-only after readiness for ARTICLE).</summary>
        private readonly SegmentArticleIndex _index = new();

        /// <summary>Metrics from the most recent <see cref="OpenAsync"/>.</summary>
        private SegmentStoreStartupMetrics _startupMetrics;

        /// <summary>Segment id → absolute hot <c>.hsg</c> path for disk-backed hot segments.</summary>
        private readonly ConcurrentDictionary<uint, string> _diskPaths = new();

        /// <summary>Segment id → absolute cold <c>.hsg</c> path when cold is authoritative for readers.</summary>
        private readonly ConcurrentDictionary<uint, string> _coldPaths = new();

        /// <summary>Cold segment path/volume/length/pending-delete registry for capacity and eviction.</summary>
        private readonly ConcurrentDictionary<uint, ColdSegmentRegistration> _coldRegistry = new();

        /// <summary>Segment id → live memory buffer still serving readers (active or sealed pre-dump).</summary>
        private readonly ConcurrentDictionary<uint, MemorySegmentBuffer> _liveBuffers = new();

        /// <summary>Per-segment disk reader leases; tombstone gates eviction and migration source delete.</summary>
        private readonly DiskSegmentLeaseTracker _diskLeases = new();

        /// <summary>Oldest-first hot <c>.hsg</c> retention inventory toward <see cref="RetentionMaxBytes"/>.</summary>
        private readonly HotSegmentRetention _retention;

        /// <summary>Crash-oriented hot/cold migration location index under the hot root; null until open.</summary>
        private HotSegmentMigrationIndex? _migrationIndex;

        /// <summary>Process-lifetime count of successful cold-segment physical deletes.</summary>
        private long _coldEvictionCount;

        /// <summary>Operational dump/publish counters for benches and diagnostics.</summary>
        private readonly MemoryDumpMetrics _metrics = new();

        /// <summary>Optional append-gate phase attribution when enabled in options; otherwise null.</summary>
        private readonly MemoryDumpAppendGateAttribution? _gateAttribution;

        /// <summary>Serialises active-buffer mutation, seal, and rotation swap (publish critical section).</summary>
        private readonly SemaphoreSlim _appendGate = new(1, 1);

        /// <summary>Capacity-1 dump ownership: held from handoff until the dump worker finishes the slot.</summary>
        private readonly SemaphoreSlim _dumpSlot = new(1, 1);

        /// <summary>1 while a retention sweep task is running (single-flight).</summary>
        private int _retentionSweepRunning;

        /// <summary>1 when another sweep is requested while one is in flight.</summary>
        private int _retentionSweepNeeded;

        /// <summary>Test-only remaining injected retention delete failures.</summary>
        private int _testRetentionDeleteFailuresRemaining;

        /// <summary>Single-slot channel from rotation handoff to the dump worker.</summary>
        private readonly Channel<DumpJob> _dumpChannel = Channel.CreateBounded<DumpJob>(
            new BoundedChannelOptions(1)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = true,
                AllowSynchronousContinuations = false,
            });

        /// <summary>Background flush queue when <see cref="MemoryDumpPersistenceMode.DeferredFlush"/>; otherwise null.</summary>
        private readonly Channel<string>? _deferredFlushChannel;

        /// <summary>Cancels the deferred-flush loop on dispose; null when deferred flush is disabled.</summary>
        private readonly CancellationTokenSource? _deferredFlushCts;

        /// <summary>Deferred-flush worker task; null when deferred flush is disabled.</summary>
        private readonly Task? _deferredFlushTask;

        /// <summary>First of the two fixed-capacity segment buffers.</summary>
        private MemorySegmentBuffer? _bufferA;

        /// <summary>Second of the two fixed-capacity segment buffers.</summary>
        private MemorySegmentBuffer? _bufferB;

        /// <summary>Buffer currently accepting appends; null before open / after dispose.</summary>
        private MemorySegmentBuffer? _active;

        /// <summary>Sealed buffer owned by the dump path until readers drain and the buffer is released.</summary>
        private MemorySegmentBuffer? _dumping;

        /// <summary>Shared read <see cref="FileStream"/> cache for hot/cold ARTICLE opens; null until open.</summary>
        private SegmentReadHandleCache? _readHandles;

        /// <summary>Absolute hot root directory after <see cref="OpenAsync"/>.</summary>
        private string? _root;

        /// <summary>Monotonic segment id allocator source (last issued id).</summary>
        private long _nextSegmentId;

        /// <summary>1 when open and admitting publish/read; 0 when closed or disposed.</summary>
        private int _ready;

        /// <summary>Report from the most recent open (SQLite load or hot scan).</summary>
        private SegmentRecoveryReport? _recovery;

        /// <summary>Single dump-worker loop task started in <see cref="OpenAsync"/>.</summary>
        private Task? _dumpWorkerTask;

        /// <summary>Count of dump jobs enqueued and not yet fully bookkept complete.</summary>
        private int _outstandingDumps;

        /// <summary>Signalled when no dump work is outstanding (tests/benches wait on idle).</summary>
        private readonly ManualResetEventSlim _dumpIdle = new(initialState: true);

        /// <summary>Latched dump failure; non-null blocks further admits until process restart.</summary>
        private Exception? _dumpFault;

        /// <summary>UTC ticks when <see cref="_dumpFault"/> was latched; 0 when clear.</summary>
        private long _dumpFaultUtcTicks;

        /// <summary>Segment id of the dump that latched <see cref="_dumpFault"/>; 0 when clear.</summary>
        private uint _dumpFaultSegmentId;

        /// <summary>Exception type name for the latched dump fault; null when clear.</summary>
        private string? _dumpFaultErrorType;

        /// <summary>Sum of indexed stuffed payload lengths (excludes record overhead).</summary>
        private long _payloadBytes;

        /// <summary>Cached hot retained bytes mirror of <see cref="HotSegmentRetention.RetainedBytes"/>.</summary>
        private long _segmentBytesOnDisk;

        /// <summary>Shared in-flight rotation; concurrent publishers join rather than sealing independently.</summary>
        private PendingRotation? _pendingRotation;

        /// <summary>Monotonic generation assigned to each created <see cref="PendingRotation"/>.</summary>
        private long _rotationGeneration;

        /// <summary>1 after <see cref="DisposeAsync"/> has begun (idempotent dispose).</summary>
        private int _disposed;

        /// <summary>
        /// Test-only hook invoked on the dump worker thread before disk WriteAsync.
        /// Must remain null in production benches unless explicitly set by tests.
        /// </summary>
        internal Func<Task>? TestDumpBeforeWriteAsync { get; set; }

        /// <summary>
        /// Test-only hook after the final <c>.hsg</c> rename and in-memory path/retention updates,
        /// immediately before <see cref="CommitHotSegmentToSqlite"/>. Used to inject the
        /// rename-before-SQLite failure window without process timing.
        /// </summary>
        internal Func<Task>? TestAfterHotRenameBeforeSqliteAsync { get; set; }

        /// <summary>
        /// Test-only hook after a successful SQLite hot-segment commit and before dump bookkeeping
        /// (reader drain / live-buffer release). Used for the commit-success boundary.
        /// </summary>
        internal Func<Task>? TestAfterSqliteCommitAsync { get; set; }

        /// <summary>
        /// Test-only seam replacing <c>FileStream.Flush(flushToDisk: true)</c> when
        /// <see cref="MemoryDumpPersistenceMode.FlushBeforePublish"/> is active. Must remain null
        /// in production. Invoked after managed <c>FlushAsync</c> and before close / rename / SQLite.
        /// Throwing fails the dump closed (no rename, no SQLite commit).
        /// </summary>
        internal Action<FileStream>? TestForceFlushToDisk { get; set; }

        /// <summary>
        /// Test-only: next N retention physical deletes throw before <c>File.Delete</c>, then succeed.
        /// Zero in production. Used to prove delete-failure re-arms the single-flight sweep.
        /// </summary>
        internal int TestRetentionDeleteFailuresRemaining
        {
            get => Volatile.Read(ref _testRetentionDeleteFailuresRemaining);
            set => Volatile.Write(ref _testRetentionDeleteFailuresRemaining, value);
        }

        /// <summary>Gets whether a dump fault is latched (admits blocked until process restart).</summary>
        internal bool HasDumpFault => Volatile.Read(ref _dumpFault) is not null;

        /// <summary>Test observation: current dump-slot semaphore count (1 = free, 0 = held).</summary>
        internal int TestDumpSlotCurrentCount => _dumpSlot.CurrentCount;

        /// <summary>Test observation: append-gate semaphore count (1 = free, 0 = held).</summary>
        internal int TestAppendGateCurrentCount => _appendGate.CurrentCount;

        /// <summary>
        /// Point-in-time RAM-first durability exposure (sealed backlog, dump-in-progress, dump fault,
        /// opt-in OS force-flush completions). Does not claim hardware power-loss durability.
        /// </summary>
        public HotSegmentDurabilityExposure GetDurabilityExposure()
        {
            var fault = Volatile.Read(ref _dumpFault);
            DateTimeOffset? faultUtc = null;
            var faultTicks = Volatile.Read(ref _dumpFaultUtcTicks);
            if (fault is not null && faultTicks > 0)
            {
                faultUtc = new DateTimeOffset(faultTicks, TimeSpan.Zero);
            }

            uint? faultSegment = null;
            var faultSeg = Volatile.Read(ref _dumpFaultSegmentId);
            if (fault is not null && faultSeg != 0)
            {
                faultSegment = faultSeg;
            }

            var oldestTicks = _metrics.OldestSealedUndumpedUtcTicks;
            DateTimeOffset? oldestUtc = oldestTicks > 0
                ? new DateTimeOffset(oldestTicks, TimeSpan.Zero)
                : null;

            return new HotSegmentDurabilityExposure(
                PersistenceMode: _options.PersistenceMode,
                ForceFlushConfigured: _options.PersistenceMode == MemoryDumpPersistenceMode.FlushBeforePublish,
                DumpFaultActive: fault is not null,
                DumpFaultUtc: faultUtc,
                DumpFaultSegmentId: faultSegment,
                DumpFaultErrorType: Volatile.Read(ref _dumpFaultErrorType),
                SealedAwaitingDumpCount: _metrics.SealedAwaitingDumpCount,
                SealedAwaitingDumpBytes: _metrics.SealedAwaitingDumpBytes,
                DumpInProgressCount: _metrics.DumpInProgressCount,
                DumpInProgressBytes: _metrics.DumpInProgressBytes,
                SealedUndumpedCount: _metrics.SealedUndumpedCount,
                SealedUndumpedBytes: _metrics.SealedUndumpedBytes,
                OldestSealedUndumpedUtc: oldestUtc,
                OsForceFlushCompletions: _metrics.OsForceFlushCompletions,
                DumpFailures: _metrics.DumpFailures,
                SegmentsDumped: _metrics.SegmentsDumped);
        }

        /// <summary>UTC ticks when the current active segment was activated (fill sample).</summary>
        private long _activeActivatedUtcTicks;

        /// <summary>UTC ticks of the first committed record on the active segment; 0 until first record.</summary>
        private long _activeFirstRecordUtcTicks;

        /// <summary>UTC ticks of the most recent committed record on the active segment.</summary>
        private long _activeLastRecordUtcTicks;

        /// <summary>Cumulative stopwatch ticks spent holding the append gate for active-segment commits.</summary>
        private long _activeAppendWorkTicks;

        /// <summary>Cumulative stopwatch ticks spent waiting for the append gate during active fill.</summary>
        private long _activeGateWaitTicks;

        /// <summary>Creates a closed store; call <see cref="OpenAsync"/> before use.</summary>
        public MemoryDumpSegmentStore(
            MemoryDumpSegmentOptions options,
            ILogger? logger = null,
            IStorageSqliteIndex? sqliteIndex = null,
            IReadOnlyList<(string VolumeId, string JbodPath)>? coldDestinations = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(options.RootDirectory);
            ArgumentOutOfRangeException.ThrowIfLessThan(
                options.SegmentCapacityBytes,
                SegmentRecordFormat.SegmentHeaderSize + SegmentRecordFormat.RecordOverheadBytes + 1);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.LogicalMaxBytes, 0);

            _options = options;
            _logger = logger ?? NullLogger.Instance;
            _sqlite = sqliteIndex ?? new NullStorageSqliteIndex();
            _coldDestinations = coldDestinations ?? [];
            _retention = new HotSegmentRetention(options.LogicalMaxBytes);
            if (options.EnableAppendGateAttribution)
            {
                _gateAttribution = new MemoryDumpAppendGateAttribution();
            }

            if (options.PersistenceMode == MemoryDumpPersistenceMode.DeferredFlush)
            {
                _deferredFlushChannel = Channel.CreateBounded<string>(
                    new BoundedChannelOptions(2)
                    {
                        FullMode = BoundedChannelFullMode.DropWrite,
                        SingleReader = true,
                        SingleWriter = false,
                        AllowSynchronousContinuations = false,
                    });
                _deferredFlushCts = new CancellationTokenSource();
                _deferredFlushTask = Task.Run(() => DeferredFlushLoopAsync(_deferredFlushCts.Token));
            }
        }

        /// <inheritdoc />
        public bool IsReady => Volatile.Read(ref _ready) == 1;

        /// <inheritdoc />
        public bool ContainsPublished(HashedMessageId id) =>
            IsReady && _index.Contains(id);

        /// <inheritdoc />
        public SegmentRecoveryReport? LastRecoveryReport => _recovery;

        /// <summary>Operational metrics for benches and diagnostics.</summary>
        public MemoryDumpMetrics Metrics => _metrics;

        /// <summary>
        /// Diagnostic append-gate attribution when <see cref="MemoryDumpSegmentOptions.EnableAppendGateAttribution"/> is set; otherwise null.
        /// </summary>
        public MemoryDumpAppendGateAttribution? AppendGateAttribution => _gateAttribution;

        /// <summary>Configured store root (same as <see cref="MemoryDumpSegmentOptions.RootDirectory"/>).</summary>
        public string RetentionRootDirectory => _options.RootDirectory;

        /// <summary>Retention target (<c>StorageServer:StorageSpool:RWCache:MaxBytes</c> / <see cref="MemoryDumpSegmentOptions.LogicalMaxBytes"/>).</summary>
        public long RetentionMaxBytes => _retention.MaxBytes;

        /// <summary>Aggregate actual length of retained completed <c>.hsg</c> files (includes pending delete).</summary>
        public long RetainedBytes => _retention.RetainedBytes;

        /// <summary>Number of retained completed segment files.</summary>
        public int RetainedSegmentCount => _retention.RetainedSegmentCount;

        /// <summary>True when retained usage exceeds the configured target.</summary>
        public bool IsRetentionOverTarget => _retention.IsOverTarget;

        /// <summary>Retained segment ids in ascending (oldest-first) order.</summary>
        public uint[] GetRetainedSegmentIdsAscending() => _retention.GetRetainedSegmentIdsAscending();

        /// <summary>Formats the segment locator when <paramref name="id"/> is indexed.</summary>
        public bool TryGetLocator(HashedMessageId id, out string locator)
        {
            if (_index.TryGet(id, out var entry)
                || TryResolveArticleFromSqlite(id, out entry))
            {
                locator = SegmentPathLayout.FormatLocator(entry.SegmentId, entry.RecordOffset, entry.PayloadLength);
                return true;
            }

            locator = string.Empty;
            return false;
        }

        /// <summary>
        /// Metrics from the most recent <see cref="OpenAsync"/> (zeros until opened).
        /// </summary>
        public SegmentStoreStartupMetrics LastStartupMetrics => _startupMetrics;

        /// <summary>
        /// Opens the store: loads published state from SQLite when enabled (no <c>.hsg</c> content
        /// scan), otherwise falls back to a hot-directory scan for disabled-index tests.
        /// </summary>
        public async Task<SegmentRecoveryReport> OpenAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (IsReady)
            {
                return _recovery!;
            }

            var openSw = Stopwatch.StartNew();
            var root = Path.GetFullPath(_options.RootDirectory);
            _root = root;
            SegmentPathLayout.EnsureHotDirectory(root);

            // Incomplete dump temps only — not published .hsg content.
            DeleteOrphanTemporaryFiles(root);

            await _sqlite.OpenAsync(cancellationToken).ConfigureAwait(false);
            if (_sqlite.IsOpen)
            {
                var sqliteSw = Stopwatch.StartNew();
                var publishedSegments = _sqlite.ListPublishedSegments();
                InstallPublishedLocationsFromSqlite(root, publishedSegments);

                var articleCount = _sqlite.CountPublishedArticles();
                if (articleCount > int.MaxValue)
                {
                    throw new InvalidOperationException(
                        "Published article count exceeds in-memory index capacity ("
                        + int.MaxValue.ToString(System.Globalization.CultureInfo.InvariantCulture)
                        + ").");
                }

                // Build offline then publish atomically — readers never see a partial published index.
                var builder = new CompactArticleIndex(capacityHint: Math.Max(16, (int)articleCount));
                long loaded = 0;
                long duplicates = 0;
                long payloadSum = 0;
                builder.EnterWriteLock();
                try
                {
                    _sqlite.ForEachPublishedArticle(
                        (key, segmentId, recordOffset, payloadLength) =>
                        {
                            if (recordOffset < 0 || recordOffset > uint.MaxValue)
                            {
                                throw new InvalidOperationException(
                                    "Article record_offset exceeds compact index uint range for segment "
                                    + segmentId.ToString(System.Globalization.CultureInfo.InvariantCulture)
                                    + ".");
                            }

                            if (!_diskPaths.ContainsKey(segmentId)
                                && !_coldPaths.ContainsKey(segmentId)
                                && !_coldRegistry.ContainsKey(segmentId))
                            {
                                throw new InvalidOperationException(
                                    "Published article references segment "
                                    + segmentId.ToString(System.Globalization.CultureInfo.InvariantCulture)
                                    + " with no resolved storage location.");
                            }

                            if (builder.BulkTryAddUnlocked(
                                    key,
                                    segmentId,
                                    (uint)recordOffset,
                                    payloadLength) == 0)
                            {
                                duplicates++;
                            }
                            else
                            {
                                loaded++;
                                payloadSum += payloadLength;
                            }
                        });
                }
                finally
                {
                    builder.ExitWriteLock();
                }

                _index.Clear();
                _index.PublishFrom(builder);
                _payloadBytes = payloadSum;

                var maxId = _sqlite.GetMaxSegmentId();
                _nextSegmentId = maxId;
                _recovery = new SegmentRecoveryReport(
                    SegmentFilesScanned: 0,
                    RecordsAccepted: loaded,
                    DuplicateRecordsSkipped: duplicates,
                    IncompleteTrailingBytes: 0,
                    CorruptSegments: [],
                    HighestSegmentId: maxId,
                    Elapsed: sqliteSw.Elapsed,
                    Notes:
                    [
                        "Loaded complete published index from SQLite into compact in-memory table; no .hsg content scan.",
                    ]);
                sqliteSw.Stop();
                _startupMetrics = new SegmentStoreStartupMetrics(
                    LoadedFromSqlite: true,
                    SqliteLoadDuration: sqliteSw.Elapsed,
                    PublishedSegmentRowsLoaded: publishedSegments.Count,
                    ArticleRowsLoaded: (int)Math.Min(int.MaxValue, loaded),
                    HsgFilesOpened: 0,
                    SegmentBytesRead: 0,
                    HotDirectoryEnumerationsForArticleIndex: 0,
                    ColdDirectoryEnumerationsForArticleIndex: 0,
                    OpenDuration: default);
            }
            else
            {
                // Index disabled (NullStorageSqliteIndex): scan hot .hsg for unit tests only.
                _recovery = SegmentRecovery.Recover(root, _index);
                _nextSegmentId = _recovery.HighestSegmentId;
                RefreshDiskPaths(root);
                RebuildRetentionInventory(root);
                _startupMetrics = new SegmentStoreStartupMetrics(
                    LoadedFromSqlite: false,
                    SqliteLoadDuration: TimeSpan.Zero,
                    PublishedSegmentRowsLoaded: 0,
                    ArticleRowsLoaded: (int)Math.Min(int.MaxValue, _recovery.RecordsAccepted),
                    HsgFilesOpened: _recovery.SegmentFilesScanned,
                    SegmentBytesRead: 0,
                    HotDirectoryEnumerationsForArticleIndex: 1,
                    ColdDirectoryEnumerationsForArticleIndex: 0,
                    OpenDuration: default);
            }

            if (!_sqlite.IsOpen)
            {
                _payloadBytes = 0;
                foreach (var pair in _index.Enumerate())
                {
                    _payloadBytes += pair.Value.PayloadLength;
                }
            }

            _migrationIndex = new HotSegmentMigrationIndex(root);
            _migrationIndex.Load();
            Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);

            MemoryDumpRetentionLogMessages.RetentionReady(
                _logger,
                _retention.MaxBytes,
                _retention.RetainedBytes,
                _retention.RetainedSegmentCount,
                Math.Max(0L, _retention.MaxBytes - _retention.RetainedBytes));

            _bufferA = new MemorySegmentBuffer(_options.SegmentCapacityBytes);
            _bufferB = new MemorySegmentBuffer(_options.SegmentCapacityBytes);
            ActivateNewSegment(_bufferA);
            _active = _bufferA;
            _bufferB.MarkIdle();

            _readHandles = new SegmentReadHandleCache(256);
            _dumpIdle.Set();
            _dumpWorkerTask = Task.Run(DumpWorkerLoopAsync);
            Volatile.Write(ref _ready, 1);

            // Non-blocking: allow dumps while startup eviction catches up.
            RequestRetentionSweep("startup");
            openSw.Stop();
            _startupMetrics = _startupMetrics with { OpenDuration = openSw.Elapsed };
            return _recovery!;
        }

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(content);

            // Prefer a single buffered read when the caller already knows the stuffed length.
            if (knownLength is >= 0 and <= int.MaxValue and var kl)
            {
                return PublishKnownLengthStreamAsync(id, content, (int)kl, cancellationToken);
            }

            return PublishAccumulatedAsync(
                id,
                async (output, ct) =>
                {
                    var buffer = ArrayPool<byte>.Shared.Rent(1024 * 1024);
                    try
                    {
                        while (true)
                        {
                            ct.ThrowIfCancellationRequested();
                            var read = await content.ReadAsync(buffer.AsMemory(0, buffer.Length), ct)
                                .ConfigureAwait(false);
                            if (read == 0)
                            {
                                break;
                            }

                            output.Write(buffer.AsSpan(0, read));
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(buffer);
                    }
                },
                cancellationToken);
        }

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(writeContent);
            return PublishAccumulatedAsync(id, writeContent, cancellationToken);
        }

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken) =>
            PublishFramedPayloadAsync(id, stuffedPayload, cancellationToken);

        /// <summary>
        /// Opens a read stream for a published article (NNTP <c>ARTICLE</c> / cache lookup path).
        /// </summary>
        /// <param name="id">BLAKE3-256 article key.</param>
        /// <param name="cancellationToken">Observes cancellation before index lookup; not held across stream lifetime.</param>
        /// <returns>
        /// Found with a bounded payload stream; NotFound when absent from the RAM index; Unavailable when
        /// not ready or a cold path I/O fault; StorageError when a hot path I/O fault occurs for an indexed article.
        /// </returns>
        /// <remarks>
        /// <para>
        /// Presence is RAM-only after readiness — this method does not miss-fill from SQLite.
        /// Resolution order: authoritative cold path, hot disk path, live memory buffer, then a
        /// re-check of cold/hot for the dump race.
        /// </para>
        /// <para>
        /// Disk opens acquire a <see cref="DiskSegmentLeaseTracker"/> lease and wrap the stream in
        /// <see cref="LeaseReleasingStream"/>. Memory opens take a buffer reader ref released by
        /// <see cref="MemoryBoundedReadStream"/>. This path never calls volume IoGate admission.
        /// </para>
        /// </remarks>
        public ValueTask<HotArticleOpenResult> OpenReadAsync(HashedMessageId id, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsReady)
            {
                return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.Unavailable, null, null));
            }

            // Published presence is RAM-only after readiness. Do not miss-fill from SQLite on the
            // NNTP ARTICLE / availability path (durable index is for startup recovery and dump commit).
            if (!_index.TryGet(id, out var entry))
            {
                return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, null));
            }

            var locator = SegmentPathLayout.FormatLocator(entry.SegmentId, entry.RecordOffset, entry.PayloadLength);

            // Prefer authoritative cold, then hot disk, then live memory.
            if (_coldPaths.TryGetValue(entry.SegmentId, out var coldPath))
            {
                return OpenDiskRead(entry, coldPath, locator, coldTier: true);
            }

            if (_diskPaths.TryGetValue(entry.SegmentId, out var path))
            {
                return OpenDiskRead(entry, path, locator, coldTier: false);
            }

            if (_liveBuffers.TryGetValue(entry.SegmentId, out var mem) && mem.TryAddReaderRef())
            {
                try
                {
                    if (entry.PayloadOffset + entry.PayloadLength > mem.Used)
                    {
                        mem.ReleaseReaderRef();
                        return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, locator));
                    }

                    Stream stream = new MemoryBoundedReadStream(mem, (int)entry.PayloadOffset, entry.PayloadLength);
                    return ValueTask.FromResult(new HotArticleOpenResult(
                        HotArticleOpenStatus.Found,
                        stream,
                        locator,
                        StoragePrometheusTiers.Ram));
                }
                catch
                {
                    mem.ReleaseReaderRef();
                    throw;
                }
            }

            // Race: became disk-backed while resolving.
            if (_coldPaths.TryGetValue(entry.SegmentId, out coldPath))
            {
                return OpenDiskRead(entry, coldPath, locator, coldTier: true);
            }

            if (_diskPaths.TryGetValue(entry.SegmentId, out path))
            {
                return OpenDiskRead(entry, path, locator, coldTier: false);
            }

            return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, locator));
        }

        /// <summary>
        /// Cheap snapshot of the active writable RAM buffer for Prometheus sampling (approximate under append races).
        /// </summary>
        internal (long Bytes, long CapacityBytes, long Articles, int ActiveSegments) GetActiveBufferSnapshot()
        {
            var active = _active;
            if (active is null)
            {
                return (0, _options.SegmentCapacityBytes, 0, 0);
            }

            return (active.Used, active.Capacity, active.RecordCount, 1);
        }

        /// <inheritdoc />
        public SegmentCapacitySnapshot GetCapacitySnapshot()
        {
            long activeUnused = 0;
            if (_active is { } a)
            {
                activeUnused = a.Remaining;
            }

            var allocated = _retention.RetainedBytes
                + (_active?.Used ?? 0)
                + (_dumping?.Used ?? 0);
            var payload = Interlocked.Read(ref _payloadBytes);
            var count = _index.Count;
            return new SegmentCapacitySnapshot(
                SegmentBytesAllocated: allocated,
                PayloadBytes: payload,
                RecordOverheadBytes: count * (long)SegmentRecordFormat.RecordOverheadBytes,
                IndexedArticleCount: count,
                ActiveSegmentUnusedBytes: activeUnused,
                LogicalMaxBytes: _options.LogicalMaxBytes,
                RemainingLogicalBytes: Math.Max(0, _options.LogicalMaxBytes - allocated));
        }

        /// <summary>Flushes the active segment to the dump pipeline (for tests/shutdown).</summary>
        public async Task SealActiveAsync(CancellationToken cancellationToken = default)
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                PendingRotation? pending = null;
                var gateWaitStart = Stopwatch.GetTimestamp();
                await _appendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                var gateWaitTicks = Stopwatch.GetTimestamp() - gateWaitStart;
                try
                {
                    _metrics.AddAppendGate(gateWaitTicks, holdTicks: 0);
                    if (_active is null || (_active.RecordCount == 0 && !_active.IsSealed))
                    {
                        return;
                    }

                    pending = BeginOrJoinRotation_NoWait(_active);
                }
                finally
                {
                    _appendGate.Release();
                }

                if (pending is null)
                {
                    return;
                }

                await ParticipateInRotationAsync(pending, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Awaits drained dump handoff and the single dump worker (tests and benches).</summary>
        public Task WaitForIdleDumpAsync(CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref _outstandingDumps) == 0 && _dumpIdle.IsSet)
            {
                return Task.CompletedTask;
            }

            return WaitForIdleDumpCoreAsync(cancellationToken);
        }

        /// <summary>Polls until outstanding dumps reach zero and <see cref="_dumpIdle"/> is set.</summary>
        /// <param name="cancellationToken">Cancels the wait loop.</param>
        private async Task WaitForIdleDumpCoreAsync(CancellationToken cancellationToken)
        {
            while (Volatile.Read(ref _outstandingDumps) > 0 || !_dumpIdle.IsSet)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await Task.Delay(1, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            Volatile.Write(ref _ready, 0);
            await FailPendingRotationForDisposeAsync().ConfigureAwait(false);
            try
            {
                await SealActiveAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }

            // Graceful drain: complete the single-slot channel and await the dump worker.
            _dumpChannel.Writer.TryComplete();
            var worker = _dumpWorkerTask;
            if (worker is not null)
            {
                try
                {
                    await worker.ConfigureAwait(false);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            await StopDeferredFlushAsync().ConfigureAwait(false);

            _readHandles?.Dispose();
            _readHandles = null;
            _appendGate.Dispose();
            _dumpSlot.Dispose();
            _dumpIdle.Dispose();
            await _sqlite.DisposeAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// Reads exactly <paramref name="knownLength"/> octets from <paramref name="content"/> into a
        /// rented buffer, then frames via <see cref="PublishFramedPayloadAsync"/>.
        /// </summary>
        /// <param name="id">Article key.</param>
        /// <param name="content">Source stream of stuffed payload octets.</param>
        /// <param name="knownLength">Exact expected payload length; mismatch fails the publish.</param>
        /// <param name="cancellationToken">Cancels the read loop.</param>
        /// <returns>Publish result from the framed path, or Failed on short read.</returns>
        private async ValueTask<HotArticlePublishResult> PublishKnownLengthStreamAsync(
            HashedMessageId id,
            Stream content,
            int knownLength,
            CancellationToken cancellationToken)
        {
            if (knownLength == 0)
            {
                return await PublishFramedPayloadAsync(id, ReadOnlyMemory<byte>.Empty, cancellationToken)
                    .ConfigureAwait(false);
            }

            // Read into a rented buffer once, then take the framed fast path (single CRC + memcpy).
            var rented = ArrayPool<byte>.Shared.Rent(knownLength);
            try
            {
                var offset = 0;
                while (offset < knownLength)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var read = await content.ReadAsync(rented.AsMemory(offset, knownLength - offset), cancellationToken)
                        .ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    offset += read;
                }

                if (offset != knownLength)
                {
                    return new HotArticlePublishResult(
                        HotArticlePublishStatus.Failed,
                        null,
                        offset,
                        "Payload length mismatch versus knownLength.");
                }

                return await PublishFramedPayloadAsync(id, rented.AsMemory(0, knownLength), cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        /// <summary>
        /// Accumulates an unknown-length opaque payload outside the append gate, then publishes
        /// with exact length-driven record layout (no article-size policy reservation).
        /// </summary>
        private async ValueTask<HotArticlePublishResult> PublishAccumulatedAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken)
        {
            if (!IsReady)
            {
                return new HotArticlePublishResult(
                    HotArticlePublishStatus.Unavailable,
                    null,
                    0,
                    "Memory dump store not ready.");
            }

            using var accumulator = new PooledGrowingWriteStream();
            try
            {
                await writeContent(accumulator, cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException ex) when (
                ex.Message.Contains("maximum allocatable array length", StringComparison.Ordinal))
            {
                return new HotArticlePublishResult(
                    HotArticlePublishStatus.Failed,
                    null,
                    accumulator.Length,
                    ex.Message);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return new HotArticlePublishResult(HotArticlePublishStatus.Cancelled, null, 0, "Cancelled.");
            }

            return await PublishFramedPayloadAsync(id, accumulator.WrittenMemory, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>
        /// Publishes a complete stuffed payload under the append gate: allocates
        /// <c>REC1</c>+payload+CRC+<c>END1</c> space, commits the record, installs the RAM index entry.
        /// Seals and rotates when the active buffer cannot fit the next record.
        /// </summary>
        /// <param name="id">Article key (BLAKE3 digest stored in the record header).</param>
        /// <param name="stuffedPayload">NNTP wire-stuffed octets; CRC is over these stored bytes.</param>
        /// <param name="cancellationToken">Cancels gate waits and rotation participation.</param>
        /// <returns>Published, AlreadyExists, Failed, Cancelled, or Unavailable.</returns>
        private async ValueTask<HotArticlePublishResult> PublishFramedPayloadAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken)
        {
            if (!IsReady || _active is null || _root is null)
            {
                return new HotArticlePublishResult(HotArticlePublishStatus.Unavailable, null, 0, "Memory dump store not ready.");
            }

            ThrowIfDumpFaulted();
            var payloadLength = stuffedPayload.Length;
            if (!TryGetRecordByteCount(payloadLength, out var spaceNeeded))
            {
                return new HotArticlePublishResult(
                    HotArticlePublishStatus.Failed,
                    null,
                    payloadLength,
                    "Record length exceeds allocatable integer capacity.");
            }

            if (_index.TryGet(id, out var existing))
            {
                return AlreadyExists(existing);
            }

            var reusableUsable = _options.SegmentCapacityBytes - SegmentRecordFormat.SegmentHeaderSize;
            if (spaceNeeded > reusableUsable)
            {
                // Record does not fit an empty reusable buffer — temporary solo segment (not a third permanent buffer).
                return await PublishOversizedSoloSegmentAsync(id, stuffedPayload, cancellationToken)
                    .ConfigureAwait(false);
            }

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!IsReady)
                {
                    return new HotArticlePublishResult(
                        HotArticlePublishStatus.Unavailable,
                        null,
                        0,
                        "Memory dump store not ready.");
                }

                PendingRotation? pending = null;
                var gateWaitStart = Stopwatch.GetTimestamp();
                await _appendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                var gateWaitTicks = Stopwatch.GetTimestamp() - gateWaitStart;
                _gateAttribution?.AddGateWait(gateWaitTicks);
                var holdStart = Stopwatch.GetTimestamp();
                long recheckTicks = 0;
                long allocAtHoldEnter = 0;
                var attrib = _gateAttribution is not null;
                try
                {
                    if (attrib)
                    {
                        allocAtHoldEnter = GC.GetAllocatedBytesForCurrentThread();
                    }

                    _activeGateWaitTicks += gateWaitTicks;
                    ThrowIfDumpFaulted();
                    if (!IsReady)
                    {
                        return new HotArticlePublishResult(
                            HotArticlePublishStatus.Unavailable,
                            null,
                            0,
                            "Memory dump store not ready.");
                    }

                    if (attrib)
                    {
                        var recheckStart = Stopwatch.GetTimestamp();
                        if (_index.TryGet(id, out existing))
                        {
                            return AlreadyExists(existing);
                        }

                        recheckTicks = Stopwatch.GetTimestamp() - recheckStart;
                    }
                    else if (_index.TryGet(id, out existing))
                    {
                        return AlreadyExists(existing);
                    }

                    var active = _active ?? throw new InvalidOperationException("No active segment.");
                    if (!active.IsSealed && active.Remaining >= spaceNeeded)
                    {
                        return CommitFramedRecord(
                            id,
                            active,
                            stuffedPayload.Span,
                            recheckTicks,
                            capacityTicks: 0,
                            holdStart,
                            allocAtHoldEnter);
                    }

                    if (!active.IsSealed
                        && active.RecordCount == 0
                        && active.Used <= SegmentRecordFormat.SegmentHeaderSize)
                    {
                        // Empty reusable buffer must fit when spaceNeeded ≤ reusableUsable (solo path otherwise).
                        return new HotArticlePublishResult(
                            HotArticlePublishStatus.Failed,
                            null,
                            payloadLength,
                            "Empty segment remaining capacity inconsistent with record size.");
                    }

                    pending = BeginOrJoinRotation_NoWait(active);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return new HotArticlePublishResult(HotArticlePublishStatus.Cancelled, null, 0, "Cancelled.");
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    return new HotArticlePublishResult(
                        HotArticlePublishStatus.Failed,
                        null,
                        0,
                        ex.GetType().Name + ": " + ex.Message);
                }
                finally
                {
                    FinishAppendGateHold(gateWaitTicks, holdStart);
                    _appendGate.Release();
                }

                if (pending is null)
                {
                    continue;
                }

                try
                {
                    await ParticipateInRotationAsync(pending, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return new HotArticlePublishResult(HotArticlePublishStatus.Cancelled, null, 0, "Cancelled.");
                }
            }
        }

        /// <summary>
        /// Publishes one record into a temporary segment buffer sized to the record, then dumps it
        /// through the existing single dump worker. Does not add a permanent third buffer.
        /// </summary>
        private async ValueTask<HotArticlePublishResult> PublishOversizedSoloSegmentAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken)
        {
            if (!TryGetSegmentByteCount(stuffedPayload.Length, out var segmentBytes))
            {
                return new HotArticlePublishResult(
                    HotArticlePublishStatus.Failed,
                    null,
                    stuffedPayload.Length,
                    "Solo segment length exceeds allocatable integer capacity.");
            }

            ThrowIfDumpFaulted();
            if (_index.TryGet(id, out var existing))
            {
                return AlreadyExists(existing);
            }

            var solo = new MemorySegmentBuffer(segmentBytes);
            HotArticlePublishResult result;
            await _appendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                ThrowIfDumpFaulted();
                if (!IsReady)
                {
                    return new HotArticlePublishResult(
                        HotArticlePublishStatus.Unavailable,
                        null,
                        0,
                        "Memory dump store not ready.");
                }

                if (_index.TryGet(id, out existing))
                {
                    return AlreadyExists(existing);
                }

                ActivateNewSegment(solo);
                result = CommitFramedRecord(id, solo, stuffedPayload.Span);
                if (result.Status != HotArticlePublishStatus.Published)
                {
                    _liveBuffers.TryRemove(solo.SegmentId, out _);
                    return result;
                }

                solo.Seal();
                // Solo dump does not swap the reusable A/B active buffer.
            }
            finally
            {
                _appendGate.Release();
            }

            if (result.Status != HotArticlePublishStatus.Published)
            {
                return result;
            }

            try
            {
                await _dumpSlot.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return new HotArticlePublishResult(HotArticlePublishStatus.Cancelled, null, 0, "Cancelled.");
            }

            try
            {
                ThrowIfDumpFaulted();
                _dumping = solo;
                var handoffUtc = DateTime.UtcNow.Ticks;
                var handoffSw = Stopwatch.GetTimestamp();
                var job = new DumpJob(
                    solo,
                    new FillSnapshot(
                        solo.SegmentId,
                        solo.Used,
                        solo.RecordCount,
                        0,
                        0,
                        0,
                        handoffUtc,
                        0,
                        0,
                        0),
                    handoffUtc,
                    handoffSw,
                    SealStopwatchTicks: 0,
                    SwapStopwatchTicks: 0,
                    HandoffPublishStopwatchTicks: 0);
                _metrics.NoteSealedAwaitingDump(solo.SegmentId, solo.Used, handoffUtc, solo.RecordCount);
                NoteDumpEnqueued();
                if (!_dumpChannel.Writer.TryWrite(job))
                {
                    NoteDumpCompleted();
                    _metrics.NoteDumpPublished(solo.SegmentId);
                    _dumping = null;
                    _dumpSlot.Release();
                    return new HotArticlePublishResult(
                        HotArticlePublishStatus.Failed,
                        null,
                        stuffedPayload.Length,
                        "Dump handoff rejected for solo segment.");
                }
            }
            catch
            {
                _dumpSlot.Release();
                throw;
            }

            return result;
        }

        /// <summary>Overflow-safe record byte count (header + payload + trailer).</summary>
        private static bool TryGetRecordByteCount(int payloadLength, out int recordBytes)
        {
            recordBytes = 0;
            if (payloadLength < 0)
            {
                return false;
            }

            var total = SegmentRecordFormat.RecordSize(payloadLength);
            if (total > int.MaxValue || total > Array.MaxLength)
            {
                return false;
            }

            recordBytes = (int)total;
            return true;
        }

        /// <summary>Overflow-safe solo segment size (segment header + one record).</summary>
        private static bool TryGetSegmentByteCount(int payloadLength, out int segmentBytes)
        {
            segmentBytes = 0;
            if (!TryGetRecordByteCount(payloadLength, out var recordBytes))
            {
                return false;
            }

            var total = (long)SegmentRecordFormat.SegmentHeaderSize + recordBytes;
            if (total > int.MaxValue || total > Array.MaxLength)
            {
                return false;
            }

            // MemorySegmentBuffer requires capacity >= header + record overhead.
            segmentBytes = (int)total;
            return segmentBytes >= SegmentRecordFormat.SegmentHeaderSize + SegmentRecordFormat.RecordOverheadBytes;
        }

        /// <summary>
        /// Records append-gate wait/hold metrics for the active fill and global <see cref="_metrics"/>.
        /// </summary>
        /// <param name="gateWaitTicks">Stopwatch ticks spent waiting for the gate.</param>
        /// <param name="holdStartTimestamp">Stopwatch timestamp when the hold began.</param>
        private void FinishAppendGateHold(long gateWaitTicks, long holdStartTimestamp)
        {
            var holdTicks = Stopwatch.GetTimestamp() - holdStartTimestamp;
            _activeAppendWorkTicks += holdTicks;
            _metrics.AddAppendGate(gateWaitTicks, holdTicks);
        }

        /// <summary>
        /// Under the append gate: copies payload, computes IEEE CRC of stored bytes, writes
        /// <c>REC1</c> header + <c>END1</c> trailer, commits buffer space, and installs the index entry.
        /// When gate attribution is enabled, times each phase; otherwise delegates to
        /// <see cref="CommitFramedRecordCore"/>.
        /// </summary>
        /// <param name="id">Article key.</param>
        /// <param name="active">Active segment buffer with reserved space for this record.</param>
        /// <param name="stuffedPayload">Payload octets to store (CRC covers the copy in the buffer).</param>
        /// <param name="recheckTicks">Optional attribution: index recheck duration.</param>
        /// <param name="capacityTicks">Optional attribution: capacity/rotation decision duration.</param>
        /// <param name="holdStartTimestamp">Optional attribution: gate-hold start timestamp.</param>
        /// <param name="allocAtHoldEnter">Optional attribution: allocated bytes at hold enter.</param>
        /// <returns>Published or AlreadyExists.</returns>
        private HotArticlePublishResult CommitFramedRecord(
            HashedMessageId id,
            MemorySegmentBuffer active,
            ReadOnlySpan<byte> stuffedPayload,
            long recheckTicks = 0,
            long capacityTicks = 0,
            long holdStartTimestamp = 0,
            long allocAtHoldEnter = 0)
        {
            if (_gateAttribution is null)
            {
                return CommitFramedRecordCore(id, active, stuffedPayload);
            }

            var payloadLength = stuffedPayload.Length;
            var recordOffset = active.Used;
            var headerPos = recordOffset;
            var payloadPos = headerPos + SegmentRecordFormat.RecordHeaderSize;

            var t0 = Stopwatch.GetTimestamp();
            Span<byte> digest = stackalloc byte[HashedMessageId.Length];
            id.CopyTo(digest);
            var digestTicks = Stopwatch.GetTimestamp() - t0;

            t0 = Stopwatch.GetTimestamp();
            var dest = active.Data.AsSpan(payloadPos, payloadLength);
            // Copy then CRC over stored bytes (IEEE via System.IO.Hashing PCLMUL path when available).
            // Hash-then-copy and chunked fuse were measured; neither beat this on 750 KiB.
            // PayloadCopier: Span.CopyTo; MemoryCopy/Unsafe were equivalent at production offsets.
            PayloadCopier.Copy(stuffedPayload, dest);
            var payloadCopyTicks = Stopwatch.GetTimestamp() - t0;

            t0 = Stopwatch.GetTimestamp();
            var crc = IeeeCrc32.HashToUInt32(dest);
            var crcTicks = Stopwatch.GetTimestamp() - t0;

            t0 = Stopwatch.GetTimestamp();
            SegmentRecordFormat.WriteRecordHeader(
                active.Data.AsSpan(headerPos, SegmentRecordFormat.RecordHeaderSize),
                digest,
                payloadLength,
                crc);
            SegmentRecordFormat.WriteTrailer(
                active.Data.AsSpan(payloadPos + payloadLength, SegmentRecordFormat.RecordTrailerSize));
            var headerTicks = Stopwatch.GetTimestamp() - t0;

            t0 = Stopwatch.GetTimestamp();
            var recordSize = (int)SegmentRecordFormat.RecordSize(payloadLength);
            active.CommitBytes(recordSize, isNewRecord: true);
            NoteRecordCommitted();
            var metadataTicks = Stopwatch.GetTimestamp() - t0;

            t0 = Stopwatch.GetTimestamp();
            var entry = new SegmentIndexEntry(active.SegmentId, recordOffset, payloadLength);
            if (!_index.TryAdd(id, entry))
            {
                _index.TryGet(id, out var existing);
                return AlreadyExists(existing);
            }

            var indexTicks = Stopwatch.GetTimestamp() - t0;

            t0 = Stopwatch.GetTimestamp();
            _liveBuffers[active.SegmentId] = active;
            Interlocked.Add(ref _payloadBytes, payloadLength);
            _metrics.AddPublished();
            var result = new HotArticlePublishResult(
                HotArticlePublishStatus.Published,
                SegmentPathLayout.FormatLocator(entry.SegmentId, entry.RecordOffset, entry.PayloadLength),
                payloadLength,
                null);
            var bookkeepingTicks = Stopwatch.GetTimestamp() - t0;

            var holdTicks = Stopwatch.GetTimestamp() - holdStartTimestamp;
            var allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocAtHoldEnter;
            if (allocDelta < 0)
            {
                allocDelta = 0;
            }

            _gateAttribution.RecordFramedCommit(
                holdTicks,
                recheckTicks,
                capacityTicks,
                digestTicks,
                payloadCopyTicks,
                crcTicks,
                headerTicks,
                metadataTicks,
                indexTicks,
                bookkeepingTicks,
                allocDelta);

            return result;
        }

        /// <summary>
        /// Fast-path framed commit without per-phase attribution samples.
        /// Layout: header at <c>Used</c>, payload, CRC of stored payload, trailer; then index install.
        /// </summary>
        /// <param name="id">Article key.</param>
        /// <param name="active">Active buffer with contiguous free space for the full record.</param>
        /// <param name="stuffedPayload">Payload octets copied into the buffer before CRC.</param>
        /// <returns>Published or AlreadyExists.</returns>
        private HotArticlePublishResult CommitFramedRecordCore(
            HashedMessageId id,
            MemorySegmentBuffer active,
            ReadOnlySpan<byte> stuffedPayload)
        {
            var payloadLength = stuffedPayload.Length;
            var recordOffset = active.Used;
            var headerPos = recordOffset;
            var payloadPos = headerPos + SegmentRecordFormat.RecordHeaderSize;

            Span<byte> digest = stackalloc byte[HashedMessageId.Length];
            id.CopyTo(digest);

            var dest = active.Data.AsSpan(payloadPos, payloadLength);
            PayloadCopier.Copy(stuffedPayload, dest);
            var crc = IeeeCrc32.HashToUInt32(dest);

            SegmentRecordFormat.WriteRecordHeader(
                active.Data.AsSpan(headerPos, SegmentRecordFormat.RecordHeaderSize),
                digest,
                payloadLength,
                crc);
            SegmentRecordFormat.WriteTrailer(
                active.Data.AsSpan(payloadPos + payloadLength, SegmentRecordFormat.RecordTrailerSize));

            var recordSize = (int)SegmentRecordFormat.RecordSize(payloadLength);
            active.CommitBytes(recordSize, isNewRecord: true);
            NoteRecordCommitted();

            var entry = new SegmentIndexEntry(active.SegmentId, recordOffset, payloadLength);
            if (!_index.TryAdd(id, entry))
            {
                _index.TryGet(id, out var existing);
                return AlreadyExists(existing);
            }

            _liveBuffers[active.SegmentId] = active;
            Interlocked.Add(ref _payloadBytes, payloadLength);
            _metrics.AddPublished();
            return new HotArticlePublishResult(
                HotArticlePublishStatus.Published,
                SegmentPathLayout.FormatLocator(entry.SegmentId, entry.RecordOffset, entry.PayloadLength),
                payloadLength,
                null);
        }

        /// <summary>
        /// Completes a partially written record header (payload length + CRC already staged),
        /// writes the trailer, commits bytes, and installs the index entry.
        /// </summary>
        /// <param name="id">Article key.</param>
        /// <param name="active">Active buffer.</param>
        /// <param name="recordOffset">Absolute offset of the record within the segment.</param>
        /// <param name="headerPos">Offset of the <c>REC1</c> header.</param>
        /// <param name="payloadPos">Offset of the payload start.</param>
        /// <param name="payloadLength">Stuffed payload length.</param>
        /// <param name="crc">IEEE CRC-32 of the stored payload octets.</param>
        /// <returns>Published or AlreadyExists.</returns>
        private HotArticlePublishResult FinishRecord(
            HashedMessageId id,
            MemorySegmentBuffer active,
            int recordOffset,
            int headerPos,
            int payloadPos,
            int payloadLength,
            uint crc)
        {
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(
                active.Data.AsSpan(headerPos + 40, 4),
                (uint)payloadLength);
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(
                active.Data.AsSpan(headerPos + 44, 4),
                crc);
            SegmentRecordFormat.WriteTrailer(
                active.Data.AsSpan(payloadPos + payloadLength, SegmentRecordFormat.RecordTrailerSize));

            var recordSize = (int)SegmentRecordFormat.RecordSize(payloadLength);
            active.CommitBytes(recordSize, isNewRecord: true);
            NoteRecordCommitted();

            var entry = new SegmentIndexEntry(active.SegmentId, recordOffset, payloadLength);
            if (!_index.TryAdd(id, entry))
            {
                _index.TryGet(id, out var existing);
                return AlreadyExists(existing);
            }

            _liveBuffers[active.SegmentId] = active;
            Interlocked.Add(ref _payloadBytes, payloadLength);
            _metrics.AddPublished();
            return new HotArticlePublishResult(
                HotArticlePublishStatus.Published,
                SegmentPathLayout.FormatLocator(entry.SegmentId, entry.RecordOffset, entry.PayloadLength),
                payloadLength,
                null);
        }

        /// <summary>Updates first/last record UTC ticks on the active fill sample after a commit.</summary>
        private void NoteRecordCommitted()
        {
            var now = DateTime.UtcNow.Ticks;
            if (_activeFirstRecordUtcTicks == 0)
            {
                _activeFirstRecordUtcTicks = now;
            }

            _activeLastRecordUtcTicks = now;
        }

        /// <summary>
        /// Under the append gate: seal the active buffer if needed and create or join the single pending rotation.
        /// Does not wait for the dump slot or readers.
        /// </summary>
        private PendingRotation? BeginOrJoinRotation_NoWait(MemorySegmentBuffer active)
        {
            if (_pendingRotation is { } existing)
            {
                if (existing.Completion.Task.IsCompleted)
                {
                    _pendingRotation = null;
                }
                else
                {
                    _metrics.AddRotationJoin();
                    return existing;
                }
            }

            if (active.IsSealed)
            {
                // Sealed without a live pending rotation — recreate coordination for this sealed buffer.
                var sealedUtcTicks = DateTime.UtcNow.Ticks;
                var fill = new FillSnapshot(
                    active.SegmentId,
                    active.Used,
                    active.RecordCount,
                    _activeActivatedUtcTicks,
                    _activeFirstRecordUtcTicks,
                    _activeLastRecordUtcTicks,
                    sealedUtcTicks,
                    _activeAppendWorkTicks,
                    _activeGateWaitTicks,
                    DumpSlotWaitStopwatchTicks: 0);
                _metrics.NoteSealedAwaitingDump(active.SegmentId, active.Used, sealedUtcTicks, active.RecordCount);
                var pending = new PendingRotation(
                    active,
                    fill,
                    sealStopwatchTicks: 0,
                    Interlocked.Increment(ref _rotationGeneration));
                _pendingRotation = pending;
                _metrics.AddRotationCreated();
                return pending;
            }

            if (active.RecordCount == 0 && active.Used <= SegmentRecordFormat.SegmentHeaderSize)
            {
                return null;
            }

            var sealStart = Stopwatch.GetTimestamp();
            active.Seal();
            var fillSnapshot = CaptureAndResetFillState(active);
            var sealTicks = Stopwatch.GetTimestamp() - sealStart;
            var created = new PendingRotation(
                active,
                fillSnapshot,
                sealTicks,
                Interlocked.Increment(ref _rotationGeneration));
            _pendingRotation = created;
            _metrics.AddRotationCreated();
            _metrics.AddHandoff(sealTicks, swapTicks: 0, handoffPublishTicks: 0);
            return created;
        }

        /// <summary>
        /// Outside the append gate: wait for dump-slot/readers and complete the shared rotation.
        /// Any participant may complete; individual cancellation does not cancel the shared operation.
        /// </summary>
        private async Task ParticipateInRotationAsync(PendingRotation pending, CancellationToken cancellationToken)
        {
            var rotationWaitStart = Stopwatch.GetTimestamp();
            try
            {
                while (!pending.Completion.Task.IsCompleted)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    ThrowIfDumpFaulted();

                    var slotWaitStart = Stopwatch.GetTimestamp();
                    // Never cancel SemaphoreSlim.WaitAsync for rotation completion: cancel-after-acquire
                    // and abandoned pending waits permanently leak the single dump slot. Observe
                    // completion / caller cancellation via WhenAny, and release or continue-with-release
                    // any in-flight wait that is abandoned.
                    var dumpWaitTask = _dumpSlot.WaitAsync(CancellationToken.None);
                    var doneTask = pending.Completion.Task;
                    Task finished;
                    if (cancellationToken.CanBeCanceled)
                    {
                        var cancelTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        using (cancellationToken.Register(static s => ((TaskCompletionSource)s!).TrySetResult(), cancelTcs))
                        {
                            finished = await Task.WhenAny(dumpWaitTask, doneTask, cancelTcs.Task)
                                .ConfigureAwait(false);
                            if (ReferenceEquals(finished, cancelTcs.Task))
                            {
                                ReleaseDumpSlotIfWaitAcquiredOrAbandon(dumpWaitTask);
                                cancellationToken.ThrowIfCancellationRequested();
                            }
                        }
                    }
                    else
                    {
                        finished = await Task.WhenAny(dumpWaitTask, doneTask).ConfigureAwait(false);
                    }

                    if (finished == doneTask)
                    {
                        ReleaseDumpSlotIfWaitAcquiredOrAbandon(dumpWaitTask);
                        await doneTask.ConfigureAwait(false);
                        return;
                    }

                    await dumpWaitTask.ConfigureAwait(false);
                    var slotWaitTicks = Stopwatch.GetTimestamp() - slotWaitStart;
                    if (slotWaitTicks > 0)
                    {
                        _metrics.AddBackpressure(slotWaitTicks);
                        StoragePrometheusMetrics.Current.RecordBackpressureEvent();
                        _metrics.AddDumpSlotWaitOutsideGate(slotWaitTicks);
                        pending.Fill = pending.Fill with { DumpSlotWaitStopwatchTicks = slotWaitTicks };
                    }

                    // Slot acquired — must release on every non-handoff exit, including dump-fault throws
                    // from TryCompleteRotationAsync. Leaking the slot permanently wedges rotation waiters.
                    var slotHeld = true;
                    try
                    {
                        // Wait until the free buffer is reusable (owner release may still be in flight
                        // on the dump worker after it released the dump slot).
                        var free = GetFreeBuffer(pending.SealedBuffer);
                        if (!free.CanReuse)
                        {
                            var readerStart = Stopwatch.GetTimestamp();
                            try
                            {
                                using var reuseCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                                reuseCts.CancelAfter(TimeSpan.FromSeconds(30));
                                ThrowIfDumpFaulted();
                                // Also exit if another participant completed the rotation while we wait.
                                var reuseWait = free.WaitUntilReusableAsync(reuseCts.Token, ThrowIfDumpFaulted).AsTask();
                                var completed = await Task.WhenAny(reuseWait, pending.Completion.Task)
                                    .ConfigureAwait(false);
                                if (completed == pending.Completion.Task)
                                {
                                    await pending.Completion.Task.ConfigureAwait(false);
                                    return;
                                }

                                await reuseWait.ConfigureAwait(false);
                            }
                            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                            {
                                ThrowIfDumpFaulted();
                                throw new InvalidOperationException(
                                    "Free segment buffer is not reusable after dump-slot acquisition.");
                            }

                            var readerWait = Stopwatch.GetTimestamp() - readerStart;
                            _metrics.AddReaderWaitOutsideGate(readerWait);
                            _metrics.AddBufferReuseWait(readerWait);
                        }

                        // True only when this participant published to the dump worker (slot ownership transferred).
                        var handedOff = await TryCompleteRotationAsync(pending, cancellationToken).ConfigureAwait(false);
                        if (handedOff)
                        {
                            slotHeld = false;
                            return;
                        }

                        if (pending.Completion.Task.IsCompleted)
                        {
                            await pending.Completion.Task.ConfigureAwait(false);
                            return;
                        }
                    }
                    finally
                    {
                        if (slotHeld)
                        {
                            _dumpSlot.Release();
                        }
                    }
                }

                await pending.Completion.Task.ConfigureAwait(false);
            }
            finally
            {
                _metrics.AddRotationWait(Stopwatch.GetTimestamp() - rotationWaitStart);
            }
        }

        /// <summary>
        /// Attempts swap + dump handoff under the append gate. Returns true only when the dump slot
        /// ownership was transferred to the dump worker (caller must not release the slot).
        /// </summary>
        private async Task<bool> TryCompleteRotationAsync(PendingRotation pending, CancellationToken cancellationToken)
        {
            var reacquireStart = Stopwatch.GetTimestamp();
            await _appendGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            _metrics.AddGateReacquisition(Stopwatch.GetTimestamp() - reacquireStart);
            try
            {
                ThrowIfDumpFaulted();
                if (!IsReady)
                {
                    FailPendingRotationUnderGate(
                        pending,
                        new ObjectDisposedException(nameof(MemoryDumpSegmentStore)));
                    return false;
                }

                if (!ReferenceEquals(_pendingRotation, pending))
                {
                    _metrics.AddRotationValidationRetry();
                    return false;
                }

                if (!ReferenceEquals(_active, pending.SealedBuffer) || !_active.IsSealed)
                {
                    _metrics.AddRotationValidationRetry();
                    _pendingRotation = null;
                    pending.Completion.TrySetResult();
                    return false;
                }

                var free = GetFreeBuffer(pending.SealedBuffer);
                if (!free.CanReuse)
                {
                    _metrics.AddRotationValidationRetry();
                    return false;
                }

                var swapStart = Stopwatch.GetTimestamp();
                ActivateNewSegment(free);
                _active = free;
                _dumping = pending.SealedBuffer;
                var swapTicks = Stopwatch.GetTimestamp() - swapStart;

                var handoffStart = Stopwatch.GetTimestamp();
                var handoffPublishedUtcTicks = DateTime.UtcNow.Ticks;
                var handoffTicks = Stopwatch.GetTimestamp() - handoffStart;
                var job = new DumpJob(
                    pending.SealedBuffer,
                    pending.Fill,
                    handoffPublishedUtcTicks,
                    handoffStart,
                    pending.SealStopwatchTicks,
                    swapTicks,
                    handoffTicks);

                _metrics.NoteSealedAwaitingDump(
                    pending.SealedBuffer.SegmentId,
                    pending.Fill.BytesUsed,
                    pending.Fill.SealedUtcTicks,
                    pending.Fill.ArticleCount);
                NoteDumpEnqueued();
                if (!_dumpChannel.Writer.TryWrite(job))
                {
                    NoteDumpCompleted();
                    _metrics.NoteDumpPublished(pending.SealedBuffer.SegmentId);
                    _dumping = null;
                    _pendingRotation = null;
                    var ex = new InvalidOperationException(
                        "Dump handoff rejected: single-slot channel unexpectedly full while dump slot held.");
                    pending.Completion.TrySetException(ex);
                    throw ex;
                }

                // Dump worker owns dump-slot release from here.
                _pendingRotation = null;
                _metrics.AddHandoff(pending.SealStopwatchTicks, swapTicks, handoffTicks);
                _metrics.AddRotationCompleted();
                StoragePrometheusMetrics.Current.RecordSegmentRotation();
                pending.Completion.TrySetResult();
                return true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (ReferenceEquals(_pendingRotation, pending))
                {
                    _pendingRotation = null;
                }

                pending.Completion.TrySetException(ex);
                throw;
            }
            finally
            {
                _appendGate.Release();
            }
        }

        /// <summary>
        /// Clears <see cref="_pendingRotation"/> when it matches <paramref name="pending"/> and
        /// faults the shared completion (caller already holds the append gate).
        /// </summary>
        /// <param name="pending">Rotation to fail.</param>
        /// <param name="ex">Exception delivered to all joiners.</param>
        private void FailPendingRotationUnderGate(PendingRotation pending, Exception ex)
        {
            if (ReferenceEquals(_pendingRotation, pending))
            {
                _pendingRotation = null;
            }

            pending.Completion.TrySetException(ex);
        }

        /// <summary>Under the append gate: faults any in-flight rotation for dispose.</summary>
        private async Task FailPendingRotationForDisposeAsync()
        {
            await _appendGate.WaitAsync().ConfigureAwait(false);
            try
            {
                if (_pendingRotation is { } pending)
                {
                    _pendingRotation = null;
                    pending.Completion.TrySetException(
                        new ObjectDisposedException(nameof(MemoryDumpSegmentStore)));
                }
            }
            finally
            {
                _appendGate.Release();
            }
        }

        /// <summary>
        /// When a rotation waiter loses a WhenAny race to completion while a dump-slot
        /// wait is still in flight, either release immediately if the wait already acquired or attach
        /// a continuation that releases on a late acquire so the slot cannot be abandoned.
        /// </summary>
        /// <param name="dumpWaitTask">In-flight or completed dump-slot wait.</param>
        private void ReleaseDumpSlotIfWaitAcquiredOrAbandon(Task dumpWaitTask)
        {
            if (dumpWaitTask.IsCompleted)
            {
                if (dumpWaitTask.Status == TaskStatus.RanToCompletion)
                {
                    _dumpSlot.Release();
                }

                return;
            }

            _ = dumpWaitTask.ContinueWith(
                static (t, state) =>
                {
                    if (t.Status == TaskStatus.RanToCompletion)
                    {
                        ((SemaphoreSlim)state!).Release();
                    }
                },
                _dumpSlot,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        /// <summary>
        /// Best-effort fault of the pending rotation that sealed <paramref name="failedBuffer"/> after a
        /// dump worker failure (does not take the append gate; may race with completion).
        /// </summary>
        /// <remarks>
        /// Must not fault a newer pending rotation for a different sealed buffer. While dump N runs,
        /// publishers may already have installed a pending rotation for buffer N+1; waking that TCS
        /// with dump N's failure would complete the wrong waiters.
        /// </remarks>
        /// <param name="failedBuffer">Sealed buffer whose dump failed.</param>
        /// <param name="ex">Underlying dump failure.</param>
        private void SignalPendingRotationFault(MemorySegmentBuffer failedBuffer, Exception ex)
        {
            var pending = _pendingRotation;
            if (pending is null || !ReferenceEquals(pending.SealedBuffer, failedBuffer))
            {
                return;
            }

            pending.Completion.TrySetException(
                new InvalidOperationException("Segment dump failed; sealed buffer retained.", ex));
        }

        /// <summary>True when <paramref name="ex"/> is the latched dump-fault wrapper message.</summary>
        /// <param name="ex">Exception to classify.</param>
        /// <returns>True for dump-fault messaging used by publish paths.</returns>
        private static bool IsDumpFaultException(InvalidOperationException ex) =>
            ex.Message.Contains("Segment dump failed", StringComparison.Ordinal);

        /// <summary>
        /// Single dump-worker loop: claims each <see cref="DumpJob"/>, runs <see cref="DumpSealedAsync"/>,
        /// and always bookkeeps outstanding dump counts so the dump slot can be released.
        /// </summary>
        private async Task DumpWorkerLoopAsync()
        {
            try
            {
                await foreach (var job in _dumpChannel.Reader.ReadAllAsync().ConfigureAwait(false))
                {
                    var claimedUtcTicks = DateTime.UtcNow.Ticks;
                    try
                    {
                        // Yield so even a same-thread channel wake cannot run disk I/O under the appender.
                        await Task.Yield();
                        await DumpSealedAsync(job, claimedUtcTicks).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        // DumpSealedAsync records _dumpFault and rethrows; keep the worker alive so the
                        // dump slot is released in finally and subsequent publishes observe the fault.
                    }
                    finally
                    {
                        NoteDumpCompleted();
                    }
                }
            }
            catch (ChannelClosedException)
            {
                // The channel is already closed; teardown continues.
            }
        }

        /// <summary>Increments outstanding dumps and clears <see cref="_dumpIdle"/> on the 0→1 transition.</summary>
        private void NoteDumpEnqueued()
        {
            if (Interlocked.Increment(ref _outstandingDumps) == 1)
            {
                _dumpIdle.Reset();
            }
        }

        /// <summary>Decrements outstanding dumps and sets <see cref="_dumpIdle"/> when the last dump completes.</summary>
        private void NoteDumpCompleted()
        {
            if (Interlocked.Decrement(ref _outstandingDumps) == 0)
            {
                _dumpIdle.Set();
            }
        }

        /// <summary>
        /// Captures active-segment fill timing into a <see cref="FillSnapshot"/> for the sealed buffer
        /// and resets per-segment append/gate tick accumulators.
        /// </summary>
        /// <param name="sealedBuf">Buffer that was just sealed.</param>
        /// <returns>Fill sample attached to the dump job / metrics.</returns>
        private FillSnapshot CaptureAndResetFillState(MemorySegmentBuffer sealedBuf)
        {
            var sealedUtcTicks = DateTime.UtcNow.Ticks;
            var snapshot = new FillSnapshot(
                sealedBuf.SegmentId,
                sealedBuf.Used,
                sealedBuf.RecordCount,
                _activeActivatedUtcTicks,
                _activeFirstRecordUtcTicks,
                _activeLastRecordUtcTicks,
                sealedUtcTicks,
                _activeAppendWorkTicks,
                _activeGateWaitTicks,
                DumpSlotWaitStopwatchTicks: 0);
            _metrics.NoteSealedAwaitingDump(sealedBuf.SegmentId, sealedBuf.Used, sealedUtcTicks, sealedBuf.RecordCount);
            _activeAppendWorkTicks = 0;
            _activeGateWaitTicks = 0;
            _activeFirstRecordUtcTicks = 0;
            _activeLastRecordUtcTicks = 0;
            return snapshot;
        }

        /// <summary>
        /// Dump-worker critical path: write sealed buffer to <c>.hsg.tmp</c>, optional force-flush,
        /// atomic rename to <c>.hsg</c>, update hot path/retention using measured file length, SQLite
        /// commit with <c>FileLengthBytes</c>, then drain readers and release the buffer / dump slot.
        /// Latches <see cref="_dumpFault"/> on failure (no rename / no SQLite on fail-closed flush).
        /// </summary>
        /// <param name="job">Handoff payload from rotation.</param>
        /// <param name="dumpWorkerClaimedUtcTicks">UTC ticks when the worker claimed the job.</param>
        private async Task DumpSealedAsync(DumpJob job, long dumpWorkerClaimedUtcTicks)
        {
            var sealedBuf = job.Buffer;
            var fill = job.Fill;
            var sealedUtcTicks = fill.SealedUtcTicks;
            var root = _root ?? throw new InvalidOperationException("Root not set.");
            var tempPath = SegmentPathLayout.GetHotSegmentTempPath(root, sealedBuf.SegmentId);
            var finalPath = SegmentPathLayout.GetHotSegmentPath(root, sealedBuf.SegmentId);
            var incomingBytes = (long)sealedBuf.Used;
            _metrics.NoteSealedAwaitingDump(
                sealedBuf.SegmentId,
                incomingBytes,
                sealedUtcTicks > 0 ? sealedUtcTicks : DateTime.UtcNow.Ticks,
                fill.ArticleCount);
            _metrics.NoteDumpInProgress(sealedBuf.SegmentId);
            var totalStart = Stopwatch.GetTimestamp();
            var scheduleDelayTicks = Math.Max(0, totalStart - job.HandoffPublishedStopwatchTimestamp);
            _metrics.AddDumpScheduleDelay(scheduleDelayTicks);

            long openTicks = 0;
            long writeTicks = 0;
            long flushManagedTicks = 0;
            long flushToDiskTicks = 0;
            long closeTicks = 0;
            long renameTicks = 0;
            long releaseTicks = 0;
            long writeStartedUtcTicks = 0;
            long writeCompletedUtcTicks = 0;
            long flushToDiskStartedUtcTicks = 0;
            long flushToDiskCompletedUtcTicks = 0;
            long renameCompletedUtcTicks = 0;
            long bufferReleasedUtcTicks = 0;
            try
            {
                var beforeWrite = TestDumpBeforeWriteAsync;
                if (beforeWrite is not null)
                {
                    await beforeWrite().ConfigureAwait(false);
                }

                var openStart = Stopwatch.GetTimestamp();
                Directory.CreateDirectory(Path.GetDirectoryName(tempPath)!);
                await using var fs = new FileStream(
                    tempPath,
                    FileMode.Create,
                    FileAccess.Write,
                    FileShare.None,
                    bufferSize: _options.DumpBufferBytes,
                    FileOptions.Asynchronous | FileOptions.SequentialScan);
                openTicks = Stopwatch.GetTimestamp() - openStart;
                try
                {
                    writeStartedUtcTicks = DateTime.UtcNow.Ticks;
                    var phase = Stopwatch.GetTimestamp();
                    await WriteSealedBytesAsync(fs, sealedBuf).ConfigureAwait(false);
                    writeTicks = Stopwatch.GetTimestamp() - phase;
                    writeCompletedUtcTicks = DateTime.UtcNow.Ticks;

                    if (_options.PersistenceMode == MemoryDumpPersistenceMode.FlushBeforePublish)
                    {
                        phase = Stopwatch.GetTimestamp();
                        await fs.FlushAsync().ConfigureAwait(false);
                        flushManagedTicks = Stopwatch.GetTimestamp() - phase;

                        flushToDiskStartedUtcTicks = DateTime.UtcNow.Ticks;
                        phase = Stopwatch.GetTimestamp();
                        ForceFlushSegmentToDisk(fs);
                        flushToDiskTicks = Stopwatch.GetTimestamp() - phase;
                        flushToDiskCompletedUtcTicks = DateTime.UtcNow.Ticks;
                        _metrics.AddOsForceFlushCompletion();
                    }
                }
                finally
                {
                    var phase = Stopwatch.GetTimestamp();
                    await VectorNNTPD.Common.Core.DisposalHelpers.ReleaseAsync(fs).ConfigureAwait(false);
                    closeTicks = Stopwatch.GetTimestamp() - phase;
                }

                if (File.Exists(finalPath))
                {
                    throw new IOException("Completed segment already exists: " + finalPath);
                }

                var renameStart = Stopwatch.GetTimestamp();
                File.Move(tempPath, finalPath);
                renameTicks = Stopwatch.GetTimestamp() - renameStart;
                renameCompletedUtcTicks = DateTime.UtcNow.Ticks;

                sealedBuf.MarkDiskPublished(finalPath);
                _diskPaths[sealedBuf.SegmentId] = finalPath;
                _retention.AddPublished(sealedBuf.SegmentId, finalPath, incomingBytes);
                Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);

                var afterRename = TestAfterHotRenameBeforeSqliteAsync;
                if (afterRename is not null)
                {
                    await afterRename().ConfigureAwait(false);
                }

                CommitHotSegmentToSqlite(sealedBuf.SegmentId, finalPath, incomingBytes);

                var afterSqlite = TestAfterSqliteCommitAsync;
                if (afterSqlite is not null)
                {
                    await afterSqlite().ConfigureAwait(false);
                }

                // Prefer disk for new readers; drain memory readers then reuse buffer.
                var releaseStart = Stopwatch.GetTimestamp();
                if (!sealedBuf.TryReleaseOwner())
                {
                    await sealedBuf.WaitForReadersAsync(CancellationToken.None).ConfigureAwait(false);
                }

                _liveBuffers.TryRemove(sealedBuf.SegmentId, out _);
                releaseTicks = Stopwatch.GetTimestamp() - releaseStart;
                bufferReleasedUtcTicks = DateTime.UtcNow.Ticks;

                ScheduleDeferredFlush(finalPath);

                // Publish succeeded — retention catches up asynchronously (may temporarily overshoot).
                RequestRetentionSweep("post-publish");

                _metrics.NoteDumpPublished(sealedBuf.SegmentId);
                _metrics.AddDumpSuccess(
                    new MemoryDumpSegmentSample(
                        sealedBuf.SegmentId,
                        sealedBuf.Used,
                        fill.ArticleCount,
                        fill.ActivatedUtcTicks,
                        fill.FirstRecordUtcTicks,
                        fill.LastRecordUtcTicks,
                        sealedUtcTicks,
                        writeStartedUtcTicks,
                        writeCompletedUtcTicks,
                        flushToDiskStartedUtcTicks,
                        flushToDiskCompletedUtcTicks,
                        renameCompletedUtcTicks,
                        bufferReleasedUtcTicks,
                        fill.AppendWorkStopwatchTicks,
                        fill.AppendGateWaitStopwatchTicks,
                        fill.DumpSlotWaitStopwatchTicks,
                        writeTicks,
                        flushManagedTicks,
                        flushToDiskTicks,
                        closeTicks,
                        renameTicks,
                        releaseTicks,
                        Stopwatch.GetTimestamp() - totalStart,
                        _options.PersistenceMode,
                        job.HandoffPublishedUtcTicks,
                        dumpWorkerClaimedUtcTicks,
                        job.SealStopwatchTicks,
                        job.SwapStopwatchTicks,
                        job.HandoffPublishStopwatchTicks,
                        scheduleDelayTicks,
                        openTicks));

                // Terminal success: the segment is on disk and committed to SQLite. Recorded after the last
                // step that can throw so a segment never counts as both dumped and failed.
                TryRecordDumpSuccessMetrics(
                    incomingBytes,
                    fill.ArticleCount,
                    totalStart,
                    writeTicks,
                    flushManagedTicks + flushToDiskTicks,
                    renameTicks);
            }
            catch (Exception ex)
            {
                _metrics.AddDumpFailure();
                TryRecordDumpFailureMetrics();
                Volatile.Write(ref _dumpFaultUtcTicks, DateTime.UtcNow.Ticks);
                Volatile.Write(ref _dumpFaultSegmentId, sealedBuf.SegmentId);
                Volatile.Write(ref _dumpFaultErrorType, ex.GetType().Name);
                Volatile.Write(ref _dumpFault, ex);
                // Keep sealedBuf in the undumped backlog (InProgress) — process-local durability exposure.
                SignalPendingRotationFault(sealedBuf, ex);
                MemoryDumpRetentionLogMessages.SegmentDumpFailed(
                    _logger,
                    ex,
                    sealedBuf.SegmentId,
                    tempPath,
                    finalPath,
                    _options.PersistenceMode.ToString());
                try
                {
                    if (File.Exists(tempPath))
                    {
                        File.Delete(tempPath);
                    }
                }
                catch (Exception cleanupEx) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(cleanupEx))
                {
                    _ = cleanupEx; // Best-effort removal of the temporary dump file.
                }

                // Retain sealedBuf in _liveBuffers / _dumping for diagnostics; do not release.
                throw;
            }
            finally
            {
                if (_dumpFault is null)
                {
                    _dumping = null;
                }

                _dumpSlot.Release();
            }
        }

        /// <summary>Records dump success and RWCache I/O without allowing metrics faults into the dump path.</summary>
        private static void TryRecordDumpSuccessMetrics(
            long incomingBytes,
            long articleCount,
            long totalStart,
            long writeTicks,
            long flushTicks,
            long renameTicks)
        {
            try
            {
                var prometheus = StoragePrometheusMetrics.Current;
                prometheus.RecordSegmentDumped(incomingBytes);
                prometheus.ObserveSegmentDumpSeconds(Stopwatch.GetElapsedTime(totalStart).TotalSeconds);
                prometheus.ObserveSegmentSizeBytes(incomingBytes);
                prometheus.ObserveArticlesPerSegment(articleCount);
                var writeSeconds = writeTicks / (double)Stopwatch.Frequency;
                prometheus.RecordStorageIo(
                    StoragePrometheusTiers.RwCache,
                    StoragePrometheusIoOps.Write,
                    incomingBytes,
                    writeSeconds);
                if (flushTicks > 0)
                {
                    prometheus.RecordStorageIo(
                        StoragePrometheusTiers.RwCache,
                        StoragePrometheusIoOps.Flush,
                        bytes: 0,
                        flushTicks / (double)Stopwatch.Frequency);
                }

                prometheus.RecordStorageIo(
                    StoragePrometheusTiers.RwCache,
                    StoragePrometheusIoOps.Rename,
                    bytes: 0,
                    renameTicks / (double)Stopwatch.Frequency);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Records dump failure without allowing metrics faults into the dump path.</summary>
        private static void TryRecordDumpFailureMetrics()
        {
            try
            {
                var prometheus = StoragePrometheusMetrics.Current;
                prometheus.RecordSegmentDumpFailure();
                prometheus.RecordStorageIoFailure(StoragePrometheusTiers.RwCache, StoragePrometheusIoOps.Write);
                prometheus.RecordWorkerFailure(StoragePrometheusWorkers.SegmentDump);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>
        /// Forces the sealed-segment temp file through the OS toward stable storage when
        /// <see cref="MemoryDumpPersistenceMode.FlushBeforePublish"/> is selected.
        /// </summary>
        /// <remarks>
        /// Uses <see cref="FileStream.Flush(bool)"/> with <c>flushToDisk: true</c> (or the test seam).
        /// This requests durable writeback through the operating system; it does not guarantee
        /// power-loss survival if the device incorrectly acknowledges the flush, and it does not
        /// fsync the parent directory after the subsequent rename.
        /// </remarks>
        private void ForceFlushSegmentToDisk(FileStream fs)
        {
            var inject = TestForceFlushToDisk;
            if (inject is not null)
            {
                inject(fs);
                return;
            }

            fs.Flush(flushToDisk: true);
        }

        /// <summary>
        /// Sequentially writes the sealed buffer's used octets (segment header + records) to
        /// <paramref name="fs"/> using the configured dump buffer size.
        /// </summary>
        /// <param name="fs">Open temp segment file.</param>
        /// <param name="sealedBuf">Sealed memory segment.</param>
        private async Task WriteSealedBytesAsync(FileStream fs, MemorySegmentBuffer sealedBuf)
        {
            var used = sealedBuf.Used;
            var chunk = _options.DumpWriteChunkBytes;
            if (chunk <= 0 || chunk >= used)
            {
                await fs.WriteAsync(sealedBuf.Data.AsMemory(0, used)).ConfigureAwait(false);
                return;
            }

            for (var offset = 0; offset < used; offset += chunk)
            {
                var length = Math.Min(chunk, used - offset);
                await fs.WriteAsync(sealedBuf.Data.AsMemory(offset, length)).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Enqueues <paramref name="finalPath"/> for background <c>Flush(true)</c> when deferred
        /// flush mode is enabled; drops when the bounded channel is full.
        /// </summary>
        /// <param name="finalPath">Already-published <c>.hsg</c> absolute path.</param>
        private void ScheduleDeferredFlush(string finalPath)
        {
            if (_deferredFlushChannel is null)
            {
                return;
            }

            if (!_deferredFlushChannel.Writer.TryWrite(finalPath))
            {
                _metrics.AddDeferredFlushSkipped();
            }
        }

        /// <summary>
        /// Background loop for <see cref="MemoryDumpPersistenceMode.DeferredFlush"/>: opens each
        /// enqueued published path and calls <c>Flush(true)</c> best-effort without faulting ingest.
        /// </summary>
        /// <param name="cancellationToken">Stops the loop on dispose.</param>
        private async Task DeferredFlushLoopAsync(CancellationToken cancellationToken)
        {
            var channel = _deferredFlushChannel;
            if (channel is null)
            {
                return;
            }

            try
            {
                await foreach (var path in channel.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    try
                    {
                        await using var fs = new FileStream(
                            path,
                            FileMode.Open,
                            FileAccess.ReadWrite,
                            FileShare.ReadWrite,
                            bufferSize: 4096,
                            FileOptions.None);
                        var flushStart = Stopwatch.GetTimestamp();
                        fs.Flush(flushToDisk: true);
                        _metrics.AddDeferredFlushCompleted(Stopwatch.GetTimestamp() - flushStart);
                        StoragePrometheusMetrics.Current.RecordDeferredFlush(
                            StoragePrometheusOutcomes.DeferredFlush.Success);
                    }
                    catch (Exception) when (!cancellationToken.IsCancellationRequested)
                    {
                        // Best-effort deferred persistence; skip failures without faulting ingest.
                        StoragePrometheusMetrics.Current.RecordDeferredFlush(
                            StoragePrometheusOutcomes.DeferredFlush.Failure);
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>
        /// Completes the deferred-flush channel, awaits the worker (with timeout), cancels, and disposes CTS.
        /// </summary>
        private async Task StopDeferredFlushAsync()
        {
            if (_deferredFlushChannel is null || _deferredFlushCts is null || _deferredFlushTask is null)
            {
                return;
            }

            _deferredFlushChannel.Writer.TryComplete();
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                await _deferredFlushTask.WaitAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                try
                {
                    _deferredFlushCts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
            finally
            {
                VectorNNTPD.Common.Core.DisposalHelpers.Release(_deferredFlushCts);
            }
        }

        /// <summary>Returns the peer of the two fixed buffers that is not <paramref name="sealedBuf"/>.</summary>
        /// <param name="sealedBuf">Buffer currently sealed / dumping.</param>
        /// <returns>The other buffer, which must become reusable before activation.</returns>
        /// <exception cref="InvalidOperationException">Buffers were never allocated.</exception>
        private MemorySegmentBuffer GetFreeBuffer(MemorySegmentBuffer sealedBuf)
        {
            if (_bufferA is null || _bufferB is null)
            {
                throw new InvalidOperationException("Buffers not allocated.");
            }

            return ReferenceEquals(sealedBuf, _bufferA) ? _bufferB : _bufferA;
        }

        /// <summary>
        /// Allocates a new segment id, resets <paramref name="buffer"/> for that id, registers it in
        /// <see cref="_liveBuffers"/>, and clears active fill accounting.
        /// </summary>
        /// <param name="buffer">Free buffer becoming the new active segment.</param>
        private void ActivateNewSegment(MemorySegmentBuffer buffer)
        {
            var id = AllocateSegmentId();
            buffer.ResetForSegment(id);
            _liveBuffers[id] = buffer;
            _activeActivatedUtcTicks = DateTime.UtcNow.Ticks;
            _activeFirstRecordUtcTicks = 0;
            _activeLastRecordUtcTicks = 0;
            _activeAppendWorkTicks = 0;
            _activeGateWaitTicks = 0;
        }

        /// <summary>Per-segment fill timing captured at seal for dump metrics and samples.</summary>
        /// <param name="SegmentId">Id of the sealed segment.</param>
        /// <param name="BytesUsed">Octets used in the sealed buffer (header + records).</param>
        /// <param name="ArticleCount">Records committed into the segment.</param>
        /// <param name="ActivatedUtcTicks">UTC ticks when the segment became active.</param>
        /// <param name="FirstRecordUtcTicks">UTC ticks of the first record; 0 if empty.</param>
        /// <param name="LastRecordUtcTicks">UTC ticks of the last record; 0 if empty.</param>
        /// <param name="SealedUtcTicks">UTC ticks when the segment was sealed.</param>
        /// <param name="AppendWorkStopwatchTicks">Cumulative gate-hold work ticks while filling.</param>
        /// <param name="AppendGateWaitStopwatchTicks">Cumulative gate-wait ticks while filling.</param>
        /// <param name="DumpSlotWaitStopwatchTicks">Dump-slot wait outside the gate (updated by participants).</param>
        private readonly record struct FillSnapshot(
            uint SegmentId,
            long BytesUsed,
            int ArticleCount,
            long ActivatedUtcTicks,
            long FirstRecordUtcTicks,
            long LastRecordUtcTicks,
            long SealedUtcTicks,
            long AppendWorkStopwatchTicks,
            long AppendGateWaitStopwatchTicks,
            long DumpSlotWaitStopwatchTicks);

        /// <summary>Single-slot dump handoff payload (append gate → dump worker).</summary>
        /// <param name="Buffer">Sealed buffer whose used octets must be written to disk.</param>
        /// <param name="Fill">Fill timing snapshot at seal (may include dump-slot wait).</param>
        /// <param name="HandoffPublishedUtcTicks">UTC ticks when the job was published to the channel.</param>
        /// <param name="HandoffPublishedStopwatchTimestamp">Stopwatch timestamp at handoff publish.</param>
        /// <param name="SealStopwatchTicks">Duration of the seal under the append gate.</param>
        /// <param name="SwapStopwatchTicks">Duration of active/dumping buffer swap.</param>
        /// <param name="HandoffPublishStopwatchTicks">Duration of constructing/publishing the job.</param>
        private readonly record struct DumpJob(
            MemorySegmentBuffer Buffer,
            FillSnapshot Fill,
            long HandoffPublishedUtcTicks,
            long HandoffPublishedStopwatchTimestamp,
            long SealStopwatchTicks,
            long SwapStopwatchTicks,
            long HandoffPublishStopwatchTicks);

        /// <summary>Shared in-flight segment rotation; waiters join rather than sealing independently.</summary>
        private sealed class PendingRotation
        {
            /// <summary>
            /// Creates a rotation for <paramref name="sealedBuffer"/> with the given fill sample and generation.
            /// </summary>
            /// <param name="sealedBuffer">Active buffer that is sealed (or already sealed).</param>
            /// <param name="fill">Fill accounting at seal time.</param>
            /// <param name="sealStopwatchTicks">Seal duration under the gate.</param>
            /// <param name="rotationGeneration">Monotonic generation for diagnostics.</param>
            public PendingRotation(
                MemorySegmentBuffer sealedBuffer,
                FillSnapshot fill,
                long sealStopwatchTicks,
                long rotationGeneration)
            {
                SealedBuffer = sealedBuffer;
                Fill = fill;
                SealStopwatchTicks = sealStopwatchTicks;
                RotationGeneration = rotationGeneration;
                Completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            /// <summary>Shared completion signalled when handoff succeeds or the rotation faults.</summary>
            public TaskCompletionSource Completion { get; }

            /// <summary>Sealed buffer awaiting dump-slot acquisition and handoff.</summary>
            public MemorySegmentBuffer SealedBuffer { get; }

            /// <summary>Mutable fill sample (participants may record dump-slot wait).</summary>
            public FillSnapshot Fill { get; set; }

            /// <summary>Seal duration under the append gate.</summary>
            public long SealStopwatchTicks { get; }

            /// <summary>Generation assigned when this rotation was created.</summary>
            public long RotationGeneration { get; }
        }

        /// <summary>Atomically increments <see cref="_nextSegmentId"/> and returns it as <see cref="uint"/>.</summary>
        /// <returns>Next segment id.</returns>
        /// <exception cref="InvalidOperationException">Id space exhausted.</exception>
        private uint AllocateSegmentId()
        {
            var next = Interlocked.Increment(ref _nextSegmentId);
            if (next <= 0 || next > uint.MaxValue)
            {
                throw new InvalidOperationException("Segment id space exhausted.");
            }

            return (uint)next;
        }

        /// <summary>
        /// Opens a bounded payload stream from a hot or cold <c>.hsg</c> under a disk reader lease.
        /// Prefers a cached file handle via <see cref="SegmentReadHandleCache"/>;
        /// otherwise opens a dedicated <see cref="FileStream"/>. Never calls volume IoGate admission.
        /// </summary>
        /// <param name="entry">Published locator (segment, record offset, payload length).</param>
        /// <param name="path">Absolute segment file path.</param>
        /// <param name="locator">Formatted locator string for the result.</param>
        /// <param name="coldTier">True when <paramref name="path"/> is cold (Unavailable on I/O fault); false for hot (StorageError).</param>
        /// <returns>Found with <see cref="LeaseReleasingStream"/>, NotFound on tombstone/bounds, or Unavailable/StorageError on I/O.</returns>
        private ValueTask<HotArticleOpenResult> OpenDiskRead(
            SegmentIndexEntry entry,
            string path,
            string locator,
            bool coldTier)
        {
            var tier = coldTier ? StoragePrometheusTiers.RoCache : StoragePrometheusTiers.RwCache;
            if (!_diskLeases.TryAcquire(entry.SegmentId))
            {
                TryRecordLeaseAcquire(StoragePrometheusOutcomes.Lease.Tombstoned);
                return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, locator));
            }

            TryRecordLeaseAcquire(StoragePrometheusOutcomes.Lease.Success);
            TryAdjustLeasesActive(1);
            var openStart = Stopwatch.GetTimestamp();
            try
            {
                if (_readHandles is not null && _readHandles.TryGetHandle(entry.SegmentId, path, out var handle))
                {
                    var len = RandomAccess.GetLength(handle);
                    if (entry.PayloadOffset + entry.PayloadLength > len)
                    {
                        _diskLeases.Release(entry.SegmentId);
                        TryAdjustLeasesActive(-1);
                        return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, locator));
                    }

                    Stream stream = new LeaseReleasingStream(
                        new RandomAccessBoundedReadStream(handle, entry.PayloadOffset, entry.PayloadLength),
                        () =>
                        {
                            _diskLeases.Release(entry.SegmentId);
                            TryAdjustLeasesActive(-1);
                        });
                    TryRecordStorageIo(tier, StoragePrometheusIoOps.Read, entry.PayloadLength, openStart);
                    return ValueTask.FromResult(new HotArticleOpenResult(
                        HotArticleOpenStatus.Found,
                        stream,
                        locator,
                        tier));
                }

                var file = new FileStream(
                    path,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite,
                    bufferSize: 64 * 1024,
                    FileOptions.Asynchronous | FileOptions.RandomAccess);
                if (entry.PayloadOffset + entry.PayloadLength > file.Length)
                {
                    file.Dispose();
                    _diskLeases.Release(entry.SegmentId);
                    TryAdjustLeasesActive(-1);
                    return ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, locator));
                }

                Stream owned = new LeaseReleasingStream(
                    new BoundedReadStream(file, entry.PayloadOffset, entry.PayloadLength),
                    () =>
                    {
                        _diskLeases.Release(entry.SegmentId);
                        TryAdjustLeasesActive(-1);
                    });
                TryRecordStorageIo(tier, StoragePrometheusIoOps.Read, entry.PayloadLength, openStart);
                return ValueTask.FromResult(new HotArticleOpenResult(
                    HotArticleOpenStatus.Found,
                    owned,
                    locator,
                    tier));
            }
            catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException or IOException)
            {
                _diskLeases.Release(entry.SegmentId);
                TryAdjustLeasesActive(-1);
                TryRecordStorageIoFailure(tier, StoragePrometheusIoOps.Read);
                MarkSegmentUnavailable(entry.SegmentId, path, ex, coldTier);
                // Indexed but unreadable: cold faults may recover with the volume; hot faults are storage errors.
                // Never report NotFound for an indexed article solely because disk I/O failed.
                var status = coldTier ? HotArticleOpenStatus.Unavailable : HotArticleOpenStatus.StorageError;
                return ValueTask.FromResult(new HotArticleOpenResult(status, null, locator));
            }
            catch
            {
                _diskLeases.Release(entry.SegmentId);
                TryAdjustLeasesActive(-1);
                throw;
            }
        }

        private static void TryRecordLeaseAcquire(string result)
        {
            try
            {
                StoragePrometheusMetrics.Current.RecordLeaseAcquire(result);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryAdjustLeasesActive(int delta)
        {
            try
            {
                StoragePrometheusMetrics.Current.AdjustLeasesActive(delta);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryRecordStorageIo(string tier, string op, long bytes, long startTimestamp)
        {
            try
            {
                StoragePrometheusMetrics.Current.RecordStorageIo(
                    tier,
                    op,
                    bytes,
                    Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryRecordStorageIoFailure(string tier, string op)
        {
            try
            {
                StoragePrometheusMetrics.Current.RecordStorageIoFailure(tier, op);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryAdjustLeaseDrainWaiting(int delta)
        {
            try
            {
                StoragePrometheusMetrics.Current.AdjustLeaseDrainWaiting(delta);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryRecordLeaseDrain(string result, long startTimestamp)
        {
            try
            {
                var prometheus = StoragePrometheusMetrics.Current;
                prometheus.ObserveLeaseDrainSeconds(Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds);
                prometheus.RecordLeaseDrain(result);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryRecordHotDeletedBytes(long bytes)
        {
            try
            {
                StoragePrometheusMetrics.Current.RecordHotDeletedBytes(bytes);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>
        /// Rebuilds <see cref="_diskPaths"/> by enumerating completed hot <c>.hsg</c> files under
        /// <paramref name="root"/> (used when SQLite is disabled).
        /// </summary>
        /// <param name="root">Absolute hot root.</param>
        private void RefreshDiskPaths(string root)
        {
            foreach (var file in SegmentPathLayout.EnumerateHotSegmentFiles(root))
            {
                var name = Path.GetFileNameWithoutExtension(file);
                if (name.StartsWith("seg-", StringComparison.Ordinal)
                    && uint.TryParse(name.AsSpan(4), out var id))
                {
                    _diskPaths[id] = file;
                }
            }
        }

        /// <summary>
        /// Deletes incomplete hot dump temps (<c>.hsg.tmp</c>) left by a prior crash; does not
        /// touch published <c>.hsg</c> content.
        /// </summary>
        /// <param name="root">Absolute hot root.</param>
        private void DeleteOrphanTemporaryFiles(string root)
        {
            foreach (var file in SegmentPathLayout.EnumerateHotSegmentTempFiles(root))
            {
                long length = 0;
                try
                {
                    length = new FileInfo(file).Length;
                    File.Delete(file);
                    MemoryDumpRetentionLogMessages.OrphanTempDeleted(_logger, file, length);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    MemoryDumpRetentionLogMessages.InventorySkipped(
                        _logger,
                        file,
                        "orphan-temp-delete-failed:" + ex.GetType().Name);
                }
            }
        }

        /// <summary>
        /// Replaces hot retention inventory from on-disk <see cref="FileInfo.Length"/> for each
        /// path in <see cref="_diskPaths"/> (SQLite-disabled open path only).
        /// </summary>
        /// <param name="root">Hot root (unused beyond logging context; paths come from <see cref="_diskPaths"/>).</param>
        private void RebuildRetentionInventory(string root)
        {
            var entries = new List<(uint SegmentId, string Path, long Length)>();
            foreach (var pair in _diskPaths.OrderBy(static p => p.Key))
            {
                try
                {
                    var info = new FileInfo(pair.Value);
                    if (!info.Exists)
                    {
                        MemoryDumpRetentionLogMessages.InventorySkipped(
                            _logger,
                            pair.Value,
                            "missing-file");
                        continue;
                    }

                    entries.Add((pair.Key, pair.Value, info.Length));
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    MemoryDumpRetentionLogMessages.InventorySkipped(
                        _logger,
                        pair.Value,
                        "stat-failed:" + ex.GetType().Name);
                }
            }

            _retention.ReplaceInventory(entries);
        }

        /// <summary>
        /// Schedules a bounded, single-flight retention sweep. Never blocks dump publication.
        /// </summary>
        private void RequestRetentionSweep(string reason)
        {
            Volatile.Write(ref _retentionSweepNeeded, 1);
            if (Interlocked.CompareExchange(ref _retentionSweepRunning, 1, 0) != 0)
            {
                return;
            }

            _ = Task.Run(() => RetentionSweepLoop(reason));
        }

        /// <summary>
        /// Single-flight retention worker: repeatedly selects oldest victims while over target and
        /// begins eviction; re-arms if another sweep was requested during the run.
        /// </summary>
        /// <param name="reason">Diagnostic reason string for eviction logs.</param>
        private void RetentionSweepLoop(string reason)
        {
            var evicted = 0;
            try
            {
                do
                {
                    Volatile.Write(ref _retentionSweepNeeded, 0);
                    while (_retention.TrySelectOldestVictim(out var victim))
                    {
                        // Cold-published segments must never enter ordinary hot eviction, even if a
                        // migration claim was incorrectly released after PublishColdSegmentLocation.
                        if (_coldPaths.ContainsKey(victim.SegmentId))
                        {
                            EnsureColdPublishedHotDeletePending(victim.SegmentId);
                            continue;
                        }

                        if (BeginEviction(victim, reason))
                        {
                            evicted++;
                        }
                    }
                }
                while (Volatile.Read(ref _retentionSweepNeeded) != 0);
            }
            finally
            {
                Interlocked.Exchange(ref _retentionSweepRunning, 0);
                if (Volatile.Read(ref _retentionSweepNeeded) != 0)
                {
                    RequestRetentionSweep(reason);
                }
            }

            if (string.Equals(reason, "startup", StringComparison.Ordinal))
            {
                MemoryDumpRetentionLogMessages.StartupEvictionComplete(
                    _logger,
                    _retention.MaxBytes,
                    _retention.RetainedBytes,
                    _retention.RetainedSegmentCount,
                    evicted);
            }
        }

        /// <summary>
        /// Tombstones and unindexes <paramref name="victim"/>. Deletes immediately when no leases;
        /// otherwise schedules delete on final lease release. Never waits. Returns true when deleted now.
        /// </summary>
        private bool BeginEviction(RetainedSegmentVictim victim, string reason)
        {
            if (_coldPaths.ContainsKey(victim.SegmentId))
            {
                // Authoritative cold copy exists — refuse cascade-delete of SQLite / unindex.
                EnsureColdPublishedHotDeletePending(victim.SegmentId);
                return false;
            }

            _diskPaths.TryRemove(victim.SegmentId, out _);
            _sqlite.MarkSegmentPendingDelete(victim.SegmentId, DateTimeOffset.UtcNow);
            UnindexSegmentArticles(victim.SegmentId);

            var refs = _diskLeases.GetRefCount(victim.SegmentId);
            if (refs > 0)
            {
                MemoryDumpRetentionLogMessages.EvictionReaderDrain(_logger, victim.SegmentId, refs);
            }

            var deletedNow = false;
            _diskLeases.Tombstone(
                victim.SegmentId,
                onDrained: () =>
                {
                    // Always re-arm: success continues convergence; failure must not leave
                    // _retentionSweepNeeded set while no sweep task is running (async drain after
                    // the single-flight loop has already exited).
                    _ = TryDeleteVictim(victim, reason);
                    RequestRetentionSweep(reason);
                });

            // Tombstone may have invoked onDrained synchronously when refs were already zero.
            if (!_retention.IsPendingDelete(victim.SegmentId))
            {
                deletedNow = true;
            }

            return deletedNow;
        }

        /// <summary>
        /// Physically deletes a tombstoned segment. Returns true on success.
        /// Transient failures clear pending-delete so a later sweep can retry; never fails a dump.
        /// </summary>
        private bool TryDeleteVictim(RetainedSegmentVictim victim, string reason)
        {
            var retainedBefore = _retention.RetainedBytes;
            try
            {
                if (Volatile.Read(ref _testRetentionDeleteFailuresRemaining) > 0
                    && Interlocked.Decrement(ref _testRetentionDeleteFailuresRemaining) >= 0)
                {
                    throw new IOException("injected retention delete failure");
                }

                _readHandles?.Remove(victim.SegmentId);
                if (File.Exists(victim.Path))
                {
                    File.Delete(victim.Path);
                }

                _retention.CompleteDeletion(victim);
                _diskLeases.Remove(victim.SegmentId);
                Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);
                _sqlite.DeleteSegmentCascade(victim.SegmentId);
                MemoryDumpRetentionLogMessages.SegmentEvicted(
                    _logger,
                    victim.SegmentId,
                    victim.Length,
                    retainedBefore,
                    _retention.RetainedBytes,
                    reason);
                return true;
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                MemoryDumpRetentionLogMessages.EvictionDeleteFailed(
                    _logger,
                    victim.SegmentId,
                    victim.Path,
                    ex.GetType().Name);
                _retention.ClearPendingDelete(victim.SegmentId);
                // Keep tombstone + absent index/path so readers stay rejected; retry later.
                // SQLite remains PendingDelete until a successful physical delete.
                // Re-arm even when the caller is an async onDrained after the sweep task exited.
                RequestRetentionSweep(reason);
                return false;
            }
        }

        /// <summary>True when a segment has an authoritative cold path.</summary>
        internal bool IsColdSegment(uint segmentId) => _coldPaths.ContainsKey(segmentId);

        /// <summary>
        /// Test seam: when set, replaces <see cref="File.Delete(string)"/> for hot-source removal so
        /// I/O failures after cold publish can be injected without OS-specific file locks.
        /// </summary>
        internal Action<string>? HotSourceDeleteOverrideForTests { get; set; }

        /// <summary>
        /// Test seam: when set, replaces <see cref="File.Delete(string)"/> for cold-segment eviction
        /// so physical delete failures can be injected without OS-specific file locks.
        /// </summary>
        internal Action<string>? ColdSourceDeleteOverrideForTests { get; set; }

        /// <summary>
        /// True when the cold registry still accounts <paramref name="segmentId"/> as pending-delete
        /// (tombstoned/unindexed, physical delete not yet completed).
        /// </summary>
        /// <param name="segmentId">Cold segment id.</param>
        /// <returns><see langword="true"/> when pending-delete accounting still holds the bytes.</returns>
        internal bool IsColdPendingDelete(uint segmentId) =>
            _coldRegistry.TryGetValue(segmentId, out var reg) && Volatile.Read(ref reg.PendingDelete) != 0;

        /// <summary>
        /// Test seam: attempts ordinary hot retention victim selection (respects migration protection).
        /// </summary>
        /// <param name="victim">Selected victim when true.</param>
        /// <returns><see langword="true"/> when a victim was selected.</returns>
        internal bool TrySelectOldestHotVictimForTests(out RetainedSegmentVictim victim) =>
            _retention.TrySelectOldestVictim(out victim);

        /// <summary>
        /// Test seam: invokes <see cref="BeginEviction"/> (refuses cold-published segments).
        /// </summary>
        /// <param name="victim">Candidate hot retention victim.</param>
        /// <param name="reason">Diagnostic reason.</param>
        /// <returns><see langword="true"/> when deleted immediately.</returns>
        internal bool TryBeginEvictionForTests(RetainedSegmentVictim victim, string reason) =>
            BeginEviction(victim, reason);

        /// <summary>True when a segment still has a hot disk path.</summary>
        internal bool IsHotDiskSegment(uint segmentId) => _diskPaths.ContainsKey(segmentId);

        /// <summary>Current hot retention byte total (excludes cold-tier files).</summary>
        internal long HotRetainedBytes => _retention.RetainedBytes;

        /// <summary>Process-lifetime cold capacity eviction successes.</summary>
        internal long ColdEvictionCount => Interlocked.Read(ref _coldEvictionCount);

        /// <summary>
        /// Measures cold usage on <paramref name="jbodPath"/> for <paramref name="volumeId"/>:
        /// published cold lengths (including pending-delete) plus observed migration temps.
        /// </summary>
        internal ColdUsageMeasurement MeasureColdUsage(string volumeId, string jbodPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            long coldBytes = 0;
            long pendingDeleteBytes = 0;
            var count = 0;
            uint? oldest = null;
            foreach (var pair in _coldRegistry)
            {
                var reg = pair.Value;
                if (!string.Equals(reg.VolumeId, volumeId, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                coldBytes = checked(coldBytes + reg.Length);
                count++;
                if (Volatile.Read(ref reg.PendingDelete) != 0)
                {
                    pendingDeleteBytes = checked(pendingDeleteBytes + reg.Length);
                }

                if (oldest is null || pair.Key < oldest.Value)
                {
                    oldest = pair.Key;
                }
            }

            long tempBytes = 0;
            try
            {
                foreach (var tmp in SegmentPathLayout.EnumerateColdMigrationTempFiles(jbodPath))
                {
                    try
                    {
                        tempBytes = checked(tempBytes + new FileInfo(tmp).Length);
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        // Best-effort cleanup; this failure is intentionally contained here.
                    }
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }

            return new ColdUsageMeasurement(coldBytes, tempBytes, pendingDeleteBytes, count, oldest);
        }

        /// <summary>
        /// Selects the oldest published cold segment on <paramref name="volumeId"/> that is not
        /// pending-delete and not excluded. Oldest = lowest segment id.
        /// </summary>
        internal bool TrySelectOldestColdVictim(
            string volumeId,
            uint? excludeSegmentId,
            out ColdSegmentVictim victim)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ColdSegmentVictim best = default;
            var found = false;
            foreach (var pair in _coldRegistry)
            {
                if (excludeSegmentId is { } ex && pair.Key == ex)
                {
                    continue;
                }

                var reg = pair.Value;
                if (!string.Equals(reg.VolumeId, volumeId, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (Volatile.Read(ref reg.PendingDelete) != 0)
                {
                    continue;
                }

                if (!found || pair.Key < best.SegmentId)
                {
                    best = new ColdSegmentVictim(pair.Key, reg.Path, reg.Length, reg.VolumeId);
                    found = true;
                }
            }

            victim = best;
            return found;
        }

        /// <summary>
        /// Unindexes and tombstones a cold segment, then deletes when leases drain.
        /// Pending-delete bytes remain accounted until physical delete succeeds.
        /// </summary>
        internal bool BeginColdEviction(ColdSegmentVictim victim, string reason)
        {
            if (!_coldRegistry.TryGetValue(victim.SegmentId, out var reg))
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref reg.PendingDelete, 1, 0) != 0)
            {
                return false;
            }

            _coldPaths.TryRemove(victim.SegmentId, out _);
            _sqlite.MarkSegmentPendingDelete(victim.SegmentId, DateTimeOffset.UtcNow);
            UnindexSegmentArticles(victim.SegmentId);
            _migrationIndex?.Remove(victim.SegmentId);

            var refs = _diskLeases.GetRefCount(victim.SegmentId);
            if (refs > 0)
            {
                MemoryDumpRetentionLogMessages.EvictionReaderDrain(_logger, victim.SegmentId, refs);
            }

            var deletedNow = false;
            _diskLeases.Tombstone(
                victim.SegmentId,
                onDrained: () =>
                {
                    if (TryDeleteColdVictim(victim, reason))
                    {
                        // Capacity coordinator remeasures on next acquire.
                    }
                });

            if (!_coldRegistry.TryGetValue(victim.SegmentId, out _))
            {
                deletedNow = true;
            }

            return deletedNow;
        }

        /// <summary>Rebuilds cold registry entries that may have been altered outside the process.</summary>
        internal void ReconcileColdInventory(string volumeId, string jbodPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            var seen = new HashSet<uint>();
            foreach (var file in SegmentPathLayout.EnumerateColdSegmentFiles(jbodPath))
            {
                var name = Path.GetFileNameWithoutExtension(file);
                if (!name.StartsWith("seg-", StringComparison.Ordinal)
                    || !uint.TryParse(name.AsSpan(4), out var id))
                {
                    continue;
                }

                seen.Add(id);
                long length;
                try
                {
                    length = new FileInfo(file).Length;
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    continue;
                }

                _coldPaths[id] = file;
                _coldRegistry.AddOrUpdate(
                    id,
                    _ => new ColdSegmentRegistration(file, volumeId, length),
                    (_, existing) =>
                    {
                        existing.Path = file;
                        existing.VolumeId = volumeId;
                        existing.Length = length;
                        return existing;
                    });
            }

            foreach (var pair in _coldRegistry)
            {
                if (!string.Equals(pair.Value.VolumeId, volumeId, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (seen.Contains(pair.Key))
                {
                    continue;
                }

                // File gone externally while still registered: drop inventory (no longer consumes space).
                if (Volatile.Read(ref pair.Value.PendingDelete) == 0)
                {
                    _coldRegistry.TryRemove(pair.Key, out _);
                    _coldPaths.TryRemove(pair.Key, out _);
                }
            }
        }

        /// <summary>
        /// Physically deletes a tombstoned cold segment, drops registry/leases, and cascades SQLite
        /// delete. On failure keeps pending-delete accounting for a later retry.
        /// </summary>
        /// <param name="victim">Cold victim selected for eviction.</param>
        /// <param name="reason">Diagnostic reason (currently unused beyond API symmetry).</param>
        /// <returns>True when the file and registry entry were removed.</returns>
        private bool TryDeleteColdVictim(ColdSegmentVictim victim, string reason)
        {
            try
            {
                _readHandles?.Remove(victim.SegmentId);
                if (ColdSourceDeleteOverrideForTests is { } deleteOverride)
                {
                    deleteOverride(victim.Path);
                }
                else if (File.Exists(victim.Path))
                {
                    File.Delete(victim.Path);
                }

                _coldRegistry.TryRemove(victim.SegmentId, out _);
                _diskLeases.Remove(victim.SegmentId);
                _sqlite.DeleteSegmentCascade(victim.SegmentId);
                Interlocked.Increment(ref _coldEvictionCount);
                long remainingCold = 0;
                using var coldEnumerator = _coldRegistry.GetEnumerator();
                while (coldEnumerator.MoveNext())
                {
                    var pair = coldEnumerator.Current;
                    if (string.Equals(pair.Value.VolumeId, victim.VolumeId, StringComparison.OrdinalIgnoreCase))
                    {
                        remainingCold = checked(remainingCold + pair.Value.Length);
                    }
                }

                ColdJbodCapacityLogMessages.ColdSegmentEvicted(
                    _logger,
                    victim.SegmentId,
                    victim.VolumeId,
                    victim.Length,
                    remainingCold);
                _ = reason;
                return true;
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                ColdJbodCapacityLogMessages.ColdEvictionDeleteDeferred(
                    _logger,
                    victim.SegmentId,
                    victim.VolumeId,
                    ex.GetType().Name);
                // Keep pending-delete so capacity still counts the file until a later retry.
                return false;
            }
        }

        /// <summary>
        /// Installs an authoritative cold path for readers and registers length for capacity accounting.
        /// Length should match SQLite <c>FileLengthBytes</c> / hot source length at migration publish.
        /// </summary>
        /// <param name="segmentId">Segment sequence id.</param>
        /// <param name="coldPath">Absolute cold <c>.hsg</c> path.</param>
        /// <param name="volumeId">JBOD volume id owning the path.</param>
        /// <param name="length">Accounted file length in bytes.</param>
        private void RegisterColdSegment(uint segmentId, string coldPath, string volumeId, long length)
        {
            _coldPaths[segmentId] = coldPath;
            _coldRegistry[segmentId] = new ColdSegmentRegistration(coldPath, volumeId, length);
        }

        /// <summary>Cold usage breakdown for one JBOD.</summary>
        /// <param name="ColdSegmentBytes">Published cold lengths including pending-delete.</param>
        /// <param name="TemporaryMigrationBytes">Observed <c>.mig.tmp</c> lengths.</param>
        /// <param name="PendingDeleteBytes">Subset of cold bytes pending physical delete.</param>
        /// <param name="SegmentCount">Published cold segment count.</param>
        /// <param name="OldestSegmentId">Lowest segment id when any exist.</param>
        internal readonly record struct ColdUsageMeasurement(
            long ColdSegmentBytes,
            long TemporaryMigrationBytes,
            long PendingDeleteBytes,
            int SegmentCount,
            uint? OldestSegmentId);

        /// <summary>Mutable cold-tier registration for capacity measurement and oldest-first eviction.</summary>
        private sealed class ColdSegmentRegistration
        {
            /// <summary>Creates a live (non-pending-delete) registration.</summary>
            /// <param name="path">Absolute cold <c>.hsg</c> path.</param>
            /// <param name="volumeId">Owning JBOD volume id.</param>
            /// <param name="length">Accounted file length.</param>
            public ColdSegmentRegistration(string path, string volumeId, long length)
            {
                Path = path;
                VolumeId = volumeId;
                Length = length;
            }

            /// <summary>Absolute cold segment path (may be updated by reconcile).</summary>
            public string Path;

            /// <summary>JBOD volume id for this registration.</summary>
            public string VolumeId;

            /// <summary>Accounted length (typically SQLite <c>FileLengthBytes</c>).</summary>
            public long Length;

            /// <summary>Non-zero when eviction has marked the segment pending physical delete.</summary>
            public int PendingDelete;
        }

        /// <summary>
        /// Claims the oldest eligible published hot segment for migration.
        /// Excludes pending retention deletes, already-migrating, live buffers, and the dumping buffer.
        /// </summary>
        internal bool TryClaimOldestHotSegmentForMigration(out RetainedSegmentVictim victim)
        {
            while (_retention.TryClaimOldestForMigration(out victim))
            {
                if (_liveBuffers.ContainsKey(victim.SegmentId)
                    || (_dumping is { } dumping && dumping.SegmentId == victim.SegmentId)
                    || _coldPaths.ContainsKey(victim.SegmentId)
                    || !_diskPaths.ContainsKey(victim.SegmentId))
                {
                    _retention.ReleaseMigrationClaim(victim.SegmentId);
                    continue;
                }

                var index = _migrationIndex;
                if (index is not null)
                {
                    index.Upsert(new HotSegmentMigrationRecord
                    {
                        SegmentId = victim.SegmentId,
                        Tier = HotSegmentTier.Migrating,
                        HotPath = victim.Path,
                        Length = victim.Length,
                    });
                }

                return true;
            }

            victim = default;
            return false;
        }

        /// <summary>
        /// Releases a migration claim after a <em>pre-cold-publish</em> failure (hot source preserved).
        /// When an authoritative cold location already exists, the claim is retained as
        /// cold-published / hot-delete-pending instead — ordinary hot eviction must not select it.
        /// </summary>
        /// <param name="segmentId">Segment whose pre-publish migration claim is released.</param>
        internal void ReleaseHotMigrationClaim(uint segmentId)
        {
            if (_coldPaths.ContainsKey(segmentId))
            {
                EnsureColdPublishedHotDeletePending(segmentId);
                return;
            }

            _retention.ReleaseMigrationClaim(segmentId);
            var index = _migrationIndex;
            if (index is not null && index.TryGet(segmentId, out var rec) && rec.Tier == HotSegmentTier.Migrating)
            {
                rec.Tier = HotSegmentTier.Hot;
                rec.ColdPath = null;
                index.Upsert(rec);
            }
        }

        /// <summary>
        /// True when <paramref name="segmentId"/> is held under a migration claim or
        /// cold-published hot-delete-pending protection (skipped by ordinary hot retention).
        /// </summary>
        /// <param name="segmentId">Segment id to inspect.</param>
        /// <returns><see langword="true"/> when retention will not select the segment as a hot victim.</returns>
        internal bool IsMigrationProtected(uint segmentId) => _retention.IsMigrating(segmentId);

        /// <summary>
        /// Keeps a cold-published segment protected from ordinary hot eviction while the hot source
        /// file may still exist. Prefers retaining both copies over cascade-deleting SQLite.
        /// </summary>
        /// <param name="segmentId">Segment with an authoritative cold location.</param>
        internal void EnsureColdPublishedHotDeletePending(uint segmentId)
        {
            if (!_coldPaths.ContainsKey(segmentId))
            {
                return;
            }

            var root = _root ?? Path.GetFullPath(_options.RootDirectory);
            var hotPath = SegmentPathLayout.GetHotSegmentPath(root, segmentId);
            var index = _migrationIndex;
            HotSegmentMigrationRecord? rec = null;
            if (index is not null && index.TryGet(segmentId, out var existing))
            {
                rec = existing;
                if (!string.IsNullOrWhiteSpace(existing.HotPath))
                {
                    hotPath = existing.HotPath;
                }
            }

            long length = 0;
            if (rec is not null && rec.Length > 0)
            {
                length = rec.Length;
            }
            else if (_coldRegistry.TryGetValue(segmentId, out var reg))
            {
                length = reg.Length;
            }
            else if (File.Exists(hotPath))
            {
                length = new FileInfo(hotPath).Length;
            }

            var retained = _retention.GetRetainedSegmentIdsAscending();
            var inRetention = false;
            for (var i = 0; i < retained.Length; i++)
            {
                if (retained[i] == segmentId)
                {
                    inRetention = true;
                    break;
                }
            }

            if (!inRetention && File.Exists(hotPath))
            {
                _retention.AddPublished(segmentId, hotPath, length);
            }

            _retention.EnsureMigrationProtected(segmentId);

            if (index is not null)
            {
                var record = rec ?? new HotSegmentMigrationRecord { SegmentId = segmentId };
                record.Tier = HotSegmentTier.Cold;
                record.HotPath = File.Exists(hotPath) ? hotPath : record.HotPath;
                if (_coldPaths.TryGetValue(segmentId, out var coldPath))
                {
                    record.ColdPath = coldPath;
                }

                if (_coldRegistry.TryGetValue(segmentId, out var coldReg)
                    && !string.IsNullOrWhiteSpace(coldReg.VolumeId))
                {
                    record.JbodVolumeId = coldReg.VolumeId;
                }

                if (length > 0)
                {
                    record.Length = length;
                }

                index.Upsert(record);
            }

            Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);
        }

        /// <summary>
        /// Selects one cold-published segment on <paramref name="jbodVolumeId"/> whose hot source
        /// still needs lease-safe deletion. Keeps migration protection while the delete is attempted.
        /// </summary>
        /// <param name="jbodVolumeId">Destination volume id that owns the cold copy.</param>
        /// <param name="victim">Hot source victim when pending work exists.</param>
        /// <returns><see langword="true"/> when a pending hot delete was found.</returns>
        internal bool TryTakeColdPublishedHotDeletePending(
            string jbodVolumeId,
            out RetainedSegmentVictim victim)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodVolumeId);
            var index = _migrationIndex;
            if (index is null)
            {
                victim = default;
                return false;
            }

            foreach (var rec in index.Snapshot())
            {
                if (rec.Tier != HotSegmentTier.Cold)
                {
                    continue;
                }

                if (!string.Equals(rec.JbodVolumeId, jbodVolumeId, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (!_coldPaths.ContainsKey(rec.SegmentId))
                {
                    continue;
                }

                var hotPath = rec.HotPath;
                if (string.IsNullOrWhiteSpace(hotPath))
                {
                    var root = _root ?? Path.GetFullPath(_options.RootDirectory);
                    hotPath = SegmentPathLayout.GetHotSegmentPath(root, rec.SegmentId);
                }

                if (!File.Exists(hotPath))
                {
                    continue;
                }

                EnsureColdPublishedHotDeletePending(rec.SegmentId);
                var length = rec.Length > 0 ? rec.Length : new FileInfo(hotPath).Length;
                victim = new RetainedSegmentVictim(rec.SegmentId, hotPath, length);
                return true;
            }

            victim = default;
            return false;
        }

        /// <summary>
        /// Installs the published cold path as authoritative for new readers while hot leases drain.
        /// Leaves the segment migration-protected until <see cref="CompleteHotSourceDeletionAfterMigrationAsync"/>
        /// removes the hot source; failures after this point must not release ordinary hot eviction eligibility.
        /// </summary>
        /// <param name="victim">Hot source still accounted in retention.</param>
        /// <param name="coldPath">Final cold <c>.hsg</c> path.</param>
        /// <param name="jbodVolumeId">Configured JBOD volume id for the cold copy.</param>
        internal void PublishColdSegmentLocation(
            RetainedSegmentVictim victim,
            string coldPath,
            string jbodVolumeId)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(coldPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodVolumeId);

            // Durable location first: SQLite is the restart authority. Mutating in-memory cold/hot
            // maps before a successful commit left a window where RAM advertised cold while SQLite
            // still recorded hot after a failed CommitColdSegmentLocation.
            var coldFull = Path.GetFullPath(coldPath);
            var shardDir = Path.GetDirectoryName(coldFull)
                ?? throw new InvalidOperationException("Cold path has no shard directory.");
            var jbodRoot = Path.GetDirectoryName(shardDir)
                ?? throw new InvalidOperationException("Cold path has no JBOD root.");
            var relative = Path.GetRelativePath(jbodRoot, coldFull).Replace('\\', '/');
            _sqlite.CommitColdSegmentLocation(
                victim.SegmentId,
                jbodVolumeId,
                relative,
                victim.Length,
                DateTimeOffset.UtcNow);

            RegisterColdSegment(victim.SegmentId, coldPath, jbodVolumeId, victim.Length);
            _diskPaths.TryRemove(victim.SegmentId, out _);
            var index = _migrationIndex;
            index?.Upsert(new HotSegmentMigrationRecord
            {
                SegmentId = victim.SegmentId,
                Tier = HotSegmentTier.Cold,
                HotPath = victim.Path,
                ColdPath = coldPath,
                JbodVolumeId = jbodVolumeId,
                Length = victim.Length,
            });

            // Cold is now authoritative — keep hot-delete-pending protection even if a caller
            // later invokes ReleaseHotMigrationClaim.
            _retention.EnsureMigrationProtected(victim.SegmentId);
        }

        /// <summary>
        /// Deletes the NVMe source after cold publish once hot reader leases drain, then drops hot retention bytes.
        /// Idempotent when the hot file is already gone. Does not touch the authoritative cold SQLite row.
        /// </summary>
        /// <param name="victim">Hot source path/length accounted in retention.</param>
        /// <param name="cancellationToken">Cancels the lease wait; cold-published state is preserved by the caller.</param>
        /// <param name="leaseDrainTimeout">
        /// Maximum wait for disk reader leases; defaults to five minutes. Tests may inject a short bound.
        /// </param>
        /// <exception cref="TimeoutException">Leases did not drain before <paramref name="leaseDrainTimeout"/>.</exception>
        internal async Task CompleteHotSourceDeletionAfterMigrationAsync(
            RetainedSegmentVictim victim,
            CancellationToken cancellationToken,
            TimeSpan? leaseDrainTimeout = null)
        {
            var timeout = leaseDrainTimeout ?? TimeSpan.FromMinutes(5);
            var deadline = DateTime.UtcNow + timeout;
            var drainStart = Stopwatch.GetTimestamp();
            TryAdjustLeaseDrainWaiting(1);
            try
            {
                while (_diskLeases.GetRefCount(victim.SegmentId) > 0)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (DateTime.UtcNow >= deadline)
                    {
                        TryRecordLeaseDrain(
                            StoragePrometheusOutcomes.LeaseDrain.Timeout,
                            drainStart);
                        throw new TimeoutException(
                            "Timed out waiting for hot reader leases before deleting migrated segment "
                            + victim.SegmentId);
                    }

                    await Task.Delay(5, cancellationToken).ConfigureAwait(false);
                }

                TryRecordLeaseDrain(StoragePrometheusOutcomes.LeaseDrain.Success, drainStart);
            }
            catch (OperationCanceledException)
            {
                TryRecordLeaseDrain(StoragePrometheusOutcomes.LeaseDrain.Cancelled, drainStart);
                throw;
            }
            finally
            {
                TryAdjustLeaseDrainWaiting(-1);
            }

            _readHandles?.Remove(victim.SegmentId);
            var deleteStart = Stopwatch.GetTimestamp();
            try
            {
                if (HotSourceDeleteOverrideForTests is { } deleteOverride)
                {
                    deleteOverride(victim.Path);
                }
                else
                {
                    // Prefer the claimed path; fall back to the canonical hot layout when inventory
                    // retained a divergent string (case/normalization) so success never skips delete.
                    var path = victim.Path;
                    if (!File.Exists(path) && _root is { } root)
                    {
                        var canonical = SegmentPathLayout.GetHotSegmentPath(root, victim.SegmentId);
                        if (File.Exists(canonical))
                        {
                            path = canonical;
                        }
                    }

                    if (File.Exists(path))
                    {
                        File.Delete(path);
                    }

                    _diskPaths.TryRemove(victim.SegmentId, out _);
                }

                TryRecordStorageIo(
                    StoragePrometheusTiers.RwCache,
                    StoragePrometheusIoOps.Delete,
                    victim.Length,
                    deleteStart);
                TryRecordHotDeletedBytes(victim.Length);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                TryRecordStorageIoFailure(StoragePrometheusTiers.RwCache, StoragePrometheusIoOps.Delete);
                throw;
            }

            _retention.CompleteMigrationRemoval(victim);
            Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);
            var index = _migrationIndex;
            if (index is not null)
            {
                string? jbodVolumeId = null;
                if (index.TryGet(victim.SegmentId, out var existing))
                {
                    jbodVolumeId = existing.JbodVolumeId;
                }
                else if (_coldRegistry.TryGetValue(victim.SegmentId, out var reg))
                {
                    jbodVolumeId = reg.VolumeId;
                }

                index.Upsert(new HotSegmentMigrationRecord
                {
                    SegmentId = victim.SegmentId,
                    Tier = HotSegmentTier.Cold,
                    HotPath = null,
                    ColdPath = _coldPaths.TryGetValue(victim.SegmentId, out var cold) ? cold : null,
                    JbodVolumeId = jbodVolumeId,
                    Length = victim.Length,
                });
            }
        }

        /// <summary>
        /// Startup recovery for migration: drop incomplete cold temps; reconcile interrupted
        /// migration-index records; ensure cold paths from SQLite. Does not enumerate or parse
        /// published cold <c>.hsg</c> files for article-index reconstruction.
        /// </summary>
        internal void RecoverMigrationState(IReadOnlyList<(string VolumeId, string JbodPath)> jbodDestinations)
        {
            ArgumentNullException.ThrowIfNull(jbodDestinations);
            var index = _migrationIndex ?? throw new InvalidOperationException("Store is not open.");
            index.Load();

            foreach (var (_, jbodPath) in jbodDestinations)
            {
                foreach (var tmp in SegmentPathLayout.EnumerateColdMigrationTempFiles(jbodPath))
                {
                    try
                    {
                        File.Delete(tmp);
                        MemoryDumpRetentionLogMessages.OrphanTempDeleted(_logger, tmp, 0);
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        MemoryDumpRetentionLogMessages.InventorySkipped(
                            _logger,
                            tmp,
                            "mig-temp-delete-failed:" + ex.GetType().Name);
                    }
                }
            }

            foreach (var rec in index.Snapshot())
            {
                var hotExists = !string.IsNullOrWhiteSpace(rec.HotPath) && File.Exists(rec.HotPath);
                var coldExists = !string.IsNullOrWhiteSpace(rec.ColdPath) && File.Exists(rec.ColdPath);

                if (rec.Tier == HotSegmentTier.Migrating)
                {
                    if (coldExists)
                    {
                        RegisterColdSegment(
                            rec.SegmentId,
                            rec.ColdPath!,
                            rec.JbodVolumeId ?? string.Empty,
                            rec.Length > 0 ? rec.Length : new FileInfo(rec.ColdPath!).Length);
                        _diskPaths.TryRemove(rec.SegmentId, out _);
                        _retention.MarkMigratingForRecovery(rec.SegmentId);
                        rec.Tier = HotSegmentTier.Cold;
                        index.Upsert(rec);
                        if (hotExists)
                        {
                            // Leave hot file for lease-safe deletion by a worker.
                            _retention.MarkMigratingForRecovery(rec.SegmentId);
                        }
                        else
                        {
                            _retention.CompleteMigrationRemoval(
                                new RetainedSegmentVictim(rec.SegmentId, rec.HotPath ?? string.Empty, rec.Length));
                            Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);
                            rec.HotPath = null;
                            index.Upsert(rec);
                        }
                    }
                    else if (hotExists)
                    {
                        rec.Tier = HotSegmentTier.Hot;
                        rec.ColdPath = null;
                        index.Upsert(rec);
                        _retention.ReleaseMigrationClaim(rec.SegmentId);
                    }
                    else
                    {
                        throw new InvalidOperationException(
                            "Migration recovery found neither hot nor cold copy for segment "
                            + rec.SegmentId
                            + ".");
                    }
                }
                else if (rec.Tier == HotSegmentTier.Cold)
                {
                    if (coldExists)
                    {
                        RegisterColdSegment(
                            rec.SegmentId,
                            rec.ColdPath!,
                            rec.JbodVolumeId ?? string.Empty,
                            rec.Length > 0 ? rec.Length : new FileInfo(rec.ColdPath!).Length);
                        _diskPaths.TryRemove(rec.SegmentId, out _);
                        if (hotExists)
                        {
                            _retention.MarkMigratingForRecovery(rec.SegmentId);
                        }
                        else if (_retention.IsMigrating(rec.SegmentId)
                                 || _retention.GetRetainedSegmentIdsAscending().Contains(rec.SegmentId))
                        {
                            _retention.CompleteMigrationRemoval(
                                new RetainedSegmentVictim(rec.SegmentId, rec.HotPath ?? string.Empty, rec.Length));
                            Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);
                        }
                    }
                    else if (hotExists)
                    {
                        rec.Tier = HotSegmentTier.Hot;
                        rec.ColdPath = null;
                        index.Upsert(rec);
                        _coldPaths.TryRemove(rec.SegmentId, out _);
                        _coldRegistry.TryRemove(rec.SegmentId, out _);
                        if (!_diskPaths.ContainsKey(rec.SegmentId))
                        {
                            _diskPaths[rec.SegmentId] = rec.HotPath!;
                        }
                    }
                    else
                    {
                        throw new InvalidOperationException(
                            "Cold-tier record missing both copies for segment "
                            + rec.SegmentId
                            + ".");
                    }
                }
            }

            // Authoritative cold locations come from SQLite (and OpenAsync). Do not scan JBOD trees
            // for orphan .hsg files or re-parse article contents here.
            if (_sqlite.IsOpen)
            {
                InstallPublishedLocationsFromSqlite(
                    _root ?? Path.GetFullPath(_options.RootDirectory),
                    _sqlite.ListPublishedSegments(),
                    jbodDestinations);
            }

            // ReplaceInventory clears migration marks. Re-arm cold-published / hot-delete-pending
            // so ordinary hot retention cannot cascade-delete the authoritative cold SQLite row.
            RestoreColdPublishedHotDeletePendingAfterRecovery();

            Interlocked.Exchange(ref _segmentBytesOnDisk, _retention.RetainedBytes);
        }

        /// <summary>
        /// After SQLite location install, re-accounts any remaining hot sources for cold-published
        /// segments and keeps them migration-protected until lease-safe deletion completes.
        /// </summary>
        private void RestoreColdPublishedHotDeletePendingAfterRecovery()
        {
            var root = _root ?? Path.GetFullPath(_options.RootDirectory);
            var index = _migrationIndex;

            void ArmPending(uint segmentId, string hotPath, long length, string? jbodVolumeId, string? coldPath)
            {
                if (!_coldPaths.ContainsKey(segmentId) || !File.Exists(hotPath))
                {
                    return;
                }

                var retained = _retention.GetRetainedSegmentIdsAscending();
                var inRetention = false;
                for (var i = 0; i < retained.Length; i++)
                {
                    if (retained[i] == segmentId)
                    {
                        inRetention = true;
                        break;
                    }
                }

                if (!inRetention)
                {
                    _retention.AddPublished(segmentId, hotPath, length > 0 ? length : new FileInfo(hotPath).Length);
                }

                _retention.EnsureMigrationProtected(segmentId);

                if (index is not null)
                {
                    var record = index.TryGet(segmentId, out var existing)
                        ? existing
                        : new HotSegmentMigrationRecord { SegmentId = segmentId };
                    record.Tier = HotSegmentTier.Cold;
                    record.HotPath = hotPath;
                    record.ColdPath = coldPath ?? record.ColdPath;
                    if (!string.IsNullOrWhiteSpace(jbodVolumeId))
                    {
                        record.JbodVolumeId = jbodVolumeId;
                    }

                    if (length > 0)
                    {
                        record.Length = length;
                    }
                    else if (record.Length <= 0)
                    {
                        record.Length = new FileInfo(hotPath).Length;
                    }

                    index.Upsert(record);
                }
            }

            if (index is not null)
            {
                foreach (var rec in index.Snapshot())
                {
                    if (rec.Tier != HotSegmentTier.Cold)
                    {
                        continue;
                    }

                    var hotPath = !string.IsNullOrWhiteSpace(rec.HotPath)
                        ? rec.HotPath!
                        : SegmentPathLayout.GetHotSegmentPath(root, rec.SegmentId);
                    ArmPending(rec.SegmentId, hotPath, rec.Length, rec.JbodVolumeId, rec.ColdPath);
                }
            }

            if (_sqlite.IsOpen)
            {
                foreach (var seg in _sqlite.ListPublishedSegments())
                {
                    if (seg.Tier != IndexedStorageTier.Cold || seg.State != IndexedSegmentState.Published)
                    {
                        continue;
                    }

                    var hotPath = SegmentPathLayout.GetHotSegmentPath(root, seg.SegmentId);
                    ArmPending(
                        seg.SegmentId,
                        hotPath,
                        seg.FileLengthBytes,
                        seg.StorageVolumeId,
                        _coldPaths.TryGetValue(seg.SegmentId, out var cold) ? cold : null);
                }
            }
        }

        /// <summary>Test helper: waits until retention is at/under target or timeout (readers may delay).</summary>
        internal async Task WaitForRetentionConvergenceAsync(
            TimeSpan timeout,
            CancellationToken cancellationToken = default)
        {
            var deadline = DateTime.UtcNow + timeout;
            RequestRetentionSweep("test-converge");
            while (DateTime.UtcNow < deadline)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!_retention.IsOverTarget && Volatile.Read(ref _retentionSweepRunning) == 0)
                {
                    return;
                }

                await Task.Delay(5, cancellationToken).ConfigureAwait(false);
                RequestRetentionSweep("test-converge");
            }
        }

        /// <summary>
        /// Throws when a dump fault is latched, blocking further publishes until process restart.
        /// </summary>
        /// <exception cref="InvalidOperationException">Dump fault is latched.</exception>
        private void ThrowIfDumpFaulted()
        {
            var fault = Volatile.Read(ref _dumpFault);
            if (fault is not null)
            {
                throw new InvalidOperationException("Segment dump failed; sealed buffer retained.", fault);
            }
        }

        /// <summary>
        /// Locator helper for non-ARTICLE paths (e.g. <see cref="TryGetLocator"/>): loads from SQLite
        /// and may install into the RAM index. Not used by <see cref="OpenReadAsync"/>.
        /// </summary>
        /// <param name="id">Article key.</param>
        /// <param name="entry">Resolved locator when found.</param>
        /// <returns>True when SQLite had a published row.</returns>
        private bool TryResolveArticleFromSqlite(HashedMessageId id, out SegmentIndexEntry entry)
        {
            entry = default;
            if (!_sqlite.IsOpen || !_sqlite.TryGetArticle(id, out var row))
            {
                return false;
            }

            entry = new SegmentIndexEntry(row.SegmentId, row.RecordOffset, row.PayloadLength);
            _ = _index.TryAdd(id, entry);
            return true;
        }

        /// <summary>
        /// Installs hot/cold path maps and hot retention inventory from SQLite published segment rows.
        /// Retention lengths use each row's <c>FileLengthBytes</c> — no <see cref="FileInfo"/> reads of
        /// <c>.hsg</c> content on this path.
        /// </summary>
        /// <param name="hotRoot">Absolute hot root for resolving relative hot paths.</param>
        /// <param name="publishedSegments">SQLite published segment rows.</param>
        /// <param name="jbodOverride">Optional JBOD map; defaults to constructor cold destinations.</param>
        private void InstallPublishedLocationsFromSqlite(
            string hotRoot,
            IReadOnlyList<IndexedSegmentRow> publishedSegments,
            IReadOnlyList<(string VolumeId, string JbodPath)>? jbodOverride = null)
        {
            var jbod = jbodOverride ?? _coldDestinations;
            var jbodById = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var (volumeId, jbodPath) in jbod)
            {
                if (!string.IsNullOrWhiteSpace(volumeId) && !string.IsNullOrWhiteSpace(jbodPath))
                {
                    jbodById[volumeId.Trim()] = Path.GetFullPath(jbodPath.Trim());
                }
            }

            var hotEntries = new List<(uint SegmentId, string Path, long Length)>();
            foreach (var seg in publishedSegments)
            {
                if (seg.State != IndexedSegmentState.Published)
                {
                    continue;
                }

                if (seg.Tier == IndexedStorageTier.Hot)
                {
                    if (!StorageRelativePath.TryResolveContainedRelative(hotRoot, seg.RelativePath, out var full))
                    {
                        MemoryDumpRetentionLogMessages.InventorySkipped(
                            _logger,
                            seg.RelativePath,
                            "relative-path-escapes-root");
                        continue;
                    }

                    _diskPaths[seg.SegmentId] = full;
                    hotEntries.Add((seg.SegmentId, full, seg.FileLengthBytes));
                }
                else if (seg.Tier == IndexedStorageTier.Cold)
                {
                    if (!jbodById.TryGetValue(seg.StorageVolumeId, out var jbodRoot))
                    {
                        MemoryDumpRetentionLogMessages.InventorySkipped(
                            _logger,
                            seg.RelativePath,
                            "cold-volume-unresolved:" + seg.StorageVolumeId);
                        continue;
                    }

                    if (!StorageRelativePath.TryResolveContainedRelative(jbodRoot, seg.RelativePath, out var full))
                    {
                        MemoryDumpRetentionLogMessages.InventorySkipped(
                            _logger,
                            seg.RelativePath,
                            "relative-path-escapes-root");
                        continue;
                    }

                    RegisterColdSegment(seg.SegmentId, full, seg.StorageVolumeId, seg.FileLengthBytes);
                    _diskPaths.TryRemove(seg.SegmentId, out _);
                }
            }

            // Retention uses SQLite FileLengthBytes — no FileInfo / content reads of .hsg files.
            _retention.ReplaceInventory(hotEntries);
        }

        /// <summary>
        /// After a disk open I/O fault for an indexed article: drops path maps, unindexes articles,
        /// marks the segment missing in SQLite when open, and records an open-fault counter.
        /// </summary>
        /// <param name="segmentId">Faulted segment.</param>
        /// <param name="path">Path that failed.</param>
        /// <param name="ex">I/O exception (type name logged; payload never logged).</param>
        /// <param name="coldTier">
        /// <see langword="true"/> when the fault was on the cold path (ARTICLE maps to Unavailable);
        /// <see langword="false"/> for hot (StorageError).
        /// </param>
        /// <remarks>
        /// This is the deferred detection path for presence/retrievability mismatch: <c>cache.requests</c>
        /// / <see cref="ContainsPublished"/> may have advertised the article until this open failed.
        /// Subsequent presence lookups return false after unindex. Volume health recovery alone does
        /// not reinstall Missing SQLite rows onto the RAM index.
        /// </remarks>
        private void MarkSegmentUnavailable(uint segmentId, string path, Exception ex, bool coldTier)
        {
            _diskPaths.TryRemove(segmentId, out _);
            _coldPaths.TryRemove(segmentId, out _);
            UnindexSegmentArticles(segmentId);

            if (_sqlite.IsOpen)
            {
                _sqlite.MarkSegmentMissing(segmentId, DateTimeOffset.UtcNow);
            }

            _metrics.AddSegmentOpenFaultUnindexed();
            MemoryDumpRetentionLogMessages.SegmentOpenFaultUnindexed(
                _logger,
                segmentId,
                path,
                ex.GetType().Name,
                coldTier ? "cold" : "hot");
        }

        /// <summary>
        /// Removes in-memory article locators for a segment. Uses SQLite key lists when available
        /// (O(articles-in-segment)) instead of scanning the full compact table.
        /// </summary>
        private void UnindexSegmentArticles(uint segmentId)
        {
            long payloadRemoved;
            if (_sqlite.IsOpen)
            {
                var rows = _sqlite.ListArticlesForSegment(segmentId);
                if (rows.Count == 0)
                {
                    return;
                }

                var keys = new HashedMessageId[rows.Count];
                for (var i = 0; i < rows.Count; i++)
                {
                    keys[i] = rows[i].ArticleKey;
                }

                _ = _index.RemoveKeys(keys, out payloadRemoved);
            }
            else
            {
                _ = _index.RemoveAllForSegment(segmentId, out payloadRemoved);
            }

            if (payloadRemoved > 0)
            {
                Interlocked.Add(ref _payloadBytes, -payloadRemoved);
            }
        }

        /// <summary>
        /// Commits a newly published hot segment to SQLite with relative path, measured
        /// <paramref name="fileLengthBytes"/>, and all in-memory articles for the segment.
        /// No-op when the index is disabled.
        /// </summary>
        /// <param name="segmentId">Published segment id.</param>
        /// <param name="finalPath">Absolute final <c>.hsg</c> path after rename.</param>
        /// <param name="fileLengthBytes">Actual file length accounted by retention and SQLite.</param>
        private void CommitHotSegmentToSqlite(uint segmentId, string finalPath, long fileLengthBytes)
        {
            if (!_sqlite.IsOpen)
            {
                return;
            }

            var root = _root ?? Path.GetFullPath(_options.RootDirectory);
            var relative = Path.GetRelativePath(root, Path.GetFullPath(finalPath)).Replace('\\', '/');
            var articles = CollectArticlesForSegment(segmentId);
            _sqlite.CommitHotSegmentPublished(
                segmentId,
                relative,
                fileLengthBytes,
                articles,
                DateTimeOffset.UtcNow);
        }

        /// <summary>Enumerates RAM-index entries belonging to <paramref name="segmentId"/> for SQLite commit.</summary>
        /// <param name="segmentId">Segment to collect.</param>
        /// <returns>Key/entry pairs for the segment.</returns>
        private List<(HashedMessageId Key, SegmentIndexEntry Entry)> CollectArticlesForSegment(uint segmentId)
        {
            var list = new List<(HashedMessageId, SegmentIndexEntry)>();
            using var indexEnumerator = _index.Enumerate().GetEnumerator();
            while (indexEnumerator.MoveNext())
            {
                var pair = indexEnumerator.Current;
                if (pair.Value.SegmentId == segmentId)
                {
                    list.Add((pair.Key, pair.Value));
                }
            }

            return list;
        }

        /// <summary>Builds an AlreadyExists publish result for an existing locator.</summary>
        /// <param name="entry">Existing index entry.</param>
        /// <returns>AlreadyExists with locator and payload length.</returns>
        private static HotArticlePublishResult AlreadyExists(SegmentIndexEntry entry) =>
            new(
                HotArticlePublishStatus.AlreadyExists,
                SegmentPathLayout.FormatLocator(entry.SegmentId, entry.RecordOffset, entry.PayloadLength),
                entry.PayloadLength,
                null);
    }
}
