using System.Diagnostics;
using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Validation;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Nntp.Framing;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Per-session bounded TAKETHIS window: one RX owner frames articles, then detached slots
    /// publish into the hot store and emit ordered <c>239</c>/<c>439</c> responses.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Architectural mirror of Transit <c>TakeThisPipeline</c> adapted to Storage's opaque wire
    /// contract and <see cref="IHotArticleStore"/>. The session RX task is the only consumer of
    /// <see cref="IStorageListenerTransport.Input"/>. Depth matches Transit's CHECK/TAKETHIS window
    /// (<see cref="Depth"/>). Aggregate in-flight stuffed payload is bounded by
    /// <see cref="MaxInFlightPayloadBytes"/> (one 512 MiB segment).
    /// </para>
    /// <para>
    /// Framed body octets are <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/>: NNTP
    /// wire-stuffed article bytes with the multiline terminator omitted. Storage does not destuff,
    /// restuff, or parse article headers aside from the Path hop below.
    /// </para>
    /// <para>
    /// RFC 4644 §2.5: responses carry the command Message-ID. RFC 3977 §3.5: commands are processed
    /// in send order, so status lines are emitted in command order even when publication completes
    /// out of order. Responses are correlated by Message-ID; ordering is not invented beyond the RFCs.
    /// </para>
    /// <para>
    /// Settlement: every admitted article receives exactly one terminal outcome — <c>239</c>,
    /// <c>439</c>, or connection termination when a status line cannot safely be written.
    /// <c>239</c> means the article is appended and indexed in the hot-store RAM published index
    /// (including <see cref="HotArticlePublishStatus.AlreadyExists"/>); sealed-segment
    /// <c>.hsg</c> durability is a later background dump and is not required for <c>239</c>.
    /// Unexpected
    /// <see cref="IHotArticleStore.PublishAsync(HashedMessageId, ReadOnlyMemory{byte}, CancellationToken)"/>
    /// exceptions (including dump-fault throws) settle as <c>439</c>. A status is written at most once
    /// per slot; emission failure fail-closes the output pipe rather than abandoning the peer.
    /// </para>
    /// <para>
    /// Before publication, <see cref="StorageIngressPathTransformer"/> applies a Traverse Path hop
    /// using the session StorageService FQDN (<c>cache{ServerId}.{DnsSuffix}</c>). Article identity
    /// remains the command-line Message-ID hashed with BLAKE3-256
    /// (<see cref="HashedMessageId.FromMessageId"/>); Path edits do not re-hash identity and do not
    /// compare or rewrite a Message-ID header inside the body.
    /// </para>
    /// </remarks>
    internal sealed class StorageTakeThisPipeline : IAsyncDisposable
    {
        /// <summary>Outstanding TAKETHIS executions per session. Architectural constant; not configurable.</summary>
        public const int Depth = 16;

        /// <summary>
        /// Aggregate stuffed payload retained across occupied slots. Matches default segment capacity.
        /// </summary>
        public const long MaxInFlightPayloadBytes = MemoryDumpSegmentOptions.DefaultSegmentCapacityBytes;

        /// <summary>Absolute destuffed article ceiling accepted by Storage TAKETHIS.</summary>
        public const int AbsoluteMaxArticleBytes = 10 * 1024 * 1024;

        /// <summary>
        /// Safety ceiling for a single owned stuffed article buffer: the 10 MiB destuffed ceiling plus
        /// worst-case dot-stuffing, kept below the owned-buffer capacity so a Path hop still fits.
        /// </summary>
        public const int MaxStuffedArticleBytes = StorageIngestMemoryBudget.MaxReservedBufferBytes - PathHopAllowanceBytes;

        /// <summary>Headroom reserved for a Storage Path hop after framing.</summary>
        private const int PathHopAllowanceBytes = 2048;

        /// <summary>Pre-encoded <c>239 </c> status prefix for accepted TAKETHIS settlement.</summary>
        private static readonly byte[] TakeThisAcceptedPrefix = "239 "u8.ToArray();

        /// <summary>Pre-encoded <c>439 </c> status prefix for rejected TAKETHIS settlement.</summary>
        private static readonly byte[] TakeThisRejectedPrefix = "439 "u8.ToArray();

        /// <summary>Pre-encoded CRLF terminator appended to composed status lines.</summary>
        private static readonly byte[] CrLf = "\r\n"u8.ToArray();

        /// <summary>Session transport; this pipeline is not the sole owner of <see cref="IStorageListenerTransport.Input"/>.</summary>
        private readonly IStorageListenerTransport _transport;

        /// <summary>Shared response writer that serializes status lines onto the connection.</summary>
        private readonly StorageNntpResponseWriter _response;

        /// <summary>Hot-tier store that indexes and retains framed stuffed payloads.</summary>
        private readonly IHotArticleStore _hotStore;

        /// <summary>Listener timeouts that bound article receive while framing on RX.</summary>
        private readonly StorageServerListenerRuntimeOptions _listener;

        /// <summary>Pipeline diagnostic logger (no Message-IDs or article payloads).</summary>
        private readonly ILogger _logger;

        /// <summary>ASCII StorageService FQDN bytes used as the Traverse Path hop identity.</summary>
        private readonly byte[] _pathIdentity;

        /// <summary>Circular window of occupied TAKETHIS slots; null entries are free.</summary>
        private readonly Slot?[] _slots = new Slot?[Depth];

        /// <summary>Protects slot ring, in-flight byte accounting, and progress signalling.</summary>
        private readonly Lock _gate = new();

        /// <summary>Serializes ordered status emission so only one emit loop runs at a time.</summary>
        private readonly SemaphoreSlim _emitGate = new(1, 1);

        /// <summary>Cancels in-flight receive/publish work when the pipeline is disposed or fail-closed.</summary>
        private readonly CancellationTokenSource _lifetimeCts = new();

        /// <summary>Index of the oldest occupied slot (command-order head).</summary>
        private int _head;

        /// <summary>Number of currently occupied slots.</summary>
        private int _count;

        /// <summary>High-water mark of occupied slots for this session.</summary>
        private int _peakOccupied;

        /// <summary>Aggregate stuffed payload octets retained across occupied slots.</summary>
        private long _inFlightBytes;

        /// <summary>High-water mark of aggregate in-flight stuffed octets.</summary>
        private long _peakInFlightBytes;

        /// <summary>1 after <see cref="DisposeAsync"/> has begun shutting the pipeline down.</summary>
        private int _shutDown;

        /// <summary>1 after settlement could not write a status and the connection was fail-closed.</summary>
        private int _connectionFailed;

        /// <summary>Count of detached completion tasks still running.</summary>
        private int _inFlightCompletions;

        /// <summary>Concurrent article pipe reads on the RX stack (must remain ≤ 1).</summary>
        private int _activeArticleReads;

        /// <summary>Peak concurrent article-receive count observed on this session.</summary>
        private int _maxActiveArticleReads;

        /// <summary>Concurrent hot-store publishes running for this session.</summary>
        private int _activePublishes;

        /// <summary>Peak concurrent publish count observed on this session.</summary>
        private int _maxActivePublishes;

        /// <summary>Stopwatch ticks spent waiting for slot or byte-budget capacity.</summary>
        private long _backpressureWaitTicks;

        /// <summary>Signalled whenever slot occupancy, readiness, or cancellation progresses.</summary>
        private TaskCompletionSource _progress = NewProgress();

        /// <summary>Shared receive-buffer budget, with this session's read-progress timer suspended while waiting.</summary>
        private readonly PipelineIngestBudget _ingestBudget;

        /// <summary>Configured destuffed article ceiling for this pipeline.</summary>
        private readonly int _maxArticleBytes;

        /// <summary>
        /// Initializes the per-session TAKETHIS pipeline.
        /// </summary>
        /// <param name="transport">Session duplex pipes; RX framing uses <see cref="IStorageListenerTransport.Input"/>.</param>
        /// <param name="response">Connection response writer shared with ARTICLE.</param>
        /// <param name="hotStore">Publish target for framed <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> payloads.</param>
        /// <param name="listener">Article-receive timeout configuration.</param>
        /// <param name="logger">Pipeline logger.</param>
        /// <param name="pathIdentity">StorageService FQDN used for the ingress Path hop.</param>
        /// <param name="ingestBudget">Optional receive-buffer budget. Defaults to the process-wide budget.</param>
        public StorageTakeThisPipeline(
            IStorageListenerTransport transport,
            StorageNntpResponseWriter response,
            IHotArticleStore hotStore,
            StorageServerListenerRuntimeOptions listener,
            ILogger logger,
            string pathIdentity,
            StorageIngestMemoryBudget? ingestBudget = null)
        {
            ArgumentNullException.ThrowIfNull(transport);
            ArgumentNullException.ThrowIfNull(response);
            ArgumentNullException.ThrowIfNull(hotStore);
            ArgumentNullException.ThrowIfNull(listener);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentException.ThrowIfNullOrWhiteSpace(pathIdentity);
            _transport = transport;
            _response = response;
            _hotStore = hotStore;
            _listener = listener;
            _logger = logger;
            _pathIdentity = Encoding.ASCII.GetBytes(pathIdentity.Trim());
            _ingestBudget = new PipelineIngestBudget(this, ingestBudget ?? StorageIngestMemoryBudget.Shared);
            _maxArticleBytes = Math.Clamp(listener.MaxArticleBytes, 1, AbsoluteMaxArticleBytes);
        }

        /// <summary>Gets the number of occupied slots.</summary>
        public int Occupied
        {
            get
            {
                lock (_gate)
                {
                    return _count;
                }
            }
        }

        /// <summary>Gets whether the window cannot accept another TAKETHIS without waiting.</summary>
        public bool IsFull => Occupied >= Depth;

        /// <summary>Gets the peak occupied slot count observed on this session.</summary>
        public int PeakOccupied => Volatile.Read(ref _peakOccupied);

        /// <summary>Gets aggregate stuffed bytes retained across occupied slots.</summary>
        public long InFlightPayloadBytes
        {
            get
            {
                lock (_gate)
                {
                    return _inFlightBytes;
                }
            }
        }

        /// <summary>Gets the peak aggregate in-flight stuffed bytes.</summary>
        public long PeakInFlightPayloadBytes => Volatile.Read(ref _peakInFlightBytes);

        /// <summary>Gets total ticks spent waiting for slot or byte-budget capacity.</summary>
        public long BackpressureWaitTicks => Volatile.Read(ref _backpressureWaitTicks);

        /// <summary>Gets how many article pipe reads are on this session's RX stack (must stay ≤ 1).</summary>
        internal int ActiveArticleReads => Volatile.Read(ref _activeArticleReads);

        /// <summary>Gets the peak concurrent article-receive count observed on this session.</summary>
        internal int MaxActiveArticleReads => Volatile.Read(ref _maxActiveArticleReads);

        /// <summary>Gets how many hot-store publishes are running on this session.</summary>
        internal int ActivePublishes => Volatile.Read(ref _activePublishes);

        /// <summary>Gets the peak concurrent publish count observed on this session.</summary>
        internal int MaxActivePublishes => Volatile.Read(ref _maxActivePublishes);

        /// <summary>Test-only: set immediately before the article pipe read is awaited.</summary>
        internal Action? AfterReceiveStarted { get; set; }

        /// <summary>Test-only: set after the article pipe read returns.</summary>
        internal Action? AfterReceiveCompleted { get; set; }

        /// <summary>
        /// Test-only: when set, awaited after <see cref="AfterReceiveStarted"/> and before the article read.
        /// </summary>
        internal Task? HoldReceive { get; set; }

        /// <summary>
        /// Test-only: invoked after the owned article is stored on the slot and before admission returns.
        /// </summary>
        internal Action<ReadOnlyMemory<byte>>? AfterArticleDetached { get; set; }

        /// <summary>
        /// Test-only: awaited on a slot after framing and before hot-store publish.
        /// </summary>
        internal Func<ReadOnlyMemory<byte>, Task>? HoldPublish { get; set; }

        /// <summary>
        /// Test-only: awaited after response composition and before the response writer accepts the line.
        /// </summary>
        internal Func<ValueTask>? BeforeEnqueueProbe { get; set; }

        /// <summary>
        /// Test-only: awaited after a terminal status line has been written successfully and before the slot is released.
        /// </summary>
        internal Func<ValueTask>? AfterStatusWrittenProbe { get; set; }

        /// <summary>
        /// Test-only override for the aggregate in-flight stuffed-byte limit used by
        /// <see cref="WaitForCapacityAsync"/> and <see cref="WaitForByteBudgetAsync"/>.
        /// When ≤ 0, <see cref="MaxInFlightPayloadBytes"/> applies (production default).
        /// </summary>
        internal long TestMaxInFlightPayloadBytesOverride { get; set; }

        /// <summary>Gets whether the pipeline has fail-closed the connection due to settlement failure.</summary>
        internal bool ConnectionFailed => Volatile.Read(ref _connectionFailed) == 1;

        /// <summary>
        /// Effective aggregate in-flight byte limit; honors
        /// <see cref="TestMaxInFlightPayloadBytesOverride"/> when positive.
        /// </summary>
        private long EffectiveMaxInFlightPayloadBytes =>
            TestMaxInFlightPayloadBytesOverride > 0
                ? TestMaxInFlightPayloadBytesOverride
                : MaxInFlightPayloadBytes;

        /// <summary>
        /// Forwards receive-buffer admission to the shared budget and suspends read-progress timing while waiting.
        /// </summary>
        private sealed class PipelineIngestBudget : INntpArticleBufferReservation
        {
            private readonly StorageTakeThisPipeline _pipeline;
            private readonly StorageIngestMemoryBudget _budget;

            internal PipelineIngestBudget(StorageTakeThisPipeline pipeline, StorageIngestMemoryBudget budget)
            {
                _pipeline = pipeline;
                _budget = budget;
            }

            public INntpArticleBufferLease CreateLease() => new PipelineLease(_pipeline, _budget.CreateLease());
        }

        /// <summary>Per-receive lease that treats budget waits as backpressure rather than peer inactivity.</summary>
        private sealed class PipelineLease : INntpArticleBufferLease
        {
            private readonly StorageTakeThisPipeline _pipeline;
            private readonly INntpArticleBufferLease _lease;

            internal PipelineLease(StorageTakeThisPipeline pipeline, INntpArticleBufferLease lease)
            {
                _pipeline = pipeline;
                _lease = lease;
            }

            public async ValueTask ReserveAsync(int bytes, CancellationToken cancellationToken)
            {
                var pending = _lease.ReserveAsync(bytes, cancellationToken);
                if (pending.IsCompletedSuccessfully)
                {
                    return;
                }

                var waitStart = Stopwatch.GetTimestamp();
                _pipeline._transport.SetReadProgressSuspended(true);
                try
                {
                    await pending.ConfigureAwait(false);
                }
                finally
                {
                    _pipeline._transport.SetReadProgressSuspended(false);
                    Interlocked.Add(ref _pipeline._backpressureWaitTicks, Stopwatch.GetTimestamp() - waitStart);
                }
            }

            public void EndReceive() => _lease.EndReceive();

            public void Release(int bytes) => _lease.Release(bytes);

        }

        /// <summary>
        /// Waits until a slot is free and aggregate in-flight bytes leave headroom for another transfer.
        /// The caller must not read RX while this is pending.
        /// </summary>
        /// <param name="cancellationToken">Cancels the capacity wait.</param>
        public async ValueTask WaitForCapacityAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                Task wait;
                lock (_gate)
                {
                    ThrowIfShutDown();
                    // Require a free slot and at least one byte of budget headroom so a zero-length
                    // empty article can still be admitted; large articles wait again after framing.
                    if (_count < Depth && _inFlightBytes < EffectiveMaxInFlightPayloadBytes)
                    {
                        return;
                    }

                    wait = _progress.Task;
                }

                var waitStart = Stopwatch.GetTimestamp();
                _transport.SetReadProgressSuspended(true);
                try
                {
                    await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    _transport.SetReadProgressSuspended(false);
                    Interlocked.Add(ref _backpressureWaitTicks, Stopwatch.GetTimestamp() - waitStart);
                }
            }
        }

        /// <summary>
        /// Frames the TAKETHIS article on the RX task, attaches the owned buffer to a slot, and returns.
        /// Does not wait for hot-store publication or the status line after the article is detached.
        /// </summary>
        /// <param name="messageId">
        /// Command-line Message-ID octets (trusted identity; BLAKE3-hashed for the store key).
        /// </param>
        /// <param name="cancellationToken">Cancels framing or pipeline lifetime.</param>
        public async ValueTask AdmitAsync(ReadOnlyMemory<byte> messageId, CancellationToken cancellationToken)
        {
            ThrowIfShutDown();
            var ownedId = messageId.ToArray();
            var hashed = HashedMessageId.FromMessageId(ownedId);
            var started = Stopwatch.GetTimestamp();

            Slot slot;
            lock (_gate)
            {
                ThrowIfShutDown();
                if (_count >= Depth)
                {
                    throw new InvalidOperationException("TAKETHIS pipeline accepted a command without a free slot.");
                }

                slot = new Slot
                {
                    MessageId = ownedId,
                    HashedId = hashed,
                    StartedTimestamp = started,
                    Index = (_head + _count) % Depth,
                    // Captured so the in-flight gauge is decremented on the same instance that was incremented
                    // even if ambient metrics are installed or removed while the slot is occupied.
                    Metrics = StoragePrometheusMetrics.Current,
                };
                _slots[slot.Index] = slot;
                _count++;
                if (_count > _peakOccupied)
                {
                    _peakOccupied = _count;
                }
            }

            // Pairs with the decrement and terminal outcome recorded once in ReleaseHeadNoLock.
            TryMetrics(slot.Metrics, static m =>
            {
                m.RecordTakeThisReceived();
                m.AdjustTakeThisInFlight(1);
            });

            AfterReceiveStarted?.Invoke();
            var reads = Interlocked.Increment(ref _activeArticleReads);
            ObservePeak(ref _maxActiveArticleReads, reads);

            try
            {
                if (HoldReceive is { } holdReceive)
                {
                    await holdReceive.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                using var articleCts = CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken,
                    _lifetimeCts.Token);
                articleCts.CancelAfter(_listener.ArticleReceiveTimeout);

                NntpStuffedArticleOwnedReadResult read;
                try
                {
                    read = await NntpStuffedArticleOwnedPipeReader
                        .ReadAsync(_transport.Input, MaxStuffedArticleBytes, _maxArticleBytes, _ingestBudget, articleCts.Token)
                        .ConfigureAwait(false);
                    lock (_gate)
                    {
                        if (IsPresentNoLock(slot))
                        {
                            slot.ReservedBytes = read.ReservedBytes;
                            slot.BudgetLease = read.Lease;
                        }
                        else if (read.Lease is not null)
                        {
                            read.Lease.Release(read.ReservedBytes);
                        }
                    }
                }
                catch (OperationCanceledException) when (
                    articleCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested
                    && !_lifetimeCts.IsCancellationRequested)
                {
                    Interlocked.Decrement(ref _activeArticleReads);
                    AfterReceiveCompleted?.Invoke();
                    CancelAndRelease(slot);
                    throw new TimeoutException(
                        $"NNTP TAKETHIS article receive exceeded overall timeout of {_listener.ArticleReceiveTimeout}.");
                }
                catch (OperationCanceledException) when (
                    cancellationToken.IsCancellationRequested || _lifetimeCts.IsCancellationRequested)
                {
                    Interlocked.Decrement(ref _activeArticleReads);
                    AfterReceiveCompleted?.Invoke();
                    CancelAndRelease(slot);
                    return;
                }

                Interlocked.Decrement(ref _activeArticleReads);
                AfterReceiveCompleted?.Invoke();

                if (read.Status == NntpStuffedArticleOwnedPipeReader.Status.Incomplete)
                {
                    CancelAndRelease(slot);
                    throw new EndOfStreamException("NNTP TAKETHIS ended before multiline terminator.");
                }

                if (read.Status == NntpStuffedArticleOwnedPipeReader.Status.TooLarge)
                {
                    lock (_gate)
                    {
                        if (!IsPresentNoLock(slot))
                        {
                            return;
                        }

                        slot.Payload = ReadOnlyMemory<byte>.Empty;
                        slot.ArticleReady = true;
                        slot.RejectWithoutPublish = true;
                        SignalProgressNoLock();
                    }

                    _ = CompleteWhenAsync(slot, cancellationToken);
                    return;
                }

                await WaitForByteBudgetAsync(read.Payload.Length, cancellationToken).ConfigureAwait(false);

                lock (_gate)
                {
                    if (!IsPresentNoLock(slot))
                    {
                        return;
                    }

                    slot.Payload = read.Payload;
                    slot.ArticleReady = true;
                    _inFlightBytes += read.Payload.Length;
                    if (_inFlightBytes > _peakInFlightBytes)
                    {
                        _peakInFlightBytes = _inFlightBytes;
                    }

                    SignalProgressNoLock();
                }

                var payloadLength = read.Payload.Length;
                TryMetrics(slot.Metrics, m => m.ObserveTakeThisPayloadBytes(payloadLength));
                AfterArticleDetached?.Invoke(read.Payload);
                _ = CompleteWhenAsync(slot, cancellationToken);
            }
            catch (OperationCanceledException) when (
                cancellationToken.IsCancellationRequested || _lifetimeCts.IsCancellationRequested)
            {
                CancelAndRelease(slot);
            }
            catch
            {
                CancelAndRelease(slot);
                throw;
            }
        }

        /// <summary>Waits until every slot has emitted its status line (or been cancelled).</summary>
        /// <param name="cancellationToken">Cancels the drain wait.</param>
        public async ValueTask DrainAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                Task wait;
                lock (_gate)
                {
                    if (_count == 0)
                    {
                        return;
                    }

                    wait = _progress.Task;
                }

                await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Abandons every occupied slot that has not yet emitted a TAKETHIS status, without writing
        /// <c>239</c>/<c>439</c>. Used when shutdown cannot wait for outstanding articles: the session
        /// may then emit a connection-level <c>400</c> (RFC 4644 §2.5.2) or force-close.
        /// </summary>
        /// <remarks>
        /// Slots that already set <see cref="Slot.ResponseEmitted"/> are left for the emit path to
        /// release so wire order of completed statuses is preserved. Does not dispose the pipeline.
        /// </remarks>
        public void AbandonOutstandingForShutdown()
        {
            lock (_gate)
            {
                for (var i = 0; i < Depth; i++)
                {
                    if (_slots[i] is { ResponseEmitted: false } slot)
                    {
                        slot.Cancelled = true;
                    }
                }

                ReleaseCancelledPrefixNoLock();
                SignalProgressNoLock();
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _shutDown, 1) == 1)
            {
                return;
            }

            try
            {
                await _lifetimeCts.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                // Lifetime already disposed.
            }

            lock (_gate)
            {
                for (var i = 0; i < Depth; i++)
                {
                    if (_slots[i] is { } slot)
                    {
                        slot.Cancelled = true;
                    }
                }

                ReleaseCancelledPrefixNoLock();
                SignalProgressNoLock();
            }

            try
            {
                while (true)
                {
                    Task wait;
                    lock (_gate)
                    {
                        if (_count == 0)
                        {
                            break;
                        }

                        wait = _progress.Task;
                    }

                    await wait.ConfigureAwait(false);
                }
            }
            finally
            {
                VectorNNTPD.Common.Core.DisposalHelpers.Release(_lifetimeCts);
                VectorNNTPD.Common.Core.DisposalHelpers.Release(_emitGate);
            }
        }

        /// <summary>
        /// Waits until aggregate in-flight stuffed octets plus <paramref name="payloadBytes"/> fit
        /// under <see cref="EffectiveMaxInFlightPayloadBytes"/>. Suspends read-progress timing while waiting.
        /// </summary>
        /// <param name="payloadBytes">Newly framed article length about to be retained on a slot.</param>
        /// <param name="cancellationToken">Cancels the budget wait.</param>
        private async ValueTask WaitForByteBudgetAsync(int payloadBytes, CancellationToken cancellationToken)
        {
            while (true)
            {
                Task wait;
                lock (_gate)
                {
                    ThrowIfShutDown();
                    if (_inFlightBytes + payloadBytes <= EffectiveMaxInFlightPayloadBytes)
                    {
                        return;
                    }

                    wait = _progress.Task;
                }

                var waitStart = Stopwatch.GetTimestamp();
                _transport.SetReadProgressSuspended(true);
                try
                {
                    await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    _transport.SetReadProgressSuspended(false);
                    Interlocked.Add(ref _backpressureWaitTicks, Stopwatch.GetTimestamp() - waitStart);
                }
            }
        }

        /// <summary>
        /// Detached completion worker: applies the Path hop, publishes into the hot store, marks the
        /// slot processed, and triggers command-ordered <c>239</c>/<c>439</c> emission when the head is ready.
        /// </summary>
        /// <param name="slot">Admitted slot whose article buffer is already detached from RX.</param>
        /// <param name="cancellationToken">Session cancellation linked with pipeline lifetime.</param>
        private async Task CompleteWhenAsync(Slot slot, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _inFlightCompletions);
            try
            {
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

                if (Volatile.Read(ref _connectionFailed) == 1)
                {
                    CancelAndRelease(slot);
                    return;
                }

                HotArticlePublishResult publishResult;
                if (slot.RejectWithoutPublish || !_hotStore.IsReady)
                {
                    publishResult = new HotArticlePublishResult(
                        HotArticlePublishStatus.Unavailable,
                        null,
                        0,
                        slot.RejectWithoutPublish ? "article-too-large" : "hot-store-unavailable");
                }
                else if (!TryApplyIngressPathHop(slot))
                {
                    publishResult = new HotArticlePublishResult(
                        HotArticlePublishStatus.Failed,
                        null,
                        0,
                        "path-transform-failed");
                }
                else
                {
                    var publishes = Interlocked.Increment(ref _activePublishes);
                    ObservePeak(ref _maxActivePublishes, publishes);
                    try
                    {
                        if (HoldPublish is { } holdPublish)
                        {
                            await holdPublish(slot.Payload).ConfigureAwait(false);
                        }

                        using var publishCts = CancellationTokenSource.CreateLinkedTokenSource(
                            cancellationToken,
                            _lifetimeCts.Token);
                        publishResult = await _hotStore
                            .PublishAsync(slot.HashedId, slot.Payload, publishCts.Token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (
                        cancellationToken.IsCancellationRequested || _lifetimeCts.IsCancellationRequested)
                    {
                        CancelAndRelease(slot);
                        return;
                    }
                    // codeql[cs/catch-of-all-exceptions] Unexpected publish faults (including dump latch) must settle 439, not abandon the slot.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        StorageTakeThisPipelineLogMessages.PublishThrewSettlingRejected(
                            _logger,
                            ex,
                            ex.GetType().Name);
                        publishResult = new HotArticlePublishResult(
                            HotArticlePublishStatus.Failed,
                            null,
                            0,
                            ex.GetType().Name);
                    }
                    finally
                    {
                        Interlocked.Decrement(ref _activePublishes);
                    }
                }

                if (publishResult.Status == HotArticlePublishStatus.Published)
                {
                    TryMetrics(slot.Metrics, static m => m.RecordArticleRamAccepted());
                }

                if (Volatile.Read(ref _shutDown) == 1
                    || Volatile.Read(ref _connectionFailed) == 1
                    || cancellationToken.IsCancellationRequested
                    || _lifetimeCts.IsCancellationRequested)
                {
                    CancelAndRelease(slot);
                    return;
                }

                var accepted = publishResult.Status is HotArticlePublishStatus.Published
                    or HotArticlePublishStatus.AlreadyExists;
                if (accepted)
                {
                    HotArticleDatastoreLogMessages.ArticlePublished(
                        _logger,
                        publishResult.ByteCount,
                        publishResult.Status.ToString());
                }

                var emit = false;
                lock (_gate)
                {
                    if (!IsPresentNoLock(slot))
                    {
                        return;
                    }

                    if (Volatile.Read(ref _shutDown) == 1
                        || Volatile.Read(ref _connectionFailed) == 1
                        || slot.Cancelled)
                    {
                        slot.Cancelled = true;
                        ReleaseCancelledPrefixNoLock();
                        SignalProgressNoLock();
                        return;
                    }

                    slot.Processed = true;
                    slot.Accepted = accepted;
                    slot.Outcome = MapOutcome(publishResult.Status);
                    emit = HeadIsReadyNoLock();
                    SignalProgressNoLock();
                }

                if (emit)
                {
                    try
                    {
                        await EmitReadySerializedAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (
                        cancellationToken.IsCancellationRequested
                        || Volatile.Read(ref _shutDown) == 1
                        || _lifetimeCts.IsCancellationRequested)
                    {
                        CancelAndRelease(slot);
                    }
                    // codeql[cs/catch-of-all-exceptions] A status that cannot be written must fail-close; never leave the peer waiting.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        await FailConnectionAsync(ex).ConfigureAwait(false);
                    }
                }
            }
            // codeql[cs/catch-of-all-exceptions] Settlement must not abandon an admitted slot on a live connection.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                await SettleUnexpectedFaultAsync(slot, ex, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref _inFlightCompletions);
            }
        }

        /// <summary>
        /// Applies the Storage FQDN Path hop to <paramref name="slot"/>'s stuffed payload before publish.
        /// Updates in-flight byte accounting when the payload grows or shrinks.
        /// </summary>
        /// <returns><see langword="false"/> when Path transformation failed closed.</returns>
        private bool TryApplyIngressPathHop(Slot slot)
        {
            var transform = StorageIngressPathTransformer.TryApply(slot.Payload, _pathIdentity);
            if (transform.Status == StorageIngressPathTransformStatus.Failed)
            {
                return false;
            }

            if (transform.Status == StorageIngressPathTransformStatus.Transformed
                && transform.TransformedPayload is { } rewritten)
            {
                lock (_gate)
                {
                    if (!IsPresentNoLock(slot) || slot.Cancelled)
                    {
                        return false;
                    }

                    var delta = rewritten.LongLength - slot.Payload.Length;
                    _inFlightBytes += delta;
                    if (_inFlightBytes > _peakInFlightBytes)
                    {
                        _peakInFlightBytes = _inFlightBytes;
                    }

                    slot.Payload = rewritten;
                }
            }

            return true;
        }

        /// <summary>
        /// Maps an unexpected completion-path fault to a rejected TAKETHIS when a status can still be
        /// written; otherwise releases the slot without a second status line.
        /// </summary>
        /// <param name="slot">Slot that faulted after admission.</param>
        /// <param name="ex">Unexpected fault (logged only when emission also fails).</param>
        /// <param name="cancellationToken">Session cancellation.</param>
        private async Task SettleUnexpectedFaultAsync(
            Slot slot,
            Exception ex,
            CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _connectionFailed) == 1
                || Volatile.Read(ref _shutDown) == 1
                || cancellationToken.IsCancellationRequested
                || _lifetimeCts.IsCancellationRequested)
            {
                CancelAndRelease(slot);
                return;
            }

            var emit = false;
            var alreadyEmitted = false;
            lock (_gate)
            {
                if (!IsPresentNoLock(slot))
                {
                    return;
                }

                if (slot.ResponseEmitted)
                {
                    // Terminal status already on the wire; release without a second status line.
                    alreadyEmitted = true;
                    slot.Cancelled = true;
                    ReleaseCancelledPrefixNoLock();
                    SignalProgressNoLock();
                }
                else
                {
                    // Map unexpected settlement faults to a rejected TAKETHIS when a status can still be written.
                    slot.Processed = true;
                    slot.Accepted = false;
                    slot.Outcome = StoragePrometheusOutcomes.TakeThis.Failed;
                    emit = HeadIsReadyNoLock();
                    SignalProgressNoLock();
                }
            }

            if (alreadyEmitted)
            {
                return;
            }

            if (!emit)
            {
                // Earlier slots still block the head; they will emit this rejected slot in command order.
                return;
            }

            try
            {
                await EmitReadySerializedAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (
                cancellationToken.IsCancellationRequested
                || Volatile.Read(ref _shutDown) == 1
                || _lifetimeCts.IsCancellationRequested)
            {
                CancelAndRelease(slot);
            }
            // codeql[cs/catch-of-all-exceptions] Emission failure after settlement fault fail-closes the connection.
            catch (Exception emitEx) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(emitEx))
            {
                StorageTakeThisPipelineLogMessages.SettlementFaultClosingConnection(
                    _logger,
                    ex,
                    ex.GetType().Name);
                await FailConnectionAsync(emitEx).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Emits terminal status lines for every contiguous ready head slot under <see cref="_emitGate"/>.
        /// Writes at most one <c>239</c>/<c>439</c> per slot (<see cref="Slot.ResponseEmitted"/>).
        /// </summary>
        /// <param name="cancellationToken">Cancels emission; linked with pipeline lifetime.</param>
        private async ValueTask EmitReadySerializedAsync(CancellationToken cancellationToken)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetimeCts.Token);
            var token = linked.Token;
            await _emitGate.WaitAsync(token).ConfigureAwait(false);
            try
            {
                while (true)
                {
                    if (Volatile.Read(ref _connectionFailed) == 1)
                    {
                        return;
                    }

                    Slot? slot;
                    lock (_gate)
                    {
                        if (!HeadIsReadyNoLock())
                        {
                            return;
                        }

                        slot = _slots[_head];
                    }

                    if (slot is null)
                    {
                        return;
                    }

                    if (slot.ResponseEmitted)
                    {
                        // Exactly-once: status already written; release without rewriting.
                        lock (_gate)
                        {
                            if (ReferenceEquals(_slots[_head], slot))
                            {
                                ReleaseHeadNoLock();
                                SignalProgressNoLock();
                            }

                            if (!HeadIsReadyNoLock())
                            {
                                return;
                            }
                        }

                        continue;
                    }

                    // Shutdown abandonment may cancel a slot after it became ready; never write 239/439.
                    if (slot.Cancelled)
                    {
                        lock (_gate)
                        {
                            ReleaseCancelledPrefixNoLock();
                            SignalProgressNoLock();
                            if (!HeadIsReadyNoLock())
                            {
                                return;
                            }
                        }

                        continue;
                    }

                    if (BeforeEnqueueProbe is { } beforeEnqueue)
                    {
                        await beforeEnqueue().ConfigureAwait(false);
                    }

                    // Re-check after probe awaits: shutdown may have abandoned this slot.
                    lock (_gate)
                    {
                        if (slot.Cancelled)
                        {
                            ReleaseCancelledPrefixNoLock();
                            SignalProgressNoLock();
                            if (!HeadIsReadyNoLock())
                            {
                                return;
                            }

                            continue;
                        }
                    }

                    var prefix = slot.Accepted ? TakeThisAcceptedPrefix : TakeThisRejectedPrefix;
                    var line = ComposeStatusLine(prefix, slot.MessageId);
                    await _response.WriteLineAsync(line, token).ConfigureAwait(false);
                    slot.ResponseEmitted = true;

                    if (AfterStatusWrittenProbe is { } afterWritten)
                    {
                        await afterWritten().ConfigureAwait(false);
                    }

                    lock (_gate)
                    {
                        if (ReferenceEquals(_slots[_head], slot))
                        {
                            ReleaseHeadNoLock();
                            SignalProgressNoLock();
                        }

                        if (!HeadIsReadyNoLock())
                        {
                            return;
                        }
                    }
                }
            }
            finally
            {
                _emitGate.Release();
            }
        }

        /// <summary>
        /// Fail-closes the NNTP connection so the peer is not left waiting for a TAKETHIS status.
        /// Completes the output pipe (peer EOF), wakes a blocked command read, and cancels outstanding slots.
        /// </summary>
        /// <param name="cause">Emission or settlement fault that made a safe status line impossible.</param>
        private async Task FailConnectionAsync(Exception cause)
        {
            if (Interlocked.Exchange(ref _connectionFailed, 1) == 1)
            {
                CancelAllSlots();
                return;
            }

            StorageTakeThisPipelineLogMessages.ResponseEmissionFailedClosingConnection(
                _logger,
                cause,
                cause.GetType().Name);

            try
            {
                await _lifetimeCts.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                // Lifetime already disposed during session teardown.
            }

            CancelAllSlots();

            try
            {
                // Wake a session blocked in ReadAsync so RunAsync can observe ConnectionFailed / disconnect.
                _transport.Input.CancelPendingRead();
            }
            // codeql[cs/catch-of-all-exceptions] Best-effort wake; reader may already be completed.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Input may already be completed during teardown.
            }

            try
            {
                // Peer-visible close: complete the response pipe without an exception payload so the
                // client observes EOF rather than a faulted read, and without disposing the reader.
                await _transport.Output.CompleteAsync().ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Best-effort abort; peer may already be gone.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Output may already be completed by the session writer dispose path.
            }
        }

        /// <summary>Marks every occupied slot cancelled and releases a cancelled prefix from the head.</summary>
        private void CancelAllSlots()
        {
            lock (_gate)
            {
                for (var i = 0; i < Depth; i++)
                {
                    if (_slots[i] is { } occupied)
                    {
                        occupied.Cancelled = true;
                    }
                }

                ReleaseCancelledPrefixNoLock();
                SignalProgressNoLock();
            }
        }

        /// <summary>Marks <paramref name="slot"/> cancelled and releases cancelled head slots.</summary>
        /// <param name="slot">Slot to abandon without writing a TAKETHIS status.</param>
        private void CancelAndRelease(Slot slot)
        {
            lock (_gate)
            {
                if (!IsPresentNoLock(slot))
                {
                    return;
                }

                slot.Cancelled = true;
                ReleaseCancelledPrefixNoLock();
                SignalProgressNoLock();
            }
        }

        /// <summary>
        /// Returns whether the command-order head is article-ready, processed, and not cancelled.
        /// Caller must hold <see cref="_gate"/>.
        /// </summary>
        private bool HeadIsReadyNoLock()
        {
            if (_count == 0)
            {
                return false;
            }

            var head = _slots[_head];
            return head is { ArticleReady: true, Processed: true, Cancelled: false };
        }

        /// <summary>
        /// Returns whether <paramref name="slot"/> is still present in the occupied ring.
        /// Caller must hold <see cref="_gate"/>.
        /// </summary>
        /// <param name="slot">Slot reference to locate.</param>
        private bool IsPresentNoLock(Slot slot)
        {
            for (var i = 0; i < _count; i++)
            {
                var index = (_head + i) % Depth;
                if (ReferenceEquals(_slots[index], slot))
                {
                    return true;
                }
            }

            return false;
        }

        /// <summary>
        /// Releases the head slot, subtracts its payload from in-flight accounting, and advances the ring.
        /// Caller must hold <see cref="_gate"/>.
        /// </summary>
        private void ReleaseHeadNoLock()
        {
            var slot = _slots[_head];
            if (slot is null)
            {
                return;
            }

            _inFlightBytes -= slot.Payload.Length;
            if (_inFlightBytes < 0)
            {
                _inFlightBytes = 0;
            }

            if (slot.ReservedBytes > 0)
            {
                slot.BudgetLease?.Release(slot.ReservedBytes);
                slot.ReservedBytes = 0;
                slot.BudgetLease = null;
            }

            slot.Payload = ReadOnlyMemory<byte>.Empty;
            _slots[_head] = null;
            _head = (_head + 1) % Depth;
            _count--;

            // Single exit for every admitted slot: exactly one terminal outcome and one in-flight decrement.
            // A slot released without a written status (cancelled, shutdown, fail-closed) settles as failed.
            var metrics = slot.Metrics;
            var emitted = slot.ResponseEmitted;
            var outcome = slot.Outcome;
            var started = slot.StartedTimestamp;
            TryMetrics(metrics, m =>
            {
                if (emitted)
                {
                    m.ObserveTakeThisDurationSeconds(Stopwatch.GetElapsedTime(started).TotalSeconds);
                    m.RecordTakeThisOutcome(outcome);
                }
                else
                {
                    m.RecordTakeThisOutcome(StoragePrometheusOutcomes.TakeThis.Failed);
                }
            });
            // Always pair the admit +1, even when outcome recording faults.
            TryMetrics(metrics, static m => m.AdjustTakeThisInFlight(-1));
        }

        /// <summary>Runs a metrics side effect without allowing faults into the TAKETHIS pipeline.</summary>
        private static void TryMetrics(IStoragePrometheusMetrics metrics, Action<IStoragePrometheusMetrics> record)
        {
            try
            {
                record(metrics);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Maps a hot-store publish status to the bounded TAKETHIS outcome label.</summary>
        /// <param name="status">Terminal publish status.</param>
        /// <returns>One of <see cref="StoragePrometheusOutcomes.TakeThis"/>.</returns>
        private static string MapOutcome(HotArticlePublishStatus status) => status switch
        {
            HotArticlePublishStatus.Published => StoragePrometheusOutcomes.TakeThis.Accepted,
            HotArticlePublishStatus.AlreadyExists => StoragePrometheusOutcomes.TakeThis.Duplicate,
            HotArticlePublishStatus.TooLarge or HotArticlePublishStatus.Unavailable
                => StoragePrometheusOutcomes.TakeThis.Rejected,
            _ => StoragePrometheusOutcomes.TakeThis.Failed,
        };

        /// <summary>
        /// Releases contiguous cancelled slots from the head so later work can advance.
        /// Caller must hold <see cref="_gate"/>.
        /// </summary>
        private void ReleaseCancelledPrefixNoLock()
        {
            while (_count > 0)
            {
                var head = _slots[_head];
                if (head is not { Cancelled: true })
                {
                    return;
                }

                ReleaseHeadNoLock();
            }
        }

        /// <summary>
        /// Replaces <see cref="_progress"/> and completes the prior waiters.
        /// Caller must hold <see cref="_gate"/>.
        /// </summary>
        private void SignalProgressNoLock()
        {
            var prior = _progress;
            _progress = NewProgress();
            prior.TrySetResult();
        }

        /// <summary>
        /// Throws when the pipeline is disposed or the connection has been fail-closed for settlement.
        /// </summary>
        /// <exception cref="ObjectDisposedException">The pipeline has been shut down.</exception>
        /// <exception cref="IOException">Response settlement fail-closed the connection.</exception>
        private void ThrowIfShutDown()
        {
            if (Volatile.Read(ref _shutDown) == 1)
            {
                throw new ObjectDisposedException(nameof(StorageTakeThisPipeline));
            }

            if (Volatile.Read(ref _connectionFailed) == 1)
            {
                throw new IOException("TAKETHIS response settlement failed; connection closed.");
            }
        }

        /// <summary>Creates an asynchronously completing progress signal.</summary>
        private static TaskCompletionSource NewProgress() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Atomically raises <paramref name="peak"/> when <paramref name="value"/> is larger.</summary>
        /// <param name="peak">Peak counter updated in place.</param>
        /// <param name="value">Newly observed concurrent count.</param>
        private static void ObservePeak(ref int peak, int value)
        {
            var current = Volatile.Read(ref peak);
            while (value > current)
            {
                var observed = Interlocked.CompareExchange(ref peak, value, current);
                if (observed == current)
                {
                    return;
                }

                current = observed;
            }
        }

        /// <summary>
        /// Builds <c>{prefix}{message-id}\r\n</c> for a TAKETHIS status line using the command Message-ID.
        /// </summary>
        /// <param name="prefix">Pre-encoded <c>239 </c> or <c>439 </c>.</param>
        /// <param name="messageId">Command-line Message-ID octets.</param>
        /// <returns>Owned status-line buffer including CRLF.</returns>
        private static byte[] ComposeStatusLine(ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> messageId)
        {
            var length = prefix.Length + messageId.Length + CrLf.Length;
            var buffer = GC.AllocateUninitializedArray<byte>(length);
            prefix.CopyTo(buffer);
            messageId.CopyTo(buffer.AsSpan(prefix.Length));
            CrLf.CopyTo(buffer.AsSpan(prefix.Length + messageId.Length));
            return buffer;
        }

        /// <summary>
        /// One admitted TAKETHIS transfer in the command-ordered window.
        /// </summary>
        private sealed class Slot
        {
            /// <summary>Command-line Message-ID octets echoed on the terminal status line.</summary>
            public required byte[] MessageId { get; init; }

            /// <summary>BLAKE3-256 identity derived from <see cref="MessageId"/> for hot-store publish.</summary>
            public required HashedMessageId HashedId { get; init; }

            /// <summary>Stopwatch timestamp captured when the slot was admitted.</summary>
            public required long StartedTimestamp { get; init; }

            /// <summary>Index into <see cref="_slots"/> for this occupancy.</summary>
            public required int Index { get; init; }

            /// <summary>
            /// Owned stuffed article octets (<see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/>),
            /// possibly rewritten by the Path hop; empty when rejected without publish.
            /// </summary>
            public ReadOnlyMemory<byte> Payload { get; set; }

            /// <summary>Process-wide receive-buffer octets reserved for this slot.</summary>
            public int ReservedBytes { get; set; }

            /// <summary>Lease that owns <see cref="ReservedBytes"/>.</summary>
            public INntpArticleBufferLease? BudgetLease { get; set; }

            /// <summary>Whether framing finished and the payload (or reject-without-publish) is attached.</summary>
            public bool ArticleReady { get; set; }

            /// <summary>Whether publish/reject disposition has been decided for emission.</summary>
            public bool Processed { get; set; }

            /// <summary>Whether settlement should emit <c>239</c> (<see langword="true"/>) or <c>439</c>.</summary>
            public bool Accepted { get; set; }

            /// <summary>Ambient Prometheus metrics captured at admission; used for every update on this slot.</summary>
            public required IStoragePrometheusMetrics Metrics { get; init; }

            /// <summary>Bounded TAKETHIS outcome label recorded when the slot is released; defaults to failed.</summary>
            public string Outcome { get; set; } = StoragePrometheusOutcomes.TakeThis.Failed;

            /// <summary>When set, skip publish and settle <c>439</c> (for example article-too-large).</summary>
            public bool RejectWithoutPublish { get; set; }

            /// <summary>When set, abandon without writing a status and release from the head when possible.</summary>
            public bool Cancelled { get; set; }

            /// <summary>Whether a terminal <c>239</c>/<c>439</c> line was successfully written for this slot.</summary>
            public bool ResponseEmitted { get; set; }
        }
    }
}
