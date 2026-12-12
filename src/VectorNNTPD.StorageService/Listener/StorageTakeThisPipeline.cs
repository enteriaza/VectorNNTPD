using System.Diagnostics;
using System.Text;
using VectorNNTPD.Common.Articles.Validation;
using VectorNNTPD.Common.Nntp.Framing;
using VectorNNTPD.StorageService.Configuration;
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
    /// <see cref="MaxInFlightPayloadBytes"/> (one 256 MiB segment).
    /// </para>
    /// <para>
    /// RFC 4644 §2.5: responses carry the command Message-ID. RFC 3977 §3.5: commands are processed
    /// in send order, so status lines are emitted in command order even when publication completes
    /// out of order. Responses are correlated by Message-ID; ordering is not invented beyond the RFCs.
    /// </para>
    /// <para>
    /// Settlement: every admitted article receives exactly one terminal outcome — <c>239</c>,
    /// <c>439</c>, or connection termination when a status line cannot safely be written. Unexpected
    /// <see cref="IHotArticleStore.PublishAsync(HashedMessageId, ReadOnlyMemory{byte}, CancellationToken)"/>
    /// exceptions (including dump-fault throws) settle as <c>439</c>. A status is written at most once
    /// per slot; emission failure fail-closes the output pipe rather than abandoning the peer.
    /// </para>
    /// <para>
    /// Before publication, <see cref="StorageIngressPathTransformer"/> applies a
    /// <c>ArticlePathMode.Traverse</c> Path hop using the session StorageService FQDN. Message-ID
    /// identity remains the command-line Message-ID / BLAKE3 key; Path edits do not re-hash identity.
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

        /// <summary>
        /// Safety ceiling for a single owned stuffed article buffer (not an NNTP article-size policy).
        /// </summary>
        public const int MaxStuffedArticleBytes = 512 * 1024 * 1024;

        private static readonly byte[] TakeThisAcceptedPrefix = "239 "u8.ToArray();
        private static readonly byte[] TakeThisRejectedPrefix = "439 "u8.ToArray();
        private static readonly byte[] CrLf = "\r\n"u8.ToArray();

        private readonly IStorageListenerTransport _transport;
        private readonly StorageNntpResponseWriter _response;
        private readonly IHotArticleStore _hotStore;
        private readonly StorageServerListenerRuntimeOptions _listener;
        private readonly ILogger _logger;
        private readonly byte[] _pathIdentity;
        private readonly Slot?[] _slots = new Slot?[Depth];
        private readonly Lock _gate = new();
        private readonly SemaphoreSlim _emitGate = new(1, 1);
        private readonly CancellationTokenSource _lifetimeCts = new();
        private int _head;
        private int _count;
        private int _peakOccupied;
        private long _inFlightBytes;
        private long _peakInFlightBytes;
        private int _shutDown;
        private int _connectionFailed;
        private int _inFlightCompletions;
        private int _activeArticleReads;
        private int _maxActiveArticleReads;
        private int _activePublishes;
        private int _maxActivePublishes;
        private long _backpressureWaitTicks;
        private TaskCompletionSource _progress = NewProgress();

        /// <summary>
        /// Initializes the per-session TAKETHIS pipeline.
        /// <paramref name="pathIdentity"/> is the StorageService FQDN used for the ingress Path hop.
        /// </summary>
        public StorageTakeThisPipeline(
            IStorageListenerTransport transport,
            StorageNntpResponseWriter response,
            IHotArticleStore hotStore,
            StorageServerListenerRuntimeOptions listener,
            ILogger logger,
            string pathIdentity)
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

        private long EffectiveMaxInFlightPayloadBytes =>
            TestMaxInFlightPayloadBytesOverride > 0
                ? TestMaxInFlightPayloadBytesOverride
                : MaxInFlightPayloadBytes;

        /// <summary>
        /// Waits until a slot is free and aggregate in-flight bytes leave headroom for another transfer.
        /// The caller must not read RX while this is pending.
        /// </summary>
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
                };
                _slots[slot.Index] = slot;
                _count++;
                if (_count > _peakOccupied)
                {
                    _peakOccupied = _count;
                }
            }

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
                        .ReadAsync(_transport.Input, MaxStuffedArticleBytes, articleCts.Token)
                        .ConfigureAwait(false);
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
                _lifetimeCts.Dispose();
                _emitGate.Dispose();
            }
        }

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
                    catch (Exception ex)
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

                    if (Volatile.Read(ref _shutDown) == 1 || Volatile.Read(ref _connectionFailed) == 1)
                    {
                        slot.Cancelled = true;
                        ReleaseCancelledPrefixNoLock();
                        SignalProgressNoLock();
                        return;
                    }

                    slot.Processed = true;
                    slot.Accepted = accepted;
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
                    catch (Exception ex)
                    {
                        await FailConnectionAsync(ex).ConfigureAwait(false);
                    }
                }
            }
            // codeql[cs/catch-of-all-exceptions] Settlement must not abandon an admitted slot on a live connection.
            catch (Exception ex)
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

                    _inFlightBytes += rewritten.LongLength - slot.Payload.Length;
                    if (_inFlightBytes > _peakInFlightBytes)
                    {
                        _peakInFlightBytes = _inFlightBytes;
                    }

                    slot.Payload = rewritten;
                }
            }

            return true;
        }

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
            catch (Exception emitEx)
            {
                StorageTakeThisPipelineLogMessages.SettlementFaultClosingConnection(
                    _logger,
                    ex,
                    ex.GetType().Name);
                await FailConnectionAsync(emitEx).ConfigureAwait(false);
            }
        }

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

                    if (BeforeEnqueueProbe is { } beforeEnqueue)
                    {
                        await beforeEnqueue().ConfigureAwait(false);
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
            catch (Exception)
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
            catch (Exception)
            {
                // Output may already be completed by the session writer dispose path.
            }
        }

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

        private bool HeadIsReadyNoLock()
        {
            if (_count == 0)
            {
                return false;
            }

            var head = _slots[_head];
            return head is { ArticleReady: true, Processed: true, Cancelled: false };
        }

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

            slot.Payload = ReadOnlyMemory<byte>.Empty;
            _slots[_head] = null;
            _head = (_head + 1) % Depth;
            _count--;
        }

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

        private void SignalProgressNoLock()
        {
            var prior = _progress;
            _progress = NewProgress();
            prior.TrySetResult();
        }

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

        private static TaskCompletionSource NewProgress() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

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

        private static byte[] ComposeStatusLine(ReadOnlySpan<byte> prefix, ReadOnlySpan<byte> messageId)
        {
            var length = prefix.Length + messageId.Length + CrLf.Length;
            var buffer = GC.AllocateUninitializedArray<byte>(length);
            prefix.CopyTo(buffer);
            messageId.CopyTo(buffer.AsSpan(prefix.Length));
            CrLf.CopyTo(buffer.AsSpan(prefix.Length + messageId.Length));
            return buffer;
        }

        private sealed class Slot
        {
            public required byte[] MessageId { get; init; }

            public required HashedMessageId HashedId { get; init; }

            public required long StartedTimestamp { get; init; }

            public required int Index { get; init; }

            public ReadOnlyMemory<byte> Payload { get; set; }

            public bool ArticleReady { get; set; }

            public bool Processed { get; set; }

            public bool Accepted { get; set; }

            public bool RejectWithoutPublish { get; set; }

            public bool Cancelled { get; set; }

            /// <summary>Whether a terminal <c>239</c>/<c>439</c> line was successfully written for this slot.</summary>
            public bool ResponseEmitted { get; set; }
        }
    }
}
