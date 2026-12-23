using System.Buffers;
using System.IO.Pipelines;
using VectorNNTPD.Common.Articles.Validation;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Nntp.Framing;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Storage NNTP session over an established pipe-native transport.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Accepts <c>ARTICLE</c>, <c>TAKETHIS</c>, and <c>QUIT</c> only. Other verbs receive <c>500</c>.
    /// The session is the sole <see cref="IStorageListenerTransport.Input"/> consumer.
    /// </para>
    /// <para>
    /// <c>TAKETHIS</c> is pipelined (RFC 4644 §2.1 / §2.5; RFC 3977 §3.5): the RX loop continues
    /// framing while prior articles publish under <see cref="StorageTakeThisPipeline"/>. Framed
    /// bodies are <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> (wire-stuffed octets,
    /// terminator omitted; no destuff/restuff). Command-line Message-ID is the trusted BLAKE3-256
    /// identity. Before publish, <see cref="StorageIngressPathTransformer"/> applies a Traverse
    /// Path hop using <see cref="_pathIdentity"/>. Success is <c>239</c> after the record is
    /// indexed in RAM (background <c>.hsg</c> dump is not required for <c>239</c>); failures use
    /// <c>439</c>. Responses remain command-ordered and carry the command Message-ID.
    /// </para>
    /// <para>
    /// <c>ARTICLE &lt;message-id&gt;</c> is sequential (awaited before the next command): it opens
    /// the unified RAM / hot / cold path via <see cref="IHotArticleStore.OpenReadAsync"/> and
    /// returns exact stored stuffed wire octets. Production ARTICLE writes materialise the payload
    /// and release the storage read lease before acquiring the shared response-writer gate so a
    /// slow disk read cannot stall TAKETHIS replies and a slow client cannot hold segment leases
    /// for the network transfer.
    /// </para>
    /// </remarks>
    public sealed partial class StorageNntpFeedSession : IAsyncDisposable
    {
        /// <summary>Maximum command-line octets including CRLF (RFC-style hard cap for this feed).</summary>
        private const int MaximumCommandOctets = 512;

        /// <summary>Pre-encoded greeting written once after TLS is established.</summary>
        private static readonly byte[] Greeting = "200 VectorNNTP StorageServer ready\r\n"u8.ToArray();

        /// <summary>Pre-encoded <c>QUIT</c> closing response.</summary>
        private static readonly byte[] Closing = "205 Connection closing\r\n"u8.ToArray();

        /// <summary>
        /// Pre-encoded temporary service-unavailable response for server-initiated shutdown
        /// (RFC 3977 connection termination; RFC 4644 §2.5.2 TAKETHIS temporary error).
        /// </summary>
        private static readonly byte[] ServiceTemporarilyUnavailable =
            "400 Service temporarily unavailable; server shutting down\r\n"u8.ToArray();

        /// <summary>Pre-encoded syntax-error response for malformed commands or arguments.</summary>
        private static readonly byte[] SyntaxError = "501 Syntax error\r\n"u8.ToArray();

        /// <summary>Pre-encoded response for verbs outside ARTICLE/TAKETHIS/QUIT.</summary>
        private static readonly byte[] UnknownCommand = "500 Unknown command\r\n"u8.ToArray();

        /// <summary>Pre-encoded temporary-unavailable response for ARTICLE cold/store-not-ready paths.</summary>
        private static readonly byte[] StorageUnavailable = "500 Storage unavailable\r\n"u8.ToArray();

        /// <summary>Pre-encoded ARTICLE miss response.</summary>
        private static readonly byte[] NoSuchArticle = "430 No Such Article Found\r\n"u8.ToArray();

        /// <summary>Pre-encoded ARTICLE storage-fault response (<c>403</c>).</summary>
        private static readonly byte[] ArticleNotAvailable = "403 Article not available\r\n"u8.ToArray();

        /// <summary>Pre-encoded <c>220 0 </c> prefix for ARTICLE multiline status.</summary>
        private static readonly byte[] ArticlePrefix = "220 0 "u8.ToArray();

        /// <summary>Pre-encoded <c> article follows\r\n</c> suffix for ARTICLE multiline status.</summary>
        private static readonly byte[] ArticleFollowsSuffix = " article follows\r\n"u8.ToArray();

        /// <summary>Pre-encoded multiline terminator appended after stored stuffed octets.</summary>
        private static readonly byte[] ArticleTerminator = ".\r\n"u8.ToArray();

        /// <summary>Uppercase <c>TAKETHIS</c> keyword used for case-insensitive command match.</summary>
        private static readonly byte[] TakeThisKeyword = "TAKETHIS"u8.ToArray();

        /// <summary>Uppercase <c>ARTICLE</c> keyword used for case-insensitive command match.</summary>
        private static readonly byte[] ArticleKeyword = "ARTICLE"u8.ToArray();

        /// <summary>Uppercase <c>QUIT</c> keyword used for case-insensitive command match.</summary>
        private static readonly byte[] QuitKeyword = "QUIT"u8.ToArray();

        /// <summary>Established session transport; this type is the sole <see cref="IStorageListenerTransport.Input"/> consumer.</summary>
        private readonly IStorageListenerTransport _transport;

        /// <summary>Listener timeouts for command and article receive.</summary>
        private readonly StorageServerListenerRuntimeOptions _listener;

        /// <summary>Hot-tier store used for TAKETHIS publish and ARTICLE open.</summary>
        private readonly IHotArticleStore _hotStore;

        /// <summary>Session diagnostic logger (no article payloads).</summary>
        private readonly ILogger _logger;

        /// <summary>
        /// StorageService FQDN from application identity (<c>cache{ServerId}.{DnsSuffix}</c>),
        /// passed to the TAKETHIS Path hop.
        /// </summary>
        private readonly string _pathIdentity;

        /// <summary>Optional receive-buffer budget override for TAKETHIS framing.</summary>
        internal StorageIngestMemoryBudget? IngestBudgetOverride { get; set; }

        /// <summary>Live response writer for the current <see cref="RunAsync"/> lifetime; null outside it.</summary>
        private StorageNntpResponseWriter? _response;

        /// <summary>Live TAKETHIS pipeline for the current <see cref="RunAsync"/> lifetime; null outside it.</summary>
        private StorageTakeThisPipeline? _takeThis;

        /// <summary>1 after <see cref="DisposeAsync"/> has been observed.</summary>
        private int _disposed;

        /// <summary>1 after the listener has requested service shutdown for this session.</summary>
        private int _serviceShutdown;

        /// <summary>
        /// 0 = idle; 1 = notify in progress or completed. Ensures a single shutdown-notification attempt
        /// and prevents concurrent writers from racing a normal response with <c>400</c>.
        /// </summary>
        private int _shutdownNotifyState;

        /// <summary>1 after a shutdown <c>400</c> was successfully flushed to the response pipe.</summary>
        private int _shutdownNotifyWritten;

        /// <summary>
        /// Completes when <see cref="TryNotifyServiceUnavailableAsync"/> finishes (written or skipped).
        /// Session exit awaits this so the listener owns the bounded <c>400</c> write.
        /// </summary>
        private readonly TaskCompletionSource _shutdownNotifyFinished =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>
        /// Initializes a Storage NNTP session over an established transport.
        /// </summary>
        /// <param name="transport">Pipe-native session transport.</param>
        /// <param name="listener">Listener timeout options.</param>
        /// <param name="hotStore">Publish/open target for stuffed articles.</param>
        /// <param name="logger">Session logger.</param>
        /// <param name="pathIdentity">
        /// StorageService FQDN from application identity (<c>cache{ServerId}.{DnsSuffix}</c>),
        /// prepended onto each ingested article's <c>Path:</c> header before publication.
        /// </param>
        public StorageNntpFeedSession(
            IStorageListenerTransport transport,
            StorageServerListenerRuntimeOptions listener,
            IHotArticleStore hotStore,
            ILogger logger,
            string pathIdentity)
        {
            ArgumentNullException.ThrowIfNull(transport);
            ArgumentNullException.ThrowIfNull(listener);
            ArgumentNullException.ThrowIfNull(hotStore);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentException.ThrowIfNullOrWhiteSpace(pathIdentity);
            _transport = transport;
            _listener = listener;
            _hotStore = hotStore;
            _logger = logger;
            _pathIdentity = pathIdentity.Trim();
        }

        /// <summary>Gets the TAKETHIS pipeline when the session is running (tests).</summary>
        internal StorageTakeThisPipeline? TakeThisPipeline => _takeThis;

        /// <summary>True after the listener requested service shutdown for this session.</summary>
        internal bool ServiceShutdownRequested => Volatile.Read(ref _serviceShutdown) == 1;

        /// <summary>True after a shutdown <c>400</c> was flushed (tests).</summary>
        internal bool ShutdownNotifyWritten => Volatile.Read(ref _shutdownNotifyWritten) == 1;

        /// <summary>Last <see cref="TryNotifyServiceUnavailableAsync"/> skip/failure detail (tests).</summary>
        internal string? LastShutdownNotifySkipReason { get; private set; }

        /// <summary>
        /// Completes when the single shutdown-notify attempt finishes (written or skipped).
        /// </summary>
        internal Task ShutdownNotifyFinished => _shutdownNotifyFinished.Task;

        /// <summary>
        /// Test seam: invoked under the response-writer path immediately before the shutdown <c>400</c>
        /// write so tests can block the notification until the notify budget cancels.
        /// </summary>
        internal Func<CancellationToken, Task>? TestBeforeShutdownNotifyWrite { get; set; }

        /// <summary>
        /// Optional callback after a shutdown <c>400</c> is successfully flushed (tests / listener counters).
        /// </summary>
        internal Action? ShutdownNotifyWrittenCallback { get; set; }

        /// <summary>
        /// Signals that the Storage listener is shutting down. Wakes a blocked command read so the
        /// session can observe shutdown and exit after notification. Does not cancel in-flight storage work.
        /// </summary>
        internal void RequestServiceShutdown()
        {
            Interlocked.Exchange(ref _serviceShutdown, 1);
            try
            {
                _transport.Input.CancelPendingRead();
            }
            // codeql[cs/catch-of-all-exceptions] Best-effort wake; the reader may already be completed.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort wake; the reader may already be completed.
            }
        }

        /// <summary>
        /// Marks shutdown notification as finished without writing when force-close must unblock a
        /// session waiting on <see cref="_shutdownNotifyFinished"/> after a skipped/failed notify.
        /// </summary>
        internal void CompleteShutdownNotifyWithoutWrite()
        {
            // Always finish the notify wait: TryNotify may already hold the CAS and be stuck in a
            // write/flush; ForceClose must still unblock ExitAfterShutdownNotifyAsync.
            Interlocked.CompareExchange(ref _shutdownNotifyState, 1, 0);
            if (Volatile.Read(ref _shutdownNotifyWritten) == 0
                && LastShutdownNotifySkipReason is null)
            {
                LastShutdownNotifySkipReason = "force-close-before-write";
            }

            _shutdownNotifyFinished.TrySetResult();
        }

        /// <summary>
        /// Records a successful shutdown <c>400</c> pipe flush (or a flush that Advanced before cancel).
        /// Idempotent: the listener counter callback runs at most once per session.
        /// </summary>
        private void MarkShutdownNotifyWritten()
        {
            if (Interlocked.CompareExchange(ref _shutdownNotifyWritten, 1, 0) != 0)
            {
                return;
            }

            try
            {
                ShutdownNotifyWrittenCallback?.Invoke();
            }
            // codeql[cs/catch-of-all-exceptions] Test/listener counters must not fail notification.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Test/listener counters must not fail notification.
            }
        }

        /// <summary>
        /// Best-effort RFC 3977/4644 temporary-unavailable notification via the session response writer.
        /// </summary>
        /// <param name="budget">
        /// Remaining shutdown budget for drain + write. Must not be the cancelled session token; a
        /// cancelled budget skips the write and returns <see cref="StorageShutdownNotifyResult.Skipped"/>.
        /// </param>
        /// <returns>Whether a <c>400</c> was written, skipped, or already attempted.</returns>
        /// <remarks>
        /// <para>
        /// Waits for outstanding TAKETHIS statuses (preserving order) when they complete within
        /// <paramref name="budget"/>. If they do not, abandons non-emitted slots without writing
        /// <c>239</c>/<c>439</c>, then attempts a single connection-level <c>400</c>. Never injects
        /// <c>400</c> ahead of an already-emitting status (shares <see cref="StorageNntpResponseWriter"/>).
        /// </para>
        /// <para>
        /// Does not use <c>205</c> (QUIT only) or <c>439</c> (permanent transfer rejection).
        /// </para>
        /// </remarks>
        internal async Task<StorageShutdownNotifyResult> TryNotifyServiceUnavailableAsync(
            CancellationToken budget)
        {
            if (Interlocked.CompareExchange(ref _shutdownNotifyState, 1, 0) != 0)
            {
                // Do not overwrite the winner's skip reason while the attempt is still in flight;
                // only record already-attempted once the winner has finished without a write.
                if (_shutdownNotifyFinished.Task.IsCompleted
                    && Volatile.Read(ref _shutdownNotifyWritten) == 0
                    && LastShutdownNotifySkipReason is null)
                {
                    LastShutdownNotifySkipReason = "already-attempted-without-write";
                }

                return StorageShutdownNotifyResult.AlreadyAttempted;
            }

            Interlocked.Exchange(ref _serviceShutdown, 1);

            try
            {
                var response = _response;
                var takeThis = _takeThis;
                if (response is null)
                {
                    LastShutdownNotifySkipReason = "response-null";
                    return StorageShutdownNotifyResult.Skipped;
                }

                try
                {
                    if (takeThis is { ConnectionFailed: false })
                    {
                        if (budget.IsCancellationRequested)
                        {
                            takeThis.AbandonOutstandingForShutdown();
                            await takeThis.DrainAsync(CancellationToken.None).ConfigureAwait(false);
                        }
                        else
                        {
                            try
                            {
                                await takeThis.DrainAsync(budget).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException) when (budget.IsCancellationRequested)
                            {
                                // Outstanding articles did not settle in time: abandon without 239/439 so a
                                // trailing 400 cannot overtake incomplete statuses, then still emit 400.
                                takeThis.AbandonOutstandingForShutdown();
                                await takeThis.DrainAsync(CancellationToken.None).ConfigureAwait(false);
                            }
                        }
                    }

                    if (takeThis is { ConnectionFailed: true })
                    {
                        LastShutdownNotifySkipReason = "connection-failed";
                        return StorageShutdownNotifyResult.Skipped;
                    }

                    if (TestBeforeShutdownNotifyWrite is { } beforeWrite)
                    {
                        await beforeWrite(budget).ConfigureAwait(false);
                    }

                    // Prefer the remaining budget for the write; if the drain phase exhausted it,
                    // still attempt a single-line write (gate wait is the only hang risk; force-close follows).
                    // TLS wire delivery is ensured by ProcessAsync's graceful CompleteAsync drain after
                    // ShutdownNotifyWritten — do not WaitForOutbound here (flush-cancel races and can
                    // delay ExitAfter while the peer already observed the line).
                    var writeToken = budget.IsCancellationRequested ? CancellationToken.None : budget;
                    try
                    {
                        await response.WriteLineAsync(ServiceTemporarilyUnavailable, writeToken)
                            .ConfigureAwait(false);
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        // Advance may have committed the line before FlushAsync/gate observed failure;
                        // the send pump can still deliver to a peer that is already reading.
                        ExpectedException.Ignore(ex);
                        MarkShutdownNotifyWritten();
                        return StorageShutdownNotifyResult.Written;
                    }

                    MarkShutdownNotifyWritten();
                    return StorageShutdownNotifyResult.Written;
                }
                catch (OperationCanceledException) when (budget.IsCancellationRequested)
                {
                    takeThis?.AbandonOutstandingForShutdown();
                    if (Volatile.Read(ref _shutdownNotifyWritten) == 1)
                    {
                        return StorageShutdownNotifyResult.Written;
                    }

                    LastShutdownNotifySkipReason = "budget-canceled";
                    return StorageShutdownNotifyResult.Skipped;
                }
                // codeql[cs/catch-of-all-exceptions] Notification is best-effort; force-close follows.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    takeThis?.AbandonOutstandingForShutdown();
                    if (Volatile.Read(ref _shutdownNotifyWritten) == 1)
                    {
                        return StorageShutdownNotifyResult.Written;
                    }

                    LastShutdownNotifySkipReason = "exception:" + ex.GetType().Name + ":" + ex.Message;
                    return StorageShutdownNotifyResult.Skipped;
                }
            }
            finally
            {
                _shutdownNotifyFinished.TrySetResult();
            }
        }

        /// <summary>
        /// Sends the greeting, then reads commands until <c>QUIT</c>, peer close, shutdown, or cancellation.
        /// </summary>
        /// <param name="cancellationToken">Cancels the session command loop.</param>
        /// <returns>How the session ended.</returns>
        public async Task<StorageNntpFeedSessionEndReason> RunAsync(CancellationToken cancellationToken)
        {
            await using var response = new StorageNntpResponseWriter(_transport.Output);
            await using var takeThis = new StorageTakeThisPipeline(
                _transport,
                response,
                _hotStore,
                _listener,
                _logger,
                _pathIdentity,
                IngestBudgetOverride);
            _response = response;
            _takeThis = takeThis;

            await response.WriteLineAsync(Greeting, cancellationToken).ConfigureAwait(false);

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    // Listener owns bounded 400 notification. After shutdown is signaled, stop accepting
                    // new commands and exit once notify has been attempted (or the transport fails).
                    if (Volatile.Read(ref _serviceShutdown) == 1)
                    {
                        return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    if (takeThis.ConnectionFailed)
                    {
                        if (Volatile.Read(ref _serviceShutdown) == 1)
                        {
                            return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
                    }

                    try
                    {
                        await takeThis.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (IOException) when (takeThis.ConnectionFailed)
                    {
                        if (Volatile.Read(ref _serviceShutdown) == 1)
                        {
                            return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
                    }

                    if (Volatile.Read(ref _serviceShutdown) == 1)
                    {
                        return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    CommandRead command;
                    try
                    {
                        command = await ReadCommandAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (EndOfStreamException)
                    {
                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
                    }
                    catch (OperationCanceledException) when (
                        Volatile.Read(ref _serviceShutdown) == 1 && !cancellationToken.IsCancellationRequested)
                    {
                        return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    if (command.Kind == CommandReadKind.Disconnected)
                    {
                        if (Volatile.Read(ref _serviceShutdown) == 1)
                        {
                            // CancelPendingRead surfaces as a cancelled read; wait for listener notify.
                            return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
                    }

                    if (command.Kind == CommandReadKind.Overlong)
                    {
                        TryRecordProtocolError();
                        await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                        await response.WriteLineAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    var line = command.Line.Span;
                    if (TryMatchKeyword(line, QuitKeyword, out var quitRest))
                    {
                        TryRecordProtocolCommand(StoragePrometheusCommands.Quit);
                        if (!quitRest.IsEmpty)
                        {
                            TryRecordProtocolError();
                            await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                            await response.WriteLineAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                            continue;
                        }

                        await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                        await response.WriteLineAsync(Closing, cancellationToken).ConfigureAwait(false);
                        return StorageNntpFeedSessionEndReason.Closed;
                    }

                    if (TryMatchKeyword(line, TakeThisKeyword, out var takeRest))
                    {
                        if (Volatile.Read(ref _serviceShutdown) == 1)
                        {
                            return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        TryRecordProtocolCommand(StoragePrometheusCommands.TakeThis);
                        if (!TryParseMessageIdArgument(takeRest, out var messageId))
                        {
                            TryRecordProtocolError();
                            await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                            await response.WriteLineAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                            continue;
                        }

                        var ownedMessageId = messageId.ToArray();
                        try
                        {
                            await takeThis.AdmitAsync(ownedMessageId, cancellationToken).ConfigureAwait(false);
                        }
                        catch (EndOfStreamException)
                        {
                            return StorageNntpFeedSessionEndReason.PeerDisconnected;
                        }

                        continue;
                    }

                    if (TryMatchKeyword(line, ArticleKeyword, out var articleRest))
                    {
                        if (Volatile.Read(ref _serviceShutdown) == 1)
                        {
                            return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        TryRecordProtocolCommand(StoragePrometheusCommands.Article);
                        if (!TryParseMessageIdArgument(articleRest, out var messageIdSpan))
                        {
                            TryRecordProtocolError();
                            await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                            await response.WriteLineAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                            continue;
                        }

                        var ownedArticleId = messageIdSpan.ToArray();
                        await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                        if (Volatile.Read(ref _serviceShutdown) == 1
                            || Volatile.Read(ref _shutdownNotifyWritten) == 1)
                        {
                            return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        await HandleArticleAsync(response, ownedArticleId, cancellationToken)
                            .ConfigureAwait(false);
                        continue;
                    }

                    TryRecordProtocolCommand(StoragePrometheusCommands.Other);
                    TryRecordProtocolError();
                    await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                    await response.WriteLineAsync(UnknownCommand, cancellationToken).ConfigureAwait(false);
                }

                if (Volatile.Read(ref _serviceShutdown) == 1)
                {
                    return await ExitAfterShutdownNotifyAsync(takeThis, cancellationToken)
                        .ConfigureAwait(false);
                }

                return StorageNntpFeedSessionEndReason.Closed;
            }
            catch (OperationCanceledException) when (Volatile.Read(ref _serviceShutdown) == 1)
            {
                // Shutdown owns the connection: emit/wait for 400 rather than exiting silently on cancel.
                var pipeline = _takeThis;
                if (pipeline is not null)
                {
                    return await ExitAfterShutdownNotifyAsync(pipeline, CancellationToken.None)
                        .ConfigureAwait(false);
                }

                return StorageNntpFeedSessionEndReason.Closed;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return StorageNntpFeedSessionEndReason.Closed;
            }
            catch (Exception ex) when (
                !ExceptionHelpers.IsFatal(ex)
                && Volatile.Read(ref _serviceShutdown) == 1
                && _takeThis is not null)
            {
                // Any non-fatal fault after shutdown was signaled must still go through the 400 path
                // so ProcessAsync does not dispose the TLS socket before notification.
                ExpectedException.Ignore(ex);
                return await ExitAfterShutdownNotifyAsync(_takeThis, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            finally
            {
                // Last chance before the response writer is released: if shutdown was signaled and no
                // 400 was recorded, attempt notify while _response is still available.
                if (Volatile.Read(ref _serviceShutdown) == 1
                    && Volatile.Read(ref _shutdownNotifyWritten) == 0
                    && _response is not null)
                {
                    try
                    {
                        await TryNotifyServiceUnavailableAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    // codeql[cs/catch-of-all-exceptions] Best-effort; ProcessAsync dispose follows.
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        ExpectedException.Ignore(ex);
                    }
                }

                _takeThis = null;
                _response = null;
            }
        }

        /// <summary>
        /// Emits a best-effort shutdown <c>400</c> when safe, or waits for the listener's bounded notify.
        /// </summary>
        /// <remarks>
        /// Idle sessions (no outstanding TAKETHIS) write <c>400</c> immediately so peers are not left
        /// racing a later dispose. Sessions with outstanding TAKETHIS defer to the listener's budgeted
        /// <see cref="TryNotifyServiceUnavailableAsync"/> so drain/abandon stays bounded.
        /// Always waits for <see cref="_shutdownNotifyFinished"/> before returning so
        /// <c>ProcessAsync</c> cannot dispose the TLS connection while the listener's notify write
        /// (or this session's idle write) is still in flight — a lost CAS (<see cref="StorageShutdownNotifyResult.AlreadyAttempted"/>)
        /// must not skip that wait.
        /// </remarks>
        private async Task<StorageNntpFeedSessionEndReason> ExitAfterShutdownNotifyAsync(
            StorageTakeThisPipeline takeThis,
            CancellationToken cancellationToken)
        {
            // Idle command boundary: emit 400 immediately so peers observe it before transport dispose.
            // Skip when a test probe must observe the listener's cancellable notify budget instead.
            // Bound the write so ForceClose (zero drain budget) cannot leave ExitAfter stuck forever in
            // WriteLineAsync(CancellationToken.None) while StopAsync awaits the session task.
            if (takeThis.Occupied == 0
                && Volatile.Read(ref _shutdownNotifyState) == 0
                && TestBeforeShutdownNotifyWrite is null)
            {
                using var notifyCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await TryNotifyServiceUnavailableAsync(notifyCts.Token).ConfigureAwait(false);
            }

            // Wait for whichever caller won the notify CAS (this session or the listener). Returning
            // on AlreadyAttempted without this wait lets Dispose race an in-flight 400 write.
            if (!_shutdownNotifyFinished.Task.IsCompleted)
            {
                try
                {
                    using var waitCts = cancellationToken.CanBeCanceled
                        ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken)
                        : new CancellationTokenSource();
                    waitCts.CancelAfter(TimeSpan.FromSeconds(5));
                    await _shutdownNotifyFinished.Task.WaitAsync(waitCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return StorageNntpFeedSessionEndReason.Closed;
                }
            }

            if (takeThis.ConnectionFailed && Volatile.Read(ref _shutdownNotifyWritten) == 0)
            {
                return StorageNntpFeedSessionEndReason.PeerDisconnected;
            }

            return StorageNntpFeedSessionEndReason.Closed;
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            _ = Interlocked.Exchange(ref _disposed, 1);
            return ValueTask.CompletedTask;
        }

        /// <summary>
        /// Serves one <c>ARTICLE &lt;message-id&gt;</c> from the in-memory published index and segment store.
        /// Exact stored <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> octets are returned;
        /// the body is not destuffed.
        /// </summary>
        /// <param name="response">Shared connection response writer.</param>
        /// <param name="messageId">Command-line Message-ID octets (BLAKE3 identity source).</param>
        /// <param name="cancellationToken">Cancels open or write.</param>
        private async Task HandleArticleAsync(
            StorageNntpResponseWriter response,
            byte[] messageId,
            CancellationToken cancellationToken)
        {
            // Captured once so the in-flight gauge is decremented on the instance that was incremented.
            var metrics = StoragePrometheusMetrics.Current;
            var startTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();
            var countedInFlight = false;
            TryArticleMetrics(() =>
            {
                metrics.RecordArticleRequest();
                metrics.AdjustArticleReadsInFlight(1);
                countedInFlight = true;
            });
            try
            {
                var served = await HandleArticleCoreAsync(response, messageId, cancellationToken)
                    .ConfigureAwait(false);

                // A null outcome means shutdown owned the response (400) and no ARTICLE outcome was decided.
                if (served.Outcome is { } outcome)
                {
                    TryArticleMetrics(() =>
                    {
                        metrics.RecordArticleOutcome(outcome);
                        if (outcome == StoragePrometheusOutcomes.Article.Found)
                        {
                            if (served.Tier is { } tier)
                            {
                                metrics.RecordArticleTier(tier);
                            }

                            metrics.RecordArticleBytes(served.Bytes);
                        }

                        metrics.ObserveArticleReadSeconds(
                            System.Diagnostics.Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds);
                    });
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Mid-write or unexpected fault: the connection is compromised; the exception still propagates.
                TryArticleMetrics(() => metrics.RecordArticleOutcome(StoragePrometheusOutcomes.Article.Error));
                throw;
            }
            finally
            {
                if (countedInFlight)
                {
                    TryArticleMetrics(() => metrics.AdjustArticleReadsInFlight(-1));
                }
            }
        }

        /// <summary>Records a protocol command without allowing metrics faults into the session loop.</summary>
        private static void TryRecordProtocolCommand(string command) =>
            TryArticleMetrics(() => StoragePrometheusMetrics.Current.RecordProtocolCommand(command));

        /// <summary>Records a protocol error without allowing metrics faults into the session loop.</summary>
        private static void TryRecordProtocolError() =>
            TryArticleMetrics(static () => StoragePrometheusMetrics.Current.RecordProtocolError());

        /// <summary>Runs a metrics side effect; never throws for non-fatal faults.</summary>
        private static void TryArticleMetrics(Action record)
        {
            try
            {
                record();
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Terminal result of one ARTICLE command used to record Prometheus metrics.</summary>
        /// <param name="Outcome">One of <see cref="StoragePrometheusOutcomes.Article"/>, or <see langword="null"/> when shutdown owned the response.</param>
        /// <param name="Tier">One of <see cref="StoragePrometheusTiers"/> for a found article; otherwise <see langword="null"/>.</param>
        /// <param name="Bytes">Stored stuffed payload octets served for a found article; otherwise zero.</param>
        private readonly record struct ArticleServeResult(string? Outcome, string? Tier, long Bytes);

        /// <summary>
        /// Opens and writes one <c>ARTICLE</c> response and reports how it ended.
        /// </summary>
        /// <param name="response">Shared connection response writer.</param>
        /// <param name="messageId">Command-line Message-ID octets (BLAKE3 identity source).</param>
        /// <param name="cancellationToken">Cancels open or write.</param>
        /// <returns>The terminal ARTICLE outcome; write faults propagate as exceptions.</returns>
        private async Task<ArticleServeResult> HandleArticleCoreAsync(
            StorageNntpResponseWriter response,
            byte[] messageId,
            CancellationToken cancellationToken)
        {
            var handleStart = StorageArticleWriteDiagnostics.Enabled
                ? System.Diagnostics.Stopwatch.GetTimestamp()
                : 0L;
            var key = HashedMessageId.FromMessageId(messageId);
            HotArticleOpenResult open;
            try
            {
                var openStart = StorageArticleWriteDiagnostics.Enabled
                    ? System.Diagnostics.Stopwatch.GetTimestamp()
                    : 0L;
                open = await _hotStore.OpenReadAsync(key, cancellationToken).ConfigureAwait(false);
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.OpenRead,
                        System.Diagnostics.Stopwatch.GetTimestamp() - openStart);
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            // codeql[cs/catch-of-all-exceptions] ARTICLE must answer the peer; store faults map to temporary unavailable.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                if (Volatile.Read(ref _shutdownNotifyWritten) == 1
                    || Volatile.Read(ref _shutdownNotifyState) == 1)
                {
                    return default;
                }

                StorageNntpFeedSessionLogMessages.ArticleOpenFailed(_logger, ex, key.ToLowerHexString());
                await response.WriteLineAsync(ArticleNotAvailable, cancellationToken).ConfigureAwait(false);
                return new ArticleServeResult(StoragePrometheusOutcomes.Article.Error, null, 0);
            }

            if (Volatile.Read(ref _serviceShutdown) == 1
                || Volatile.Read(ref _shutdownNotifyState) == 1)
            {
                // Shutdown owns the next status line (400) via TryNotifyServiceUnavailableAsync.
                return default;
            }

            switch (open.Status)
            {
                case HotArticleOpenStatus.NotFound:
                    await response.WriteLineAsync(NoSuchArticle, cancellationToken).ConfigureAwait(false);
                    return new ArticleServeResult(StoragePrometheusOutcomes.Article.NotFound, null, 0);
                case HotArticleOpenStatus.Unavailable:
                    StorageNntpFeedSessionLogMessages.StorageUnavailable(_logger, "ARTICLE");
                    await response.WriteLineAsync(StorageUnavailable, cancellationToken).ConfigureAwait(false);
                    return new ArticleServeResult(StoragePrometheusOutcomes.Article.Unavailable, null, 0);
                case HotArticleOpenStatus.StorageError:
                    StorageNntpFeedSessionLogMessages.ArticleOpenFailed(
                        _logger,
                        new IOException("Hot article open returned StorageError."),
                        key.ToLowerHexString());
                    await response.WriteLineAsync(ArticleNotAvailable, cancellationToken).ConfigureAwait(false);
                    return new ArticleServeResult(StoragePrometheusOutcomes.Article.Error, null, 0);
                case HotArticleOpenStatus.Found:
                    break;
                default:
                    await response.WriteLineAsync(ArticleNotAvailable, cancellationToken).ConfigureAwait(false);
                    return new ArticleServeResult(StoragePrometheusOutcomes.Article.Error, null, 0);
            }

            await using var stream = open.Stream!;
            // Read before the writer takes ownership of (and disposes) the payload stream.
            var servedBytes = stream.CanSeek ? stream.Length : 0L;
            var statusStart = StorageArticleWriteDiagnostics.Enabled
                ? System.Diagnostics.Stopwatch.GetTimestamp()
                : 0L;
            var status = BuildArticleFollowsLine(messageId);
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                StorageArticleWriteDiagnostics.Record(
                    StorageArticleWriteDiagnostics.Phase.BuildStatus,
                    System.Diagnostics.Stopwatch.GetTimestamp() - statusStart);
            }

            try
            {
                await response.WriteArticleAsync(status, stream, ArticleTerminator, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            // codeql[cs/catch-of-all-exceptions] Mid-write failure: connection is already compromised; log and stop.
            catch (Exception ex)
            {
                StorageNntpFeedSessionLogMessages.ArticleWriteFailed(_logger, ex, key.ToLowerHexString());
                throw;
            }
            finally
            {
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.TotalHandle,
                        System.Diagnostics.Stopwatch.GetTimestamp() - handleStart);
                }
            }

            return new ArticleServeResult(StoragePrometheusOutcomes.Article.Found, open.Tier, servedBytes);
        }

        /// <summary>Builds <c>220 0 &lt;message-id&gt; article follows\r\n</c>.</summary>
        /// <param name="messageId">Command-line Message-ID octets echoed in the status line.</param>
        /// <returns>Owned status-line buffer including CRLF.</returns>
        private static byte[] BuildArticleFollowsLine(ReadOnlyMemory<byte> messageId)
        {
            var length = ArticlePrefix.Length + messageId.Length + ArticleFollowsSuffix.Length;
            var buffer = new byte[length];
            ArticlePrefix.CopyTo(buffer);
            messageId.Span.CopyTo(buffer.AsSpan(ArticlePrefix.Length));
            ArticleFollowsSuffix.CopyTo(buffer.AsSpan(ArticlePrefix.Length + messageId.Length));
            return buffer;
        }

        /// <summary>
        /// Reads one command line from <see cref="IStorageListenerTransport.Input"/> under the
        /// configured I/O progress timeout, enforcing <see cref="MaximumCommandOctets"/>.
        /// </summary>
        /// <param name="cancellationToken">Cancels the read.</param>
        /// <returns>Complete, overlong, or disconnected command outcome.</returns>
        private async Task<CommandRead> ReadCommandAsync(CancellationToken cancellationToken)
        {
            var reader = _transport.Input;
            while (true)
            {
                using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeoutCts.CancelAfter(_listener.IoProgressTimeout);

                ReadResult result;
                try
                {
                    result = await reader.ReadAsync(timeoutCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (
                    timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException(
                        $"Storage NNTP transport read exceeded no-progress timeout of {_listener.IoProgressTimeout}.");
                }

                var buffer = result.Buffer;
                var examined = buffer.End;

                if (NntpDelimiterSearch.TryReadLine(ref buffer, out var lineBytes))
                {
                    var consumedIncludingCrlf = result.Buffer.Length - buffer.Length;
                    if (consumedIncludingCrlf > MaximumCommandOctets)
                    {
                        reader.AdvanceTo(buffer.Start, buffer.Start);
                        return new CommandRead(CommandReadKind.Overlong, ReadOnlyMemory<byte>.Empty);
                    }

                    var line = ToOwnedMemory(lineBytes);
                    reader.AdvanceTo(buffer.Start, buffer.Start);
                    return new CommandRead(CommandReadKind.Complete, line);
                }

                if (buffer.Length >= MaximumCommandOctets)
                {
                    // Discard until CRLF so the next command boundary is restored.
                    reader.AdvanceTo(buffer.End, buffer.End);
                    await DrainUntilCrlfAsync(cancellationToken).ConfigureAwait(false);
                    return new CommandRead(CommandReadKind.Overlong, ReadOnlyMemory<byte>.Empty);
                }

                reader.AdvanceTo(buffer.Start, examined);
                if (result.IsCanceled || result.IsCompleted)
                {
                    return new CommandRead(CommandReadKind.Disconnected, ReadOnlyMemory<byte>.Empty);
                }
            }
        }

        /// <summary>
        /// Discards octets until the next CRLF so an overlong command does not contaminate the next verb.
        /// </summary>
        /// <param name="cancellationToken">Cancels the drain.</param>
        private async Task DrainUntilCrlfAsync(CancellationToken cancellationToken)
        {
            var reader = _transport.Input;
            while (true)
            {
                using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeoutCts.CancelAfter(_listener.IoProgressTimeout);
                ReadResult result;
                try
                {
                    result = await reader.ReadAsync(timeoutCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (
                    timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException(
                        $"Storage NNTP transport read exceeded no-progress timeout of {_listener.IoProgressTimeout}.");
                }

                var buffer = result.Buffer;
                if (NntpDelimiterSearch.TryReadLine(ref buffer, out _))
                {
                    reader.AdvanceTo(buffer.Start, buffer.Start);
                    return;
                }

                reader.AdvanceTo(buffer.End, buffer.End);
                if (result.IsCompleted)
                {
                    return;
                }
            }
        }

        /// <summary>Copies a pipe sequence into an owned contiguous buffer.</summary>
        /// <param name="sequence">Command-line octets without CRLF.</param>
        /// <returns>Owned memory; empty when <paramref name="sequence"/> is empty.</returns>
        private static ReadOnlyMemory<byte> ToOwnedMemory(ReadOnlySequence<byte> sequence)
        {
            if (sequence.IsEmpty)
            {
                return ReadOnlyMemory<byte>.Empty;
            }

            if (sequence.IsSingleSegment)
            {
                return sequence.First.ToArray();
            }

            var buffer = GC.AllocateUninitializedArray<byte>((int)sequence.Length);
            sequence.CopyTo(buffer);
            return buffer;
        }

        /// <summary>
        /// Parses a single Message-ID argument (no trailing tokens) and validates NNTP Message-ID syntax.
        /// </summary>
        /// <param name="argument">Octets after the command keyword and separating whitespace.</param>
        /// <param name="messageId">Validated Message-ID span on success.</param>
        /// <returns><see langword="true"/> when exactly one valid Message-ID is present.</returns>
        private static bool TryParseMessageIdArgument(ReadOnlySpan<byte> argument, out ReadOnlySpan<byte> messageId)
        {
            argument = SkipSpaces(argument);
            if (argument.IsEmpty)
            {
                messageId = default;
                return false;
            }

            var end = 0;
            while (end < argument.Length && argument[end] is not ((byte)' ' or (byte)'\t'))
            {
                end++;
            }

            if (end < argument.Length)
            {
                var rest = SkipSpaces(argument[end..]);
                if (!rest.IsEmpty)
                {
                    messageId = default;
                    return false;
                }
            }

            messageId = argument[..end];
            return NntpMessageIdValidation.IsValidMessageId(messageId);
        }

        /// <summary>
        /// Case-insensitively matches an uppercase ASCII keyword at the start of a command line.
        /// </summary>
        /// <param name="line">Full command line without CRLF.</param>
        /// <param name="keyword">Uppercase keyword octets.</param>
        /// <param name="rest">Remainder after the keyword and one separating space/tab, or empty.</param>
        /// <returns><see langword="true"/> when the keyword matches as a whole token.</returns>
        private static bool TryMatchKeyword(
            ReadOnlySpan<byte> line,
            ReadOnlySpan<byte> keyword,
            out ReadOnlySpan<byte> rest)
        {
            if (line.Length < keyword.Length)
            {
                rest = default;
                return false;
            }

            for (var i = 0; i < keyword.Length; i++)
            {
                var actual = line[i];
                if (actual is >= (byte)'a' and <= (byte)'z')
                {
                    actual = (byte)(actual - (byte)'a' + (byte)'A');
                }

                if (actual != keyword[i])
                {
                    rest = default;
                    return false;
                }
            }

            if (line.Length == keyword.Length)
            {
                rest = ReadOnlySpan<byte>.Empty;
                return true;
            }

            var next = line[keyword.Length];
            if (next is not ((byte)' ' or (byte)'\t'))
            {
                rest = default;
                return false;
            }

            rest = line[(keyword.Length + 1)..];
            return true;
        }

        /// <summary>Skips leading ASCII spaces and tabs.</summary>
        /// <param name="value">Argument span that may include leading whitespace.</param>
        /// <returns>Span starting at the first non-space/tab octet.</returns>
        private static ReadOnlySpan<byte> SkipSpaces(ReadOnlySpan<byte> value)
        {
            var i = 0;
            while (i < value.Length && value[i] is (byte)' ' or (byte)'\t')
            {
                i++;
            }

            return value[i..];
        }

        /// <summary>Outcome of one command-line read attempt.</summary>
        /// <param name="kind">Whether the line completed, overflowed, or the peer disconnected.</param>
        /// <param name="line">Owned command octets without CRLF when <paramref name="kind"/> is complete.</param>
        private readonly struct CommandRead(CommandReadKind kind, ReadOnlyMemory<byte> line)
        {
            /// <summary>Gets the read disposition.</summary>
            public CommandReadKind Kind { get; } = kind;

            /// <summary>Gets the owned command line when <see cref="Kind"/> is <see cref="CommandReadKind.Complete"/>.</summary>
            public ReadOnlyMemory<byte> Line { get; } = line;
        }

        /// <summary>Command-line read dispositions for the session RX loop.</summary>
        private enum CommandReadKind : byte
        {
            /// <summary>A complete command line within <see cref="MaximumCommandOctets"/> was read.</summary>
            Complete = 0,

            /// <summary>The command exceeded the octet cap and was discarded through CRLF.</summary>
            Overlong = 1,

            /// <summary>The peer closed or the pipe completed before a full line arrived.</summary>
            Disconnected = 2,
        }
    }

    /// <summary>Source-generated session log messages (Warning; no article payloads).</summary>
    internal static partial class StorageNntpFeedSessionLogMessages
    {
        /// <summary>Warning: ARTICLE/command rejected because storage was not ready or temporarily unavailable.</summary>
        /// <param name="logger">Session logger.</param>
        /// <param name="command">NNTP verb that observed unavailability.</param>
        [LoggerMessage(
            EventId = 1,
            Level = LogLevel.Warning,
            Message = "Storage NNTP {Command} rejected: storage not ready")]
        public static partial void StorageUnavailable(ILogger logger, string command);

        /// <summary>Warning: ARTICLE open faulted; peer receives a temporary not-available response.</summary>
        /// <param name="logger">Session logger.</param>
        /// <param name="exception">Open fault.</param>
        /// <param name="ArticleId">Lowercase hex BLAKE3 article identity (not the raw Message-ID).</param>
        [LoggerMessage(
            EventId = 2,
            Level = LogLevel.Warning,
            Message = "Storage NNTP ARTICLE open failed (articleId={ArticleId})")]
        public static partial void ArticleOpenFailed(ILogger logger, Exception exception, string ArticleId);

        /// <summary>Warning: ARTICLE multiline write faulted after status began; connection is compromised.</summary>
        /// <param name="logger">Session logger.</param>
        /// <param name="exception">Write fault.</param>
        /// <param name="ArticleId">Lowercase hex BLAKE3 article identity (not the raw Message-ID).</param>
        [LoggerMessage(
            EventId = 3,
            Level = LogLevel.Warning,
            Message = "Storage NNTP ARTICLE write failed (articleId={ArticleId})")]
        public static partial void ArticleWriteFailed(ILogger logger, Exception exception, string ArticleId);
    }
}
