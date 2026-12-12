using System.Buffers;
using System.IO.Pipelines;
using VectorNNTPD.Common.Articles.Validation;
using VectorNNTPD.Common.Nntp.Framing;
using VectorNNTPD.StorageService.Configuration;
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
    /// before acquiring the shared response-writer gate so a slow disk read cannot stall TAKETHIS
    /// replies on the same connection.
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

        /// <summary>Live response writer for the current <see cref="RunAsync"/> lifetime; null outside it.</summary>
        private StorageNntpResponseWriter? _response;

        /// <summary>Live TAKETHIS pipeline for the current <see cref="RunAsync"/> lifetime; null outside it.</summary>
        private StorageTakeThisPipeline? _takeThis;

        /// <summary>1 after <see cref="DisposeAsync"/> has been observed.</summary>
        private int _disposed;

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

        /// <summary>
        /// Sends the greeting, then reads commands until <c>QUIT</c>, peer close, or cancellation.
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
                _pathIdentity);
            _response = response;
            _takeThis = takeThis;

            await response.WriteLineAsync(Greeting, cancellationToken).ConfigureAwait(false);

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    if (takeThis.ConnectionFailed)
                    {
                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
                    }

                    try
                    {
                        await takeThis.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (IOException) when (takeThis.ConnectionFailed)
                    {
                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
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

                    if (command.Kind == CommandReadKind.Disconnected)
                    {
                        return StorageNntpFeedSessionEndReason.PeerDisconnected;
                    }

                    if (command.Kind == CommandReadKind.Overlong)
                    {
                        await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                        await response.WriteLineAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    var line = command.Line.Span;
                    if (TryMatchKeyword(line, QuitKeyword, out var quitRest))
                    {
                        if (!quitRest.IsEmpty)
                        {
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
                        if (!TryParseMessageIdArgument(takeRest, out var messageId))
                        {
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
                        if (!TryParseMessageIdArgument(articleRest, out var messageIdSpan))
                        {
                            await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                            await response.WriteLineAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                            continue;
                        }

                        var ownedArticleId = messageIdSpan.ToArray();
                        await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                        await HandleArticleAsync(response, ownedArticleId, cancellationToken)
                            .ConfigureAwait(false);
                        continue;
                    }

                    await takeThis.DrainAsync(cancellationToken).ConfigureAwait(false);
                    await response.WriteLineAsync(UnknownCommand, cancellationToken).ConfigureAwait(false);
                }

                return StorageNntpFeedSessionEndReason.Closed;
            }
            finally
            {
                _takeThis = null;
                _response = null;
            }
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
            catch (Exception ex)
            {
                StorageNntpFeedSessionLogMessages.ArticleOpenFailed(_logger, ex, key.ToLowerHexString());
                await response.WriteLineAsync(ArticleNotAvailable, cancellationToken).ConfigureAwait(false);
                return;
            }

            switch (open.Status)
            {
                case HotArticleOpenStatus.NotFound:
                    await response.WriteLineAsync(NoSuchArticle, cancellationToken).ConfigureAwait(false);
                    return;
                case HotArticleOpenStatus.Unavailable:
                    StorageNntpFeedSessionLogMessages.StorageUnavailable(_logger, "ARTICLE");
                    await response.WriteLineAsync(StorageUnavailable, cancellationToken).ConfigureAwait(false);
                    return;
                case HotArticleOpenStatus.StorageError:
                    StorageNntpFeedSessionLogMessages.ArticleOpenFailed(
                        _logger,
                        new IOException("Hot article open returned StorageError."),
                        key.ToLowerHexString());
                    await response.WriteLineAsync(ArticleNotAvailable, cancellationToken).ConfigureAwait(false);
                    return;
                case HotArticleOpenStatus.Found:
                    break;
                default:
                    await response.WriteLineAsync(ArticleNotAvailable, cancellationToken).ConfigureAwait(false);
                    return;
            }

            await using var stream = open.Stream!;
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
