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
    /// Accepts <c>ARTICLE</c>, <c>TAKETHIS</c>, and <c>QUIT</c> only. Other verbs receive <c>500</c>.
    /// The session is the sole <see cref="IStorageListenerTransport.Input"/> consumer. <c>TAKETHIS</c>
    /// is pipelined (RFC 4644 §2.1 / §2.5; RFC 3977 §3.5): the RX loop continues framing while
    /// prior articles publish under <see cref="StorageTakeThisPipeline"/>. Success is <c>239</c>
    /// after the record is indexed; failures use <c>439</c>. Responses remain command-ordered and
    /// carry the command Message-ID. <c>ARTICLE &lt;message-id&gt;</c> is sequential (awaited
    /// before the next command): it reads from the unified RAM / hot / cold path via
    /// <see cref="IHotArticleStore.OpenReadAsync"/> (exact stuffed wire octets).
    /// </remarks>
    public sealed partial class StorageNntpFeedSession : IAsyncDisposable
    {
        private const int MaximumCommandOctets = 512;

        private static readonly byte[] Greeting = "200 VectorNNTP StorageServer ready\r\n"u8.ToArray();
        private static readonly byte[] Closing = "205 Connection closing\r\n"u8.ToArray();
        private static readonly byte[] SyntaxError = "501 Syntax error\r\n"u8.ToArray();
        private static readonly byte[] UnknownCommand = "500 Unknown command\r\n"u8.ToArray();
        private static readonly byte[] StorageUnavailable = "500 Storage unavailable\r\n"u8.ToArray();
        private static readonly byte[] NoSuchArticle = "430 No Such Article Found\r\n"u8.ToArray();
        private static readonly byte[] ArticleNotAvailable = "403 Article not available\r\n"u8.ToArray();
        private static readonly byte[] ArticlePrefix = "220 0 "u8.ToArray();
        private static readonly byte[] ArticleFollowsSuffix = " article follows\r\n"u8.ToArray();
        private static readonly byte[] ArticleTerminator = ".\r\n"u8.ToArray();

        private static readonly byte[] TakeThisKeyword = "TAKETHIS"u8.ToArray();
        private static readonly byte[] ArticleKeyword = "ARTICLE"u8.ToArray();
        private static readonly byte[] QuitKeyword = "QUIT"u8.ToArray();

        private readonly IStorageListenerTransport _transport;
        private readonly StorageServerListenerRuntimeOptions _listener;
        private readonly IHotArticleStore _hotStore;
        private readonly ILogger _logger;
        private readonly string _pathIdentity;
        private StorageNntpResponseWriter? _response;
        private StorageTakeThisPipeline? _takeThis;
        private int _disposed;

        /// <summary>
        /// Initializes a Storage NNTP session over an established transport.
        /// <paramref name="pathIdentity"/> is the StorageService FQDN from application identity
        /// (<c>cache{ServerId}.{DnsSuffix}</c>), prepended onto each ingested article's <c>Path:</c>
        /// header before publication.
        /// </summary>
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
        /// </summary>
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
        private static byte[] BuildArticleFollowsLine(ReadOnlyMemory<byte> messageId)
        {
            var length = ArticlePrefix.Length + messageId.Length + ArticleFollowsSuffix.Length;
            var buffer = new byte[length];
            ArticlePrefix.CopyTo(buffer);
            messageId.Span.CopyTo(buffer.AsSpan(ArticlePrefix.Length));
            ArticleFollowsSuffix.CopyTo(buffer.AsSpan(ArticlePrefix.Length + messageId.Length));
            return buffer;
        }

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

        private static ReadOnlySpan<byte> SkipSpaces(ReadOnlySpan<byte> value)
        {
            var i = 0;
            while (i < value.Length && value[i] is (byte)' ' or (byte)'\t')
            {
                i++;
            }

            return value[i..];
        }

        private readonly struct CommandRead(CommandReadKind kind, ReadOnlyMemory<byte> line)
        {
            public CommandReadKind Kind { get; } = kind;

            public ReadOnlyMemory<byte> Line { get; } = line;
        }

        private enum CommandReadKind : byte
        {
            Complete = 0,
            Overlong = 1,
            Disconnected = 2,
        }
    }

    /// <summary>Source-generated session log messages.</summary>
    internal static partial class StorageNntpFeedSessionLogMessages
    {
        [LoggerMessage(
            EventId = 1,
            Level = LogLevel.Warning,
            Message = "Storage NNTP {Command} rejected: storage not ready")]
        public static partial void StorageUnavailable(ILogger logger, string command);

        [LoggerMessage(
            EventId = 2,
            Level = LogLevel.Warning,
            Message = "Storage NNTP ARTICLE open failed (articleId={ArticleId})")]
        public static partial void ArticleOpenFailed(ILogger logger, Exception exception, string ArticleId);

        [LoggerMessage(
            EventId = 3,
            Level = LogLevel.Warning,
            Message = "Storage NNTP ARTICLE write failed (articleId={ArticleId})")]
        public static partial void ArticleWriteFailed(ILogger logger, Exception exception, string ArticleId);
    }
}
