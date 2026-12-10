using VectorNNTPD.Common.Articles.Validation;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Storage NNTP session over an established TLS transport.
    /// </summary>
    /// <remarks>
    /// Accepts <c>ARTICLE</c>, <c>TAKETHIS</c>, and <c>QUIT</c> only. Other verbs receive <c>500</c>.
    /// The previous spool/index storage subsystem has been removed. Recognized <c>ARTICLE</c> and
    /// <c>TAKETHIS</c> commands are answered with an explicit storage-unavailable status and never
    /// report success. <c>TAKETHIS</c> still drains the multiline body so the next command stays framed.
    /// </remarks>
    public sealed partial class StorageNntpFeedSession : IAsyncDisposable
    {
        private const int MaximumCommandOctets = 512;

        private static readonly byte[] Greeting = "200 VectorNNTP StorageServer ready\r\n"u8.ToArray();
        private static readonly byte[] Closing = "205 Connection closing\r\n"u8.ToArray();
        private static readonly byte[] SyntaxError = "501 Syntax error\r\n"u8.ToArray();
        private static readonly byte[] UnknownCommand = "500 Unknown command\r\n"u8.ToArray();
        private static readonly byte[] StorageUnavailable = "500 Storage unavailable\r\n"u8.ToArray();

        private static readonly byte[] TakeThisKeyword = "TAKETHIS"u8.ToArray();
        private static readonly byte[] ArticleKeyword = "ARTICLE"u8.ToArray();
        private static readonly byte[] QuitKeyword = "QUIT"u8.ToArray();

        private readonly IStorageListenerTransport _transport;
        private readonly StorageServerListenerRuntimeOptions _listener;
        private readonly ILogger _logger;
        private byte[] _pending;
        private readonly byte[] _readScratch;
        private int _pendingCount;
        private int _disposed;

        /// <summary>Initializes a Storage NNTP session over an established transport.</summary>
        public StorageNntpFeedSession(
            IStorageListenerTransport transport,
            StorageServerListenerRuntimeOptions listener,
            ILogger logger,
            string pathIdentity)
        {
            ArgumentNullException.ThrowIfNull(transport);
            ArgumentNullException.ThrowIfNull(listener);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentException.ThrowIfNullOrWhiteSpace(pathIdentity);
            _transport = transport;
            _listener = listener;
            _logger = logger;
            var capacity = Math.Max(listener.ParserAccumulationMaxBytes, MaximumCommandOctets);
            _pending = new byte[MaximumCommandOctets];
            _readScratch = new byte[Math.Min(capacity, 64 * 1024)];
        }

        /// <summary>
        /// Sends the greeting, then reads commands until <c>QUIT</c>, peer close, or cancellation.
        /// </summary>
        public async Task<StorageNntpFeedSessionEndReason> RunAsync(CancellationToken cancellationToken)
        {
            await WriteFullyAsync(Greeting, cancellationToken).ConfigureAwait(false);
            while (!cancellationToken.IsCancellationRequested)
            {
                var command = await ReadCommandAsync(cancellationToken).ConfigureAwait(false);
                if (command.Kind == CommandReadKind.Disconnected)
                {
                    return StorageNntpFeedSessionEndReason.PeerDisconnected;
                }

                if (command.Kind == CommandReadKind.Overlong)
                {
                    await WriteFullyAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                var line = command.Line.Span;
                if (TryMatchKeyword(line, QuitKeyword, out var quitRest))
                {
                    if (!quitRest.IsEmpty)
                    {
                        await WriteFullyAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    await WriteFullyAsync(Closing, cancellationToken).ConfigureAwait(false);
                    return StorageNntpFeedSessionEndReason.Closed;
                }

                if (TryMatchKeyword(line, TakeThisKeyword, out var takeRest))
                {
                    var takeArg = SkipSpaces(takeRest).ToArray();
                    await HandleTakeThisUnavailableAsync(takeArg, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                if (TryMatchKeyword(line, ArticleKeyword, out var articleRest))
                {
                    var articleArg = SkipSpaces(articleRest).ToArray();
                    await HandleArticleUnavailableAsync(articleArg, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                await WriteFullyAsync(UnknownCommand, cancellationToken).ConfigureAwait(false);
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
        /// Rejects <c>ARTICLE</c> because article storage has been removed. Does not imply the article is missing.
        /// </summary>
        private async Task HandleArticleUnavailableAsync(byte[] argument, CancellationToken cancellationToken)
        {
            if (!TryParseMessageIdArgument(argument, out _))
            {
                await WriteFullyAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                return;
            }

            StorageNntpFeedSessionLogMessages.StorageUnavailable(_logger, "ARTICLE");
            await WriteFullyAsync(StorageUnavailable, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Drains the <c>TAKETHIS</c> body, then rejects transfer because article storage has been removed.
        /// Never writes <c>239</c>.
        /// </summary>
        private async Task HandleTakeThisUnavailableAsync(byte[] argument, CancellationToken cancellationToken)
        {
            if (!TryParseMessageIdArgument(argument, out _))
            {
                await WriteFullyAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                return;
            }

            try
            {
                await DrainMultilineBodyAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException)
            {
                await WriteFullyAsync(SyntaxError, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (EndOfStreamException)
            {
                return;
            }

            StorageNntpFeedSessionLogMessages.StorageUnavailable(_logger, "TAKETHIS");
            await WriteFullyAsync(StorageUnavailable, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Discards a framed TAKETHIS body without assembling article bytes.</summary>
        private async Task DrainMultilineBodyAsync(CancellationToken cancellationToken)
        {
            using var overall = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            overall.CancelAfter(_listener.ArticleReceiveTimeout);

            var pending = _pending.AsMemory(0, _pendingCount);
            _pendingCount = 0;
            var seenCr = false;
            var lineStart = true;

            void Consume(ReadOnlySpan<byte> span)
            {
                for (var i = 0; i < span.Length; i++)
                {
                    var b = span[i];
                    if (lineStart && b == (byte)'.')
                    {
                        if (i + 1 < span.Length && span[i + 1] == (byte)'\r'
                            && i + 2 < span.Length && span[i + 2] == (byte)'\n')
                        {
                            var remaining = span[(i + 3)..];
                            if (!remaining.IsEmpty)
                            {
                                EnsurePendingCapacity(remaining.Length);
                                remaining.CopyTo(_pending);
                                _pendingCount = remaining.Length;
                            }

                            throw new OperationCanceledException("terminator");
                        }

                        lineStart = false;
                        continue;
                    }

                    if (seenCr && b == (byte)'\n')
                    {
                        lineStart = true;
                        seenCr = false;
                        continue;
                    }

                    seenCr = b == (byte)'\r';
                    if (b != (byte)'\r')
                    {
                        lineStart = false;
                    }
                }
            }

            try
            {
                if (!pending.IsEmpty)
                {
                    Consume(pending.Span);
                }

                while (true)
                {
                    overall.Token.ThrowIfCancellationRequested();
                    var read = await _transport.ReadAsync(_readScratch, overall.Token).ConfigureAwait(false);
                    if (read == 0)
                    {
                        throw new EndOfStreamException("NNTP TAKETHIS ended before multiline terminator.");
                    }

                    Consume(_readScratch.AsSpan(0, read));
                }
            }
            catch (OperationCanceledException ex) when (ex.Message == "terminator")
            {
                // Body drained through ".\r\n".
            }
            catch (OperationCanceledException) when (overall.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"NNTP TAKETHIS article receive exceeded overall timeout of {_listener.ArticleReceiveTimeout}.");
            }
        }

        private async Task<CommandRead> ReadCommandAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                var span = _pending.AsSpan(0, _pendingCount);
                var crlf = IndexOfCrlf(span);
                if (crlf >= 0)
                {
                    if (crlf + 2 > MaximumCommandOctets)
                    {
                        var consumedOverlong = crlf + 2;
                        if (consumedOverlong < _pendingCount)
                        {
                            Buffer.BlockCopy(_pending, consumedOverlong, _pending, 0, _pendingCount - consumedOverlong);
                        }

                        _pendingCount -= consumedOverlong;
                        return new CommandRead(CommandReadKind.Overlong, ReadOnlyMemory<byte>.Empty);
                    }

                    var consumed = crlf + 2;
                    ReadOnlyMemory<byte> line;
                    if (consumed < _pendingCount)
                    {
                        line = _pending.AsSpan(0, crlf).ToArray();
                        Buffer.BlockCopy(_pending, consumed, _pending, 0, _pendingCount - consumed);
                        _pendingCount -= consumed;
                    }
                    else
                    {
                        line = _pending.AsMemory(0, crlf);
                        _pendingCount = 0;
                    }

                    return new CommandRead(CommandReadKind.Complete, line);
                }

                if (_pendingCount >= MaximumCommandOctets)
                {
                    _pendingCount = 0;
                    await DrainUntilCrlfAsync(cancellationToken).ConfigureAwait(false);
                    return new CommandRead(CommandReadKind.Overlong, ReadOnlyMemory<byte>.Empty);
                }

                EnsurePendingCapacity(_pendingCount + 1);
                var read = await _transport
                    .ReadAsync(_pending.AsMemory(_pendingCount, _pending.Length - _pendingCount), cancellationToken)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    return new CommandRead(CommandReadKind.Disconnected, ReadOnlyMemory<byte>.Empty);
                }

                _pendingCount += read;
            }
        }

        private void EnsurePendingCapacity(int minimumLength)
        {
            if (minimumLength <= _pending.Length)
            {
                return;
            }

            var grown = GC.AllocateUninitializedArray<byte>(Math.Max(minimumLength, _pending.Length * 2));
            _pending.AsSpan(0, _pendingCount).CopyTo(grown);
            _pending = grown;
        }

        private async Task DrainUntilCrlfAsync(CancellationToken cancellationToken)
        {
            var seenCr = false;
            while (true)
            {
                var read = await _transport.ReadAsync(_readScratch, cancellationToken).ConfigureAwait(false);
                if (read == 0)
                {
                    return;
                }

                for (var i = 0; i < read; i++)
                {
                    var b = _readScratch[i];
                    if (seenCr && b == (byte)'\n')
                    {
                        var remaining = read - i - 1;
                        if (remaining > 0)
                        {
                            EnsurePendingCapacity(remaining);
                            _readScratch.AsSpan(i + 1, remaining).CopyTo(_pending);
                            _pendingCount = remaining;
                        }

                        return;
                    }

                    seenCr = b == (byte)'\r';
                }
            }
        }

        private async Task WriteFullyAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
        {
            var remaining = buffer;
            while (!remaining.IsEmpty)
            {
                var written = await _transport.WriteAsync(remaining, cancellationToken).ConfigureAwait(false);
                if (written <= 0)
                {
                    throw new IOException("Storage NNTP transport write returned no progress.");
                }

                remaining = remaining[written..];
            }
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

        private static int IndexOfCrlf(ReadOnlySpan<byte> span)
        {
            for (var i = 0; i + 1 < span.Length; i++)
            {
                if (span[i] == (byte)'\r' && span[i + 1] == (byte)'\n')
                {
                    return i;
                }
            }

            return -1;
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
            Message = "Storage NNTP {Command} rejected: storage subsystem removed")]
        public static partial void StorageUnavailable(ILogger logger, string command);
    }
}
