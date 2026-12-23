using System.Buffers;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Validation;

namespace VectorNNTPD.TransitService.Transport.BackFillerNntp
{
    /// <summary>
    /// One TLS NNTP session to a BackFiller cache listener. Carries at most one <c>ARTICLE</c> transaction at a time.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The connection is owned by <see cref="BackFillerNntpConnectionManager"/>; a lease holder may run one
    /// transaction but never disposes it. Commands are never pipelined. The connection is reusable only when the
    /// previous response was consumed exactly: a complete <c>220</c> multiline block through its <c>.CRLF</c>
    /// terminator, or a complete single-line <c>4xx</c>/<c>5xx</c> status, with no bytes left over.
    /// </para>
    /// <para>
    /// Any I/O fault, timeout, cancellation, unexpected EOF, framing error, over-limit article, unexpected status
    /// class, or trailing bytes marks the connection retired. A retired connection may have unread or partially
    /// written bytes and must not carry another command.
    /// </para>
    /// <para>
    /// Response bytes stay bytes. The multiline body is destuffed directly from the read buffer into one rented
    /// output buffer whose ownership passes to the caller.
    /// </para>
    /// </remarks>
    internal sealed class BackFillerNntpConnection : IAsyncDisposable, IDisposable
    {
        /// <summary>RFC 3977 status-line limit, including CRLF.</summary>
        private const int MaxStatusLineOctets = 512;

        /// <summary>Socket read granularity. Below the large-object-heap threshold.</summary>
        private const int ReadBufferBytes = 32 * 1024;

        /// <summary>First rented size for the destuffed article. Grows by doubling up to the article limit.</summary>
        private const int InitialArticleBufferBytes = 64 * 1024;

        private static readonly byte[] ArticleVerb = "ARTICLE "u8.ToArray();

        private readonly Stream _stream;
        private readonly IDisposable? _socketOwner;
        private readonly byte[] _readBuffer = new byte[ReadBufferBytes];

        /// <summary>Reused command line: <c>ARTICLE </c>, the longest valid Message-ID, and CRLF.</summary>
        private readonly byte[] _command = new byte[ArticleVerb.Length + NntpMessageIdValidation.MaxMessageIdLength + 2];

        private int _readStart;
        private int _readEnd;
        private bool _responseBytesSeen;
        private int _busy;
        private int _retired;
        private int _disposed;

        private BackFillerNntpConnection(string host, int port, Stream stream, IDisposable? socketOwner)
        {
            Host = host;
            Port = port;
            _stream = stream;
            _socketOwner = socketOwner;
        }

        /// <summary>Gets the endpoint host (Success <c>fqdn</c>).</summary>
        public string Host { get; }

        /// <summary>Gets the endpoint port (Success <c>listenerPort</c>).</summary>
        public int Port { get; }

        /// <summary>Gets whether this connection must not carry another command.</summary>
        public bool IsRetired => Volatile.Read(ref _retired) != 0;

        /// <summary>Gets the reason recorded by the first retirement, or null while healthy.</summary>
        public string? RetireReason { get; private set; }

        /// <summary>Gets the number of transactions that left this connection reusable.</summary>
        public int CompletedTransactions { get; private set; }

        /// <summary>
        /// Gets or sets the <see cref="TimeProvider.GetTimestamp"/> value when the connection last became idle.
        /// Read and written only under the owning endpoint pool lock.
        /// </summary>
        internal long IdleSinceTimestamp { get; set; }

        /// <summary>Dials TCP, authenticates TLS, and reads the greeting.</summary>
        /// <param name="host">Success <c>fqdn</c>. TLS target host.</param>
        /// <param name="port">Success <c>listenerPort</c>.</param>
        /// <param name="connectTimeout">TCP connect budget.</param>
        /// <param name="tlsTimeout">TLS handshake budget. The greeting read gets the same budget again.</param>
        /// <param name="serverCertificateValidationCallback">Test-only TLS validation override.</param>
        /// <param name="tcpConnectHost">Test-only TCP dial host; TLS still targets <paramref name="host"/>.</param>
        /// <param name="cancellationToken">Caller and shutdown cancellation.</param>
        /// <returns>A healthy connection ready for <see cref="FetchArticleAsync"/>.</returns>
        /// <exception cref="BackFillerNntpConnectionException">Connect, TLS, or greeting failed or timed out.</exception>
        /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled.</exception>
        internal static async Task<BackFillerNntpConnection> ConnectAsync(
            string host,
            int port,
            TimeSpan connectTimeout,
            TimeSpan tlsTimeout,
            RemoteCertificateValidationCallback? serverCertificateValidationCallback,
            string? tcpConnectHost,
            CancellationToken cancellationToken)
        {
            var tcp = new TcpClient { NoDelay = true };
            try
            {
                using (var connectCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
                {
                    connectCts.CancelAfter(connectTimeout);
                    try
                    {
                        await tcp.ConnectAsync(tcpConnectHost ?? host, port, connectCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                    {
                        throw new BackFillerNntpConnectionException("TCP connect timed out.");
                    }
                    catch (SocketException ex)
                    {
                        throw new BackFillerNntpConnectionException("TCP connect failed.", ex);
                    }
                }

                SslStream ssl;
                try
                {
                    ssl = await BackFillerNntpTlsClient.AuthenticateAsClientAsync(
                        tcp.GetStream(),
                        host,
                        tlsTimeout,
                        serverCertificateValidationCallback,
                        cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    throw new BackFillerNntpConnectionException("TLS handshake timed out.");
                }
                catch (Exception ex) when (ex is AuthenticationException or IOException)
                {
                    throw new BackFillerNntpConnectionException("TLS handshake failed.", ex);
                }

                var connection = await OpenAsync(host, port, ssl, tcp, tlsTimeout, cancellationToken).ConfigureAwait(false);
                tcp = null;
                return connection;
            }
            finally
            {
                VectorNNTPD.Common.Core.DisposalHelpers.Release(tcp);
            }
        }

        /// <summary>Wraps an already-connected stream and reads the greeting.</summary>
        /// <param name="host">Endpoint host.</param>
        /// <param name="port">Endpoint port.</param>
        /// <param name="stream">Connected, already-secured stream. Owned by the connection, or disposed on failure.</param>
        /// <param name="socketOwner">Optional additional owner disposed with the connection.</param>
        /// <param name="greetingTimeout">Greeting read budget.</param>
        /// <param name="cancellationToken">Caller and shutdown cancellation.</param>
        /// <returns>A healthy connection after a <c>200</c> or <c>201</c> greeting.</returns>
        /// <exception cref="BackFillerNntpConnectionException">The greeting was missing, malformed, or not 200/201.</exception>
        internal static async Task<BackFillerNntpConnection> OpenAsync(
            string host,
            int port,
            Stream stream,
            IDisposable? socketOwner,
            TimeSpan greetingTimeout,
            CancellationToken cancellationToken)
        {
            var connection = new BackFillerNntpConnection(host, port, stream, socketOwner);
            try
            {
                using var io = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                int code;
                try
                {
                    code = await connection.ReadStatusAsync(io, greetingTimeout).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    throw new BackFillerNntpConnectionException("Greeting timed out.");
                }
                catch (Exception ex) when (ex is IOException or BackFillerNntpProtocolException or ObjectDisposedException)
                {
                    throw new BackFillerNntpConnectionException("Greeting read failed.", ex);
                }

                if (code is not (200 or 201) || connection._readStart != connection._readEnd)
                {
                    throw new BackFillerNntpConnectionException(string.Create(
                        System.Globalization.CultureInfo.InvariantCulture,
                        $"Unexpected greeting status {code}."));
                }

                return connection;
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        /// <summary>
        /// Runs one <c>ARTICLE &lt;message-id&gt;</c> transaction and classifies the response.
        /// </summary>
        /// <param name="messageId">Valid Message-ID octets.</param>
        /// <param name="ioTimeout">No-progress budget for each write and read.</param>
        /// <param name="cancellationToken">Caller cancellation. Cancellation retires the connection.</param>
        /// <param name="shutdownToken">Manager shutdown. Cancellation retires the connection.</param>
        /// <returns>
        /// The transaction outcome. For an article, the destuffed bytes are in a rented array owned by the caller.
        /// </returns>
        /// <exception cref="InvalidOperationException">A second transaction was started concurrently.</exception>
        internal async Task<BackFillerNntpTransaction> FetchArticleAsync(
            ReadOnlyMemory<byte> messageId,
            TimeSpan ioTimeout,
            CancellationToken cancellationToken,
            CancellationToken shutdownToken)
        {
            if (Interlocked.Exchange(ref _busy, 1) != 0)
            {
                throw new InvalidOperationException("A BackFiller NNTP connection carries one transaction at a time.");
            }

            byte[]? article = null;
            _responseBytesSeen = false;
            try
            {
                if (IsRetired)
                {
                    return BackFillerNntpTransaction.Failed("Connection is retired.", noResponseBytes: true);
                }

                using var io = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, shutdownToken);
                var commandLength = WriteCommand(messageId.Span);
                io.CancelAfter(ioTimeout);
                await _stream.WriteAsync(_command.AsMemory(0, commandLength), io.Token).ConfigureAwait(false);
                await _stream.FlushAsync(io.Token).ConfigureAwait(false);

                var code = await ReadStatusAsync(io, ioTimeout).ConfigureAwait(false);
                BackFillerNntpTransaction result;
                switch (code)
                {
                    case 220:
                        {
                            var (buffer, length) = await ReadArticleAsync(io, ioTimeout).ConfigureAwait(false);
                            article = buffer;
                            result = BackFillerNntpTransaction.Article(buffer, length);
                            break;
                        }

                    case 430:
                        result = BackFillerNntpTransaction.NotFound();
                        break;
                    case 403:
                        result = BackFillerNntpTransaction.Failed("Listener answered 403 (article in delivery or not available).", noResponseBytes: false);
                        break;
                    case >= 400 and < 600:
                        result = BackFillerNntpTransaction.Failed(
                            string.Create(System.Globalization.CultureInfo.InvariantCulture, $"Listener answered {code}."),
                            noResponseBytes: false);
                        break;
                    default:
                        Retire("Unexpected ARTICLE status class.");
                        return BackFillerNntpTransaction.Failed(
                            string.Create(System.Globalization.CultureInfo.InvariantCulture, $"Unexpected ARTICLE status {code}."),
                            noResponseBytes: false);
                }

                if (_readStart != _readEnd)
                {
                    Retire("Unexpected bytes after the ARTICLE response.");
                }
                else
                {
                    CompletedTransactions++;
                }

                article = null;
                return result;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                Retire("Cancelled during an ARTICLE transaction.");
                return BackFillerNntpTransaction.Cancelled();
            }
            catch (OperationCanceledException) when (shutdownToken.IsCancellationRequested)
            {
                Retire("Shutdown during an ARTICLE transaction.");
                return BackFillerNntpTransaction.Failed("BackFiller NNTP client is shutting down.", noResponseBytes: false);
            }
            catch (OperationCanceledException)
            {
                Retire("ARTICLE I/O timed out.");
                return BackFillerNntpTransaction.Failed("ARTICLE I/O timed out.", noResponseBytes: false);
            }
            catch (BackFillerNntpProtocolException ex)
            {
                Retire(ex.Message);
                return BackFillerNntpTransaction.Failed(ex.Message, noResponseBytes: !_responseBytesSeen);
            }
            catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
            {
                Retire("Transport fault during an ARTICLE transaction.");
                return BackFillerNntpTransaction.Failed("Transport fault: " + ex.GetType().Name, noResponseBytes: !_responseBytesSeen);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch
            {
                Retire("Unexpected failure during an ARTICLE transaction.");
                throw;
            }
            finally
            {
                if (article is not null)
                {
                    ArrayPool<byte>.Shared.Return(article);
                }

                Volatile.Write(ref _busy, 0);
            }
        }

        /// <summary>Marks the connection unusable. The first reason wins.</summary>
        /// <param name="reason">Diagnostic text without payload.</param>
        internal void Retire(string reason)
        {
            if (Interlocked.Exchange(ref _retired, 1) == 0)
            {
                RetireReason = reason;
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            Retire("Disposed.");
            await _stream.DisposeAsync().ConfigureAwait(false);
            _socketOwner?.Dispose();
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            Retire("Disposed.");
            _stream.Dispose();
            _socketOwner?.Dispose();
        }

        private int WriteCommand(ReadOnlySpan<byte> messageId)
        {
            ArticleVerb.CopyTo(_command, 0);
            messageId.CopyTo(_command.AsSpan(ArticleVerb.Length));
            var length = ArticleVerb.Length + messageId.Length;
            _command[length] = (byte)'\r';
            _command[length + 1] = (byte)'\n';
            return length + 2;
        }

        /// <summary>Reads one CRLF-terminated status line and returns its three-digit code.</summary>
        /// <exception cref="BackFillerNntpProtocolException">EOF, overlong line, or a line that does not start with three digits.</exception>
        private async ValueTask<int> ReadStatusAsync(CancellationTokenSource io, TimeSpan timeout)
        {
            while (true)
            {
                var buffered = _readBuffer.AsSpan(_readStart, _readEnd - _readStart);
                var crlf = buffered.IndexOf("\r\n"u8);
                if (crlf >= 0)
                {
                    if (crlf + 2 > MaxStatusLineOctets)
                    {
                        throw new BackFillerNntpProtocolException("Status line exceeds 512 octets.");
                    }

                    var line = buffered[..crlf];
                    _readStart += crlf + 2;
                    if (line.Length < 3
                        || !char.IsAsciiDigit((char)line[0])
                        || !char.IsAsciiDigit((char)line[1])
                        || !char.IsAsciiDigit((char)line[2])
                        || (line.Length > 3 && line[3] != (byte)' '))
                    {
                        throw new BackFillerNntpProtocolException("Malformed status line.");
                    }

                    return ((line[0] - '0') * 100) + ((line[1] - '0') * 10) + (line[2] - '0');
                }

                if (buffered.Length >= MaxStatusLineOctets)
                {
                    throw new BackFillerNntpProtocolException("Status line exceeds 512 octets.");
                }

                await ReadMoreAsync(io, timeout).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Reads a dot-stuffed multiline block through its terminator, destuffing into a rented buffer.
        /// </summary>
        /// <returns>The rented buffer (caller returns it to <see cref="ArrayPool{T}.Shared"/>) and the destuffed length.</returns>
        /// <exception cref="BackFillerNntpProtocolException">EOF before the terminator, or the article exceeds <see cref="ArticleResourceLimits.MaxArticleBytes"/>.</exception>
        private async ValueTask<(byte[] Buffer, int Length)> ReadArticleAsync(CancellationTokenSource io, TimeSpan timeout)
        {
            var output = ArrayPool<byte>.Shared.Rent(InitialArticleBufferBytes);
            var state = new DestuffState { AtLineStart = true };
            try
            {
                while (!Destuff(ref state, ref output))
                {
                    await ReadMoreAsync(io, timeout).ConfigureAwait(false);
                }

                var result = (output, state.Length);
                output = null!;
                return result;
            }
            finally
            {
                if (output is not null)
                {
                    ArrayPool<byte>.Shared.Return(output);
                }
            }
        }

        /// <summary>
        /// Destuffs every complete unit currently buffered. Returns <see langword="true"/> after consuming <c>.CRLF</c>.
        /// </summary>
        /// <remarks>
        /// A line start is the first byte after CRLF. At a line start, <c>.CRLF</c> ends the block and a single
        /// leading <c>.</c> is removed (RFC 3977 §3.1.1). Up to two bytes may be left unconsumed while deciding.
        /// </remarks>
        private bool Destuff(ref DestuffState state, ref byte[] output)
        {
            var buffer = _readBuffer;
            while (_readStart < _readEnd)
            {
                if (state.AtLineStart)
                {
                    if (buffer[_readStart] == (byte)'.')
                    {
                        var available = _readEnd - _readStart;
                        if (available < 2)
                        {
                            return false;
                        }

                        if (buffer[_readStart + 1] == (byte)'\r')
                        {
                            if (available < 3)
                            {
                                return false;
                            }

                            if (buffer[_readStart + 2] == (byte)'\n')
                            {
                                _readStart += 3;
                                return true;
                            }
                        }

                        _readStart++;
                    }

                    state.AtLineStart = false;
                    continue;
                }

                var span = buffer.AsSpan(_readStart, _readEnd - _readStart);
                var lf = span.IndexOf((byte)'\n');
                var take = lf < 0 ? span.Length : lf + 1;
                Append(ref output, ref state.Length, span[..take]);
                if (lf >= 0)
                {
                    state.AtLineStart = lf > 0 ? span[lf - 1] == (byte)'\r' : state.PreviousWasCr;
                    state.PreviousWasCr = false;
                }
                else
                {
                    state.PreviousWasCr = span[^1] == (byte)'\r';
                }

                _readStart += take;
            }

            return false;
        }

        private static void Append(ref byte[] output, ref int length, ReadOnlySpan<byte> bytes)
        {
            var required = length + bytes.Length;
            if (required > ArticleResourceLimits.MaxArticleBytes)
            {
                throw new BackFillerNntpProtocolException("Article exceeds the maximum article size.");
            }

            if (required > output.Length)
            {
                var larger = ArrayPool<byte>.Shared.Rent(Math.Min(
                    Math.Max(output.Length * 2, required),
                    ArticleResourceLimits.MaxArticleBytes));
                output.AsSpan(0, length).CopyTo(larger);
                ArrayPool<byte>.Shared.Return(output);
                output = larger;
            }

            bytes.CopyTo(output.AsSpan(length));
            length = required;
        }

        /// <summary>Compacts unconsumed bytes to the front and performs one read with a fresh no-progress deadline.</summary>
        /// <exception cref="BackFillerNntpProtocolException">The peer closed the connection.</exception>
        private async ValueTask ReadMoreAsync(CancellationTokenSource io, TimeSpan timeout)
        {
            if (_readStart > 0)
            {
                var remaining = _readEnd - _readStart;
                if (remaining > 0)
                {
                    Buffer.BlockCopy(_readBuffer, _readStart, _readBuffer, 0, remaining);
                }

                _readStart = 0;
                _readEnd = remaining;
            }

            io.CancelAfter(timeout);
            var read = await _stream.ReadAsync(_readBuffer.AsMemory(_readEnd), io.Token).ConfigureAwait(false);
            if (read == 0)
            {
                throw new BackFillerNntpProtocolException("Peer closed the connection.");
            }

            _responseBytesSeen = true;
            _readEnd += read;
        }

        /// <summary>Line-boundary state carried across reads while destuffing.</summary>
        private struct DestuffState
        {
            /// <summary>The next byte begins a line.</summary>
            public bool AtLineStart;

            /// <summary>The last consumed byte was CR, so an LF at the start of the next read completes CRLF.</summary>
            public bool PreviousWasCr;

            /// <summary>Destuffed bytes written so far.</summary>
            public int Length;
        }
    }

    /// <summary>Classified outcome of one <c>ARTICLE</c> transaction before materialization.</summary>
    /// <param name="Kind">Transaction class.</param>
    /// <param name="ArticleBuffer">Rented destuffed article for <see cref="BackFillerNntpTransactionKind.Article"/>; the receiver returns it to the shared pool.</param>
    /// <param name="ArticleLength">Valid prefix of <paramref name="ArticleBuffer"/>.</param>
    /// <param name="Detail">Diagnostic text without payload.</param>
    /// <param name="NoResponseBytes">
    /// The transaction failed before any response byte arrived. On a reused connection this indicates the peer had
    /// already closed it, and one retry on another connection is safe.
    /// </param>
    internal readonly record struct BackFillerNntpTransaction(
        BackFillerNntpTransactionKind Kind,
        byte[]? ArticleBuffer,
        int ArticleLength,
        string? Detail,
        bool NoResponseBytes)
    {
        internal static BackFillerNntpTransaction Article(byte[] buffer, int length) =>
            new(BackFillerNntpTransactionKind.Article, buffer, length, null, false);

        internal static BackFillerNntpTransaction NotFound() =>
            new(BackFillerNntpTransactionKind.NotFound, null, 0, "Listener answered 430.", false);

        internal static BackFillerNntpTransaction Failed(string detail, bool noResponseBytes) =>
            new(BackFillerNntpTransactionKind.Failed, null, 0, detail, noResponseBytes);

        internal static BackFillerNntpTransaction Cancelled() =>
            new(BackFillerNntpTransactionKind.Cancelled, null, 0, null, false);
    }

    /// <summary>Transaction class for <see cref="BackFillerNntpTransaction"/>.</summary>
    internal enum BackFillerNntpTransactionKind
    {
        /// <summary><c>220</c> and a complete multiline block.</summary>
        Article,

        /// <summary><c>430</c>.</summary>
        NotFound,

        /// <summary>Any temporary failure.</summary>
        Failed,

        /// <summary>The caller cancelled.</summary>
        Cancelled,
    }

    /// <summary>Connection establishment failure (connect, TLS, or greeting).</summary>
    internal sealed class BackFillerNntpConnectionException : Exception
    {
        public BackFillerNntpConnectionException(string message)
            : base(message)
        {
        }

        public BackFillerNntpConnectionException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }

    /// <summary>Response framing violation. Always retires the connection.</summary>
    internal sealed class BackFillerNntpProtocolException : Exception
    {
        public BackFillerNntpProtocolException(string message)
            : base(message)
        {
        }
    }
}
