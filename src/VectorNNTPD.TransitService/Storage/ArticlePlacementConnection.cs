using System.Globalization;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using Microsoft.Extensions.Logging;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.TransitService.Transport.BackFillerNntp;

namespace VectorNNTPD.TransitService.Storage
{
    /// <summary>
    /// One TLS NNTP connection to one StorageServer placement target. One writer. At most
    /// <see cref="MaxOutstanding"/> pipelined <c>TAKETHIS</c> transfers; responses are matched FIFO.
    /// </summary>
    internal sealed class ArticlePlacementConnection : IAsyncDisposable
    {
        private static readonly byte[] TakeThisVerb = "TAKETHIS "u8.ToArray();
        private static readonly byte[] Crlf = "\r\n"u8.ToArray();
        private static readonly byte[] Terminator = ".\r\n"u8.ToArray();

        private const int MaxStatusLineOctets = 512;
        private const int ReadBufferBytes = 32 * 1024;

        private readonly string _fqdn;
        private readonly int _port;
        private readonly TcpClient _tcp;
        private readonly SslStream _ssl;
        private readonly ILogger _logger;
        private readonly TimeSpan _ioTimeout;
        private readonly SemaphoreSlim _slots;
        private readonly SemaphoreSlim _write = new(1, 1);
        private readonly object _tableGate = new();
        private readonly Queue<TakeThisOperation> _pending = new();
        private readonly CancellationTokenSource _lifetime = new();
        private readonly byte[] _readBuffer = new byte[ReadBufferBytes];
        private readonly List<byte> _pendingBytes = [];
        private Task? _reader;
        private int _dead;
        private int _disposed;
        private int _active;
        private int _peakActive;
        private long _slotWaitTicks;
        private long _resultTicks;
        private long _resultCount;
        private long _resultMaxTicks;
        private long _takeThisWritten;

        private ArticlePlacementConnection(
            string fqdn,
            int port,
            TcpClient tcp,
            SslStream ssl,
            ILogger logger,
            TimeSpan ioTimeout,
            int maxOutstanding)
        {
            _fqdn = fqdn;
            _port = port;
            _tcp = tcp;
            _ssl = ssl;
            _logger = logger;
            _ioTimeout = ioTimeout;
            MaxOutstanding = maxOutstanding;
            _slots = new SemaphoreSlim(maxOutstanding, maxOutstanding);
        }

        public int MaxOutstanding { get; }

        /// <summary>Gets the highest number of TAKETHIS operations that were in flight together.</summary>
        internal int PeakActive => Volatile.Read(ref _peakActive);

        /// <summary>Gets ticks spent waiting for a free TAKETHIS slot.</summary>
        internal long SlotWaitTicks => Volatile.Read(ref _slotWaitTicks);

        /// <summary>Gets how many status waits were recorded.</summary>
        internal long ResultCount => Volatile.Read(ref _resultCount);

        /// <summary>Gets the total ticks spent waiting for <c>239</c>/<c>439</c> after the terminator.</summary>
        internal long ResultTicks => Volatile.Read(ref _resultTicks);

        /// <summary>Gets the longest status wait in ticks.</summary>
        internal long ResultMaxTicks => Volatile.Read(ref _resultMaxTicks);

        /// <summary>Gets how many TAKETHIS commands this connection has written.</summary>
        internal long TakeThisWritten => Volatile.Read(ref _takeThisWritten);

        public bool IsDead => Volatile.Read(ref _dead) != 0;

        public int ActiveStores => Volatile.Read(ref _active);

        public static async Task<ArticlePlacementConnection> EstablishAsync(
            string fqdn,
            int port,
            string connectHost,
            ILogger logger,
            ArticlePlacementClientOptions options,
            int maxOutstanding,
            RemoteCertificateValidationCallback? certificateValidation,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(options);
            var tcp = new TcpClient { NoDelay = true };
            try
            {
                tcp.SendBufferSize = 1 << 20;
                tcp.ReceiveBufferSize = 1 << 20;
            }
            catch (SocketException ex)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }

            using var connectCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            connectCts.CancelAfter(options.ConnectTimeout);
            try
            {
                await tcp.ConnectAsync(connectHost, port, connectCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
            {
                tcp.Dispose();
                if (ex.InnerException is SocketException)
                {
                    throw ex.InnerException;
                }

                throw new TimeoutException("timeout");
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch
            {
                tcp.Dispose();
                throw;
            }

            SslStream ssl;
            try
            {
                ssl = await BackFillerNntpTlsClient.AuthenticateAsClientAsync(
                        tcp.GetStream(),
                        fqdn,
                        options.TlsHandshakeTimeout,
                        certificateValidation,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                tcp.Dispose();
                throw new TimeoutException("timeout");
            }
            catch (Exception ex) when (ex is AuthenticationException or IOException)
            {
                tcp.Dispose();
                throw;
            }

            var connection = new ArticlePlacementConnection(
                fqdn,
                port,
                tcp,
                ssl,
                logger,
                options.IoTimeout,
                maxOutstanding);
            try
            {
                await connection.ReadGreetingAsync(cancellationToken).ConfigureAwait(false);
                connection._reader = Task.Run(connection.ReadLoopAsync);
                ArticlePlacementTransportLogMessages.Established(logger, fqdn, port, maxOutstanding);
                return connection;
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        public async Task<ArticlePlacementResult> PlaceAsync(
            ArticleRecord record,
            CancellationToken cancellationToken)
        {
            if (IsDead || Volatile.Read(ref _disposed) != 0)
            {
                return new ArticlePlacementResult(ArticlePlacementKind.TransportFailure, "closed");
            }

            if (!ArticlePlacementWire.TryValidate(in record))
            {
                return new ArticlePlacementResult(ArticlePlacementKind.RejectedInvalid, "wire");
            }

            var slotWait = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await _slots.WaitAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Add(ref _slotWaitTicks, System.Diagnostics.Stopwatch.GetTimestamp() - slotWait);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return new ArticlePlacementResult(ArticlePlacementKind.Cancelled);
            }
            catch (ObjectDisposedException)
            {
                return new ArticlePlacementResult(ArticlePlacementKind.Cancelled);
            }

            try
            {
                var operation = new TakeThisOperation();
                try
                {
                    var now = Interlocked.Increment(ref _active);
                    int previousPeak;
                    do
                    {
                        previousPeak = Volatile.Read(ref _peakActive);
                        if (now <= previousPeak)
                        {
                            break;
                        }
                    }
                    while (Interlocked.CompareExchange(ref _peakActive, now, previousPeak) != previousPeak);

                    return await SendAsync(operation, record, cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref _active);
                }
            }
            finally
            {
                try
                {
                    _slots.Release();
                }
                catch (ObjectDisposedException ex)
                {
                    _ = ex; // observed; intentionally ignored at this boundary
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            var outstanding = ActiveStores;
            MarkDead();
            try
            {
                await _lifetime.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException ex)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }

            try
            {
                if (_reader is not null)
                {
                    await _reader.WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
                }
            }
            catch (TimeoutException ex)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }
            catch (OperationCanceledException ex)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }

            FaultOutstanding(shutdown: true);
            ArticlePlacementTransportLogMessages.Closed(_logger, _fqdn, _port, outstanding);
            await _ssl.DisposeAsync().ConfigureAwait(false);
            _tcp.Dispose();
            _slots.Dispose();
            _write.Dispose();
            _lifetime.Dispose();
        }

        private async Task<ArticlePlacementResult> SendAsync(
            TakeThisOperation operation,
            ArticleRecord record,
            CancellationToken cancellationToken)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _lifetime.Token);
            try
            {
                await WriteTakeThisAsync(operation, record, linked.Token).ConfigureAwait(false);
                Interlocked.Increment(ref _takeThisWritten);
                var resultWait = System.Diagnostics.Stopwatch.GetTimestamp();
                var result = await operation.Completion.Task.WaitAsync(_ioTimeout, linked.Token).ConfigureAwait(false);
                NoteResultWait(System.Diagnostics.Stopwatch.GetTimestamp() - resultWait);
                LogOutcome(result);
                return result;
            }
            catch (TimeoutException)
            {
                var result = operation.BodyWritten
                    ? new ArticlePlacementResult(ArticlePlacementKind.AcknowledgementNotObserved)
                    : new ArticlePlacementResult(ArticlePlacementKind.TransportFailure, "timeout");
                Finish(operation, result);
                LogOutcome(result);
                return result;
            }
            catch (OperationCanceledException) when (operation.IsCompleted)
            {
                LogOutcome(operation.Result);
                return operation.Result;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                var result = operation.BodyWritten
                    ? new ArticlePlacementResult(ArticlePlacementKind.AcknowledgementNotObserved)
                    : new ArticlePlacementResult(ArticlePlacementKind.Cancelled);
                Finish(operation, result);
                LogOutcome(result);
                return result;
            }
            catch (OperationCanceledException)
            {
                var result = _disposed != 0
                    ? operation.BodyWritten
                        ? new ArticlePlacementResult(ArticlePlacementKind.AcknowledgementNotObserved)
                        : new ArticlePlacementResult(ArticlePlacementKind.Cancelled)
                    : operation.BodyWritten
                        ? new ArticlePlacementResult(ArticlePlacementKind.AcknowledgementNotObserved)
                        : new ArticlePlacementResult(ArticlePlacementKind.TransportFailure, "closed");
                Finish(operation, result);
                LogOutcome(result);
                return result;
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException)
            {
                MarkDead();
                var result = operation.BodyWritten
                    ? new ArticlePlacementResult(ArticlePlacementKind.AcknowledgementNotObserved)
                    : new ArticlePlacementResult(ArticlePlacementKind.TransportFailure, ex.GetType().Name);
                Finish(operation, result);
                LogOutcome(result);
                return result;
            }
        }

        private async Task WriteTakeThisAsync(
            TakeThisOperation operation,
            ArticleRecord record,
            CancellationToken cancellationToken)
        {
            await _write.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                try
                {
                    var messageId = record.MessageId;
                    var commandLength = TakeThisVerb.Length + messageId.Length + Crlf.Length;
                    var command = GC.AllocateUninitializedArray<byte>(commandLength);
                    TakeThisVerb.CopyTo(command.AsSpan());
                    messageId.CopyTo(command.AsSpan(TakeThisVerb.Length));
                    Crlf.CopyTo(command.AsSpan(TakeThisVerb.Length + messageId.Length));
                    await _ssl.WriteAsync(command, cancellationToken).ConfigureAwait(false);

                    var artData = record.ArtData;
                    var bodyStart = record.Framing.BodyStart;
                    if (bodyStart >= 0
                        && CanonicalArticleDeliveryFraming.TryCreateStuffedHeader(
                            artData.Span,
                            bodyStart,
                            out var stuffedHeader))
                    {
                        await _ssl.WriteAsync(stuffedHeader, cancellationToken).ConfigureAwait(false);
                        await _ssl.WriteAsync(artData[bodyStart..], cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await _ssl.WriteAsync(artData, cancellationToken).ConfigureAwait(false);
                    }

                    await _ssl.WriteAsync(Terminator, cancellationToken).ConfigureAwait(false);
                    await _ssl.FlushAsync(cancellationToken).ConfigureAwait(false);

                    // Enqueue only after the terminator so FIFO status matching cannot race a partial write.
                    lock (_tableGate)
                    {
                        operation.BodyWritten = true;
                        _pending.Enqueue(operation);
                    }
                }
                // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
                catch
                {
                    MarkDead();
                    throw;
                }
            }
            finally
            {
                try
                {
                    _write.Release();
                }
                catch (ObjectDisposedException ex)
                {
                    _ = ex; // observed; intentionally ignored at this boundary
                }
            }
        }

        private async Task ReadGreetingAsync(CancellationToken cancellationToken)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(_ioTimeout);
            int code;
            try
            {
                code = await ReadStatusLineAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException("timeout");
            }

            if (code != 200)
            {
                throw new IOException(string.Create(CultureInfo.InvariantCulture, $"Unexpected greeting status {code}."));
            }
        }

        private async Task ReadLoopAsync()
        {
            try
            {
                while (!IsDead && Volatile.Read(ref _disposed) == 0)
                {
                    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
                    timeout.CancelAfter(_ioTimeout);
                    int code;
                    try
                    {
                        code = await ReadStatusLineAsync(timeout.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!_lifetime.IsCancellationRequested)
                    {
                        MarkDead();
                        FaultOutstanding(shutdown: false);
                        return;
                    }

                    TakeThisOperation? operation = null;
                    lock (_tableGate)
                    {
                        if (_pending.Count > 0)
                        {
                            operation = _pending.Dequeue();
                        }
                    }

                    if (operation is null)
                    {
                        MarkDead();
                        FaultOutstanding(shutdown: false);
                        return;
                    }

                    Finish(operation, ArticlePlacementResult.FromTakeThisStatus(code));
                }
            }
            catch (OperationCanceledException)
            {
                FaultOutstanding(shutdown: Volatile.Read(ref _disposed) != 0);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or SocketException or TimeoutException)
            {
                MarkDead();
                ArticlePlacementTransportLogMessages.ConnectionFailed(_logger, _fqdn, _port, ex.GetType().Name);
                FaultOutstanding(shutdown: false);
            }
        }

        private async Task<int> ReadStatusLineAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                var span = CollectionsMarshalAsSpan(_pendingBytes);
                var crlf = IndexOfCrlf(span);
                if (crlf >= 0)
                {
                    var lineLength = crlf + 2;
                    if (lineLength > MaxStatusLineOctets)
                    {
                        _pendingBytes.RemoveRange(0, lineLength);
                        throw new IOException("status-line");
                    }

                    if (crlf < 3
                        || !IsDigit(span[0])
                        || !IsDigit(span[1])
                        || !IsDigit(span[2])
                        || (crlf > 3 && span[3] != (byte)' '))
                    {
                        _pendingBytes.RemoveRange(0, lineLength);
                        throw new IOException("status-line");
                    }

                    var code = ((span[0] - '0') * 100) + ((span[1] - '0') * 10) + (span[2] - '0');
                    _pendingBytes.RemoveRange(0, lineLength);
                    return code;
                }

                if (_pendingBytes.Count >= MaxStatusLineOctets)
                {
                    throw new IOException("status-line");
                }

                var read = await _ssl.ReadAsync(_readBuffer, cancellationToken).ConfigureAwait(false);
                if (read == 0)
                {
                    throw new IOException("closed");
                }

                for (var i = 0; i < read; i++)
                {
                    _pendingBytes.Add(_readBuffer[i]);
                }
            }
        }

        private void FaultOutstanding(bool shutdown)
        {
            TakeThisOperation[] operations;
            lock (_tableGate)
            {
                operations = _pending.ToArray();
                _pending.Clear();
            }

            foreach (var operation in operations)
            {
                var result = operation.BodyWritten
                    ? new ArticlePlacementResult(ArticlePlacementKind.AcknowledgementNotObserved)
                    : shutdown
                        ? new ArticlePlacementResult(ArticlePlacementKind.Cancelled)
                        : new ArticlePlacementResult(ArticlePlacementKind.TransportFailure, "closed");
                Finish(operation, result);
            }
        }

        private static void Finish(TakeThisOperation operation, ArticlePlacementResult result) =>
            operation.TryFinish(result);

        private void NoteResultWait(long ticks)
        {
            Interlocked.Increment(ref _resultCount);
            Interlocked.Add(ref _resultTicks, ticks);
            long previous;
            do
            {
                previous = Volatile.Read(ref _resultMaxTicks);
                if (ticks <= previous)
                {
                    return;
                }
            }
            while (Interlocked.CompareExchange(ref _resultMaxTicks, ticks, previous) != previous);
        }

        private void LogOutcome(ArticlePlacementResult result)
        {
            if (result.Kind == ArticlePlacementKind.AcknowledgementNotObserved)
            {
                ArticlePlacementTransportLogMessages.StoreAmbiguous(_logger, _fqdn, _port);
                return;
            }

            if (result.Succeeded)
            {
                ArticlePlacementTransportLogMessages.StoreCompleted(
                    _logger, _fqdn, _port, result.Kind.ToString());
                return;
            }

            ArticlePlacementTransportLogMessages.StoreRejected(
                _logger, _fqdn, _port, result.Kind.ToString(), result.Failure);
        }

        private void MarkDead() => Volatile.Write(ref _dead, 1);

        private static int IndexOfCrlf(ReadOnlySpan<byte> span)
        {
            for (var i = 0; i < span.Length - 1; i++)
            {
                if (span[i] == (byte)'\r' && span[i + 1] == (byte)'\n')
                {
                    return i;
                }
            }

            return -1;
        }

        private static bool IsDigit(byte value) => value is >= (byte)'0' and <= (byte)'9';

        private static ReadOnlySpan<byte> CollectionsMarshalAsSpan(List<byte> list)
        {
            // List<byte> has no public Span API on all TFMs used here; copy when needed is avoided by
            // indexing through Count. Use a rented view only for CRLF scan via ToArray when short.
            if (list.Count == 0)
            {
                return ReadOnlySpan<byte>.Empty;
            }

            return System.Runtime.InteropServices.CollectionsMarshal.AsSpan(list);
        }

        private sealed class TakeThisOperation
        {
            private int _completed;
            private volatile bool _bodyWritten;

            public TakeThisOperation()
            {
                Completion = new TaskCompletionSource<ArticlePlacementResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            public TaskCompletionSource<ArticlePlacementResult> Completion { get; }

            public bool BodyWritten
            {
                get => _bodyWritten;
                set => _bodyWritten = value;
            }

            public bool IsCompleted => Volatile.Read(ref _completed) != 0;

            public ArticlePlacementResult Result { get; private set; }

            public bool TryFinish(ArticlePlacementResult result)
            {
                if (Interlocked.Exchange(ref _completed, 1) != 0)
                {
                    return false;
                }

                Result = result;
                Completion.TrySetResult(result);
                return true;
            }
        }
    }
}
