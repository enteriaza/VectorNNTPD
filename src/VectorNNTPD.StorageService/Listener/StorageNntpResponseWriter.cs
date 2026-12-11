using System.IO.Pipelines;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Single coordinated response writer for one Storage NNTP connection.
    /// </summary>
    /// <remarks>
    /// Multiple TAKETHIS completion workers must not write concurrently into the same
    /// <see cref="PipeWriter"/>. All status lines pass through this gate so wire order matches
    /// command order (RFC 3977 §3.5; RFC 4644 §2.5 Message-ID correlation).
    /// </remarks>
    internal sealed class StorageNntpResponseWriter : IAsyncDisposable
    {
        private readonly PipeWriter _output;
        private readonly SemaphoreSlim _gate = new(1, 1);
        private int _disposed;

        /// <summary>Initializes a response writer over the connection output pipe.</summary>
        public StorageNntpResponseWriter(PipeWriter output)
        {
            ArgumentNullException.ThrowIfNull(output);
            _output = output;
        }

        /// <summary>
        /// Writes one complete response line (already including CRLF) and flushes.
        /// </summary>
        public async ValueTask WriteLineAsync(ReadOnlyMemory<byte> wireLine, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
                var memory = _output.GetMemory(wireLine.Length);
                wireLine.Span.CopyTo(memory.Span);
                _output.Advance(wireLine.Length);
                var flush = await _output.FlushAsync(cancellationToken).ConfigureAwait(false);
                if (flush.IsCanceled)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }

                if (flush.IsCompleted)
                {
                    throw new IOException("Storage NNTP response pipe completed while writing.");
                }
            }
            finally
            {
                _gate.Release();
            }
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return ValueTask.CompletedTask;
            }

            _gate.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
