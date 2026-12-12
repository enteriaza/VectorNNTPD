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
                await WriteAndFlushUnlockedAsync(wireLine, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _gate.Release();
            }
        }

        /// <summary>
        /// Writes a status line, then copies <paramref name="payload"/> and a terminating
        /// <c>.CRLF</c> under one write gate so ARTICLE cannot interleave with TAKETHIS replies.
        /// </summary>
        /// <param name="statusLine">Complete status line including CRLF (for example <c>220 0 &lt;id&gt;\r\n</c>).</param>
        /// <param name="payload">Stored NNTP wire-stuffed article octets (terminator omitted).</param>
        /// <param name="terminator">Multiline terminator (<c>.\r\n</c>).</param>
        /// <param name="cancellationToken">Cancels the write.</param>
        public async ValueTask WriteArticleAsync(
            ReadOnlyMemory<byte> statusLine,
            Stream payload,
            ReadOnlyMemory<byte> terminator,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(payload);
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            // Materialize before taking the write gate so a slow disk read cannot stall TAKETHIS replies.
            using var buffered = new MemoryStream();
            await payload.CopyToAsync(buffered, cancellationToken).ConfigureAwait(false);
            var body = buffered.GetBuffer().AsMemory(0, (int)buffered.Length);

            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                // One Advance/Flush for status + body + terminator so ARTICLE cannot leave a
                // partial multiline visible under concurrent TAKETHIS replies.
                var total = statusLine.Length + body.Length + terminator.Length;
                var memory = _output.GetMemory(total);
                statusLine.Span.CopyTo(memory.Span);
                if (!body.IsEmpty)
                {
                    body.Span.CopyTo(memory.Span[statusLine.Length..]);
                }

                terminator.Span.CopyTo(memory.Span[(statusLine.Length + body.Length)..]);
                _output.Advance(total);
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

        private async ValueTask WriteAndFlushUnlockedAsync(
            ReadOnlyMemory<byte> wire,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            var memory = _output.GetMemory(wire.Length);
            wire.Span.CopyTo(memory.Span);
            _output.Advance(wire.Length);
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
