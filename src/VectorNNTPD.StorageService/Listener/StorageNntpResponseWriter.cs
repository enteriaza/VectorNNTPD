using System.Buffers;
using System.Diagnostics;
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

            var mode = StorageArticleWriteDiagnostics.WriteMode;
            if (mode == 2)
            {
                await WriteArticleStreamingUnderGateAsync(statusLine, payload, terminator, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            byte[]? rented = null;
            MemoryStream? ownedMemoryStream = null;
            ReadOnlyMemory<byte> body;
            long materializeStart = 0;
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                materializeStart = Stopwatch.GetTimestamp();
            }

            try
            {
                if (mode == 1)
                {
                    (body, rented) = await MaterializeToArrayPoolAsync(payload, cancellationToken)
                        .ConfigureAwait(false);
                }
                else
                {
                    // Production baseline: materialize before the write gate so a slow disk read
                    // cannot stall TAKETHIS replies that share this connection's response writer.
                    ownedMemoryStream = new MemoryStream();
                    await payload.CopyToAsync(ownedMemoryStream, cancellationToken).ConfigureAwait(false);
                    body = ownedMemoryStream.GetBuffer().AsMemory(0, (int)ownedMemoryStream.Length);
                }
            }
            finally
            {
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.Materialize,
                        Stopwatch.GetTimestamp() - materializeStart);
                }
            }

            long gateWaitStart = 0;
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                gateWaitStart = Stopwatch.GetTimestamp();
            }

            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            var gateAcquired = Stopwatch.GetTimestamp();
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                StorageArticleWriteDiagnostics.Record(
                    StorageArticleWriteDiagnostics.Phase.GateWait,
                    gateAcquired - gateWaitStart);
            }

            try
            {
                await WriteFramedUnlockedAsync(statusLine, body, terminator, cancellationToken)
                    .ConfigureAwait(false);
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.GateHold,
                        Stopwatch.GetTimestamp() - gateAcquired);
                    StorageArticleWriteDiagnostics.Accumulators.AddArticle(body.Length);
                }
            }
            finally
            {
                _gate.Release();
                if (rented is not null)
                {
                    ArrayPool<byte>.Shared.Return(rented);
                }

                ownedMemoryStream?.Dispose();
            }
        }

        private async ValueTask WriteArticleStreamingUnderGateAsync(
            ReadOnlyMemory<byte> statusLine,
            Stream payload,
            ReadOnlyMemory<byte> terminator,
            CancellationToken cancellationToken)
        {
            // Diagnostic-only: holds the write gate across payload reads. Can stall TAKETHIS
            // replies on the same connection; not the production default.
            long gateWaitStart = 0;
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                gateWaitStart = Stopwatch.GetTimestamp();
            }

            await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            var gateAcquired = Stopwatch.GetTimestamp();
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                StorageArticleWriteDiagnostics.Record(
                    StorageArticleWriteDiagnostics.Phase.GateWait,
                    gateAcquired - gateWaitStart);
            }

            long payloadBytes = 0;
            try
            {
                var headerStart = Stopwatch.GetTimestamp();
                await WriteUnlockedNoFlushAsync(statusLine).ConfigureAwait(false);
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.HeaderCopy,
                        Stopwatch.GetTimestamp() - headerStart);
                }

                var materializeStart = Stopwatch.GetTimestamp();
                var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
                try
                {
                    int read;
                    while ((read = await payload.ReadAsync(buffer.AsMemory(0, buffer.Length), cancellationToken)
                               .ConfigureAwait(false)) > 0)
                    {
                        var copyStart = Stopwatch.GetTimestamp();
                        await WriteUnlockedNoFlushAsync(buffer.AsMemory(0, read)).ConfigureAwait(false);
                        if (StorageArticleWriteDiagnostics.Enabled)
                        {
                            StorageArticleWriteDiagnostics.Record(
                                StorageArticleWriteDiagnostics.Phase.PayloadCopy,
                                Stopwatch.GetTimestamp() - copyStart);
                        }

                        payloadBytes += read;
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                    if (StorageArticleWriteDiagnostics.Enabled)
                    {
                        StorageArticleWriteDiagnostics.Record(
                            StorageArticleWriteDiagnostics.Phase.Materialize,
                            Stopwatch.GetTimestamp() - materializeStart);
                    }
                }

                var termStart = Stopwatch.GetTimestamp();
                await WriteUnlockedNoFlushAsync(terminator).ConfigureAwait(false);
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.TerminatorCopy,
                        Stopwatch.GetTimestamp() - termStart);
                }

                var flushStart = Stopwatch.GetTimestamp();
                await FlushUnlockedAsync(cancellationToken).ConfigureAwait(false);
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.Flush,
                        Stopwatch.GetTimestamp() - flushStart);
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.GateHold,
                        Stopwatch.GetTimestamp() - gateAcquired);
                    StorageArticleWriteDiagnostics.Accumulators.AddArticle(payloadBytes);
                }
            }
            finally
            {
                _gate.Release();
            }
        }

        private async ValueTask WriteFramedUnlockedAsync(
            ReadOnlyMemory<byte> statusLine,
            ReadOnlyMemory<byte> body,
            ReadOnlyMemory<byte> terminator,
            CancellationToken cancellationToken)
        {
            // One Advance/Flush for status + body + terminator so ARTICLE cannot leave a
            // partial multiline visible under concurrent TAKETHIS replies.
            var total = statusLine.Length + body.Length + terminator.Length;
            var headerStart = Stopwatch.GetTimestamp();
            var memory = _output.GetMemory(total);
            statusLine.Span.CopyTo(memory.Span);
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                StorageArticleWriteDiagnostics.Record(
                    StorageArticleWriteDiagnostics.Phase.HeaderCopy,
                    Stopwatch.GetTimestamp() - headerStart);
            }

            if (!body.IsEmpty)
            {
                var payloadStart = Stopwatch.GetTimestamp();
                body.Span.CopyTo(memory.Span[statusLine.Length..]);
                if (StorageArticleWriteDiagnostics.Enabled)
                {
                    StorageArticleWriteDiagnostics.Record(
                        StorageArticleWriteDiagnostics.Phase.PayloadCopy,
                        Stopwatch.GetTimestamp() - payloadStart);
                }
            }

            var termStart = Stopwatch.GetTimestamp();
            terminator.Span.CopyTo(memory.Span[(statusLine.Length + body.Length)..]);
            _output.Advance(total);
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                StorageArticleWriteDiagnostics.Record(
                    StorageArticleWriteDiagnostics.Phase.TerminatorCopy,
                    Stopwatch.GetTimestamp() - termStart);
            }

            var flushStart = Stopwatch.GetTimestamp();
            await FlushUnlockedAsync(cancellationToken).ConfigureAwait(false);
            if (StorageArticleWriteDiagnostics.Enabled)
            {
                StorageArticleWriteDiagnostics.Record(
                    StorageArticleWriteDiagnostics.Phase.Flush,
                    Stopwatch.GetTimestamp() - flushStart);
            }
        }

        private ValueTask WriteUnlockedNoFlushAsync(ReadOnlyMemory<byte> wire)
        {
            var memory = _output.GetMemory(wire.Length);
            wire.Span.CopyTo(memory.Span);
            _output.Advance(wire.Length);
            return ValueTask.CompletedTask;
        }

        private async ValueTask FlushUnlockedAsync(CancellationToken cancellationToken)
        {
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

        private static async ValueTask<(ReadOnlyMemory<byte> Body, byte[] Rented)> MaterializeToArrayPoolAsync(
            Stream payload,
            CancellationToken cancellationToken)
        {
            if (payload.CanSeek)
            {
                var length = checked((int)Math.Max(0, payload.Length - payload.Position));
                var rented = ArrayPool<byte>.Shared.Rent(Math.Max(1, length));
                var offset = 0;
                while (offset < length)
                {
                    var read = await payload.ReadAsync(rented.AsMemory(offset, length - offset), cancellationToken)
                        .ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    offset += read;
                }

                return (rented.AsMemory(0, offset), rented);
            }

            using var buffered = new MemoryStream();
            await payload.CopyToAsync(buffered, cancellationToken).ConfigureAwait(false);
            var copy = ArrayPool<byte>.Shared.Rent((int)buffered.Length);
            buffered.Position = 0;
            var n = await buffered.ReadAsync(copy.AsMemory(0, (int)buffered.Length), cancellationToken)
                .ConfigureAwait(false);
            return (copy.AsMemory(0, n), copy);
        }

        private async ValueTask WriteAndFlushUnlockedAsync(
            ReadOnlyMemory<byte> wire,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            var memory = _output.GetMemory(wire.Length);
            wire.Span.CopyTo(memory.Span);
            _output.Advance(wire.Length);
            await FlushUnlockedAsync(cancellationToken).ConfigureAwait(false);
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
