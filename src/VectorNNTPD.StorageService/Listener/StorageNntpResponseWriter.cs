using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Single coordinated response writer for one Storage NNTP connection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Multiple TAKETHIS completion workers must not write concurrently into the same
    /// <see cref="PipeWriter"/>. All status lines pass through this gate so wire order matches
    /// command order (RFC 3977 §3.5; RFC 4644 §2.5 Message-ID correlation).
    /// </para>
    /// <para>
    /// Production ARTICLE path (<see cref="WriteArticleAsync"/> mode 0): materialise the stored
    /// <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> payload into memory, release the
    /// storage read lease by disposing the payload stream, then acquire the write gate and emit
    /// status + body + <c>.\r\n</c> under one hold. Materialising before the gate prevents a slow
    /// disk read from stalling TAKETHIS <c>239</c>/<c>439</c> replies that share this writer.
    /// Disposing the payload before the gate/network write keeps segment leases tied to storage
    /// read time, not client network speed. The body is copied as stored stuffed octets; it is not
    /// destuffed.
    /// </para>
    /// </remarks>
    internal sealed class StorageNntpResponseWriter : IAsyncDisposable
    {
        /// <summary>Connection output pipe shared with TAKETHIS status emission.</summary>
        private readonly PipeWriter _output;

        /// <summary>Mutual exclusion for all writes on this connection.</summary>
        private readonly SemaphoreSlim _gate = new(1, 1);

        /// <summary>1 after <see cref="DisposeAsync"/> has disposed the gate.</summary>
        private int _disposed;

        /// <summary>
        /// Test seam: when set, awaited after production materialise + payload dispose and before
        /// the write-gate wait so lease-release timing can be asserted deterministically.
        /// </summary>
        internal Func<Task>? TestDelayBeforeGateAsync { get; set; }

        /// <summary>Initializes a response writer over the connection output pipe.</summary>
        /// <param name="output">Session <see cref="PipeWriter"/>.</param>
        public StorageNntpResponseWriter(PipeWriter output)
        {
            ArgumentNullException.ThrowIfNull(output);
            _output = output;
        }

        /// <summary>
        /// Writes one complete response line (already including CRLF) and flushes.
        /// </summary>
        /// <param name="wireLine">Complete status or control line including CRLF.</param>
        /// <param name="cancellationToken">Cancels the gated write.</param>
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
        /// <remarks>
        /// Default mode materialises <paramref name="payload"/> and disposes it before waiting on the
        /// gate (materialise-before-response-gate). That releases storage reader leases before gate
        /// wait and network transmission. Diagnostic modes may ArrayPool-materialise (also dispose
        /// before gate) or stream under the gate; streaming under the gate can stall TAKETHIS
        /// replies and is not production.
        /// </remarks>
        /// <param name="statusLine">Complete status line including CRLF (for example <c>220 0 &lt;id&gt;\r\n</c>).</param>
        /// <param name="payload">
        /// Stored <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> octets (terminator omitted; not destuffed).
        /// Ownership transfers for modes 0/1: this method disposes <paramref name="payload"/> after
        /// materialisation. Mode 2 leaves disposal to the caller.
        /// </param>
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

            // Release storage leases (disk/memory reader refs) before gate wait / network write.
            // Idempotent with the caller's await-using dispose.
            await payload.DisposeAsync().ConfigureAwait(false);

            if (TestDelayBeforeGateAsync is { } delayBeforeGate)
            {
                await delayBeforeGate().ConfigureAwait(false);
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

                VectorNNTPD.Common.Core.DisposalHelpers.Release(ownedMemoryStream);
            }
        }

        /// <summary>
        /// Diagnostic ARTICLE path that holds the write gate across payload reads (mode 2).
        /// Can stall TAKETHIS replies on the same connection; not the production default.
        /// </summary>
        /// <param name="statusLine">Complete ARTICLE status line including CRLF.</param>
        /// <param name="payload">Article stream to copy under the gate.</param>
        /// <param name="terminator">Multiline terminator.</param>
        /// <param name="cancellationToken">Cancels the gated write.</param>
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

        /// <summary>
        /// Copies status, materialised body, and terminator into one pipe Advance then flushes.
        /// Caller must already hold <see cref="_gate"/>.
        /// </summary>
        /// <param name="statusLine">Complete ARTICLE status line including CRLF.</param>
        /// <param name="body">Materialised stuffed article octets.</param>
        /// <param name="terminator">Multiline terminator.</param>
        /// <param name="cancellationToken">Cancels the flush.</param>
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

        /// <summary>
        /// Advances <paramref name="wire"/> into the output pipe without flushing.
        /// Caller must already hold <see cref="_gate"/>.
        /// </summary>
        /// <param name="wire">Octets to copy.</param>
        private ValueTask WriteUnlockedNoFlushAsync(ReadOnlyMemory<byte> wire)
        {
            var memory = _output.GetMemory(wire.Length);
            wire.Span.CopyTo(memory.Span);
            _output.Advance(wire.Length);
            return ValueTask.CompletedTask;
        }

        /// <summary>
        /// Flushes the output pipe. Caller must already hold <see cref="_gate"/>.
        /// </summary>
        /// <param name="cancellationToken">Cancels the flush.</param>
        /// <exception cref="IOException">The response pipe completed while writing.</exception>
        private async ValueTask FlushUnlockedAsync(CancellationToken cancellationToken)
        {
            var flush = await _output.FlushAsync(cancellationToken).ConfigureAwait(false);
            if (flush.IsCanceled)
            {
                // Advanced octets remain in the pipe for the send pump. Propagate caller cancel so
                // loops stop, but do not treat CancelPendingFlush alone as a failed write.
                cancellationToken.ThrowIfCancellationRequested();
                return;
            }

            if (flush.IsCompleted)
            {
                // Writer/pipe completed after Advance: the send pump may already have consumed the
                // line (e.g. shutdown 400). Do not throw — callers would skip marking a delivered write.
                return;
            }
        }

        /// <summary>
        /// Diagnostic materialisation into an ArrayPool buffer (write mode 1) before the gate.
        /// </summary>
        /// <param name="payload">Article stream to copy.</param>
        /// <param name="cancellationToken">Cancels the copy.</param>
        /// <returns>Body memory and the rented array the caller must return.</returns>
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

        /// <summary>
        /// Writes one buffer and flushes. Caller must already hold <see cref="_gate"/>.
        /// </summary>
        /// <param name="wire">Complete response line including CRLF.</param>
        /// <param name="cancellationToken">Cancels the flush.</param>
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
