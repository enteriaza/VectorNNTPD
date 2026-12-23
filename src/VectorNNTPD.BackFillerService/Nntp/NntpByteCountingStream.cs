using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;

namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Counts successful NNTP application-stream read/write bytes for one backbone.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Measurement boundary is the NNTP application stream after the transport is published.
    /// Counted bytes are commands, status lines, multiline framing, article payload, AUTHINFO, and DATE.
    /// Not counted: Ethernet/IP headers, TLS records, or the TLS handshake.
    /// </para>
    /// <para>
    /// Implicit TLS completes its handshake inside the transport factory before this wrapper is attached.
    /// STARTTLS detaches this wrapper before <c>SslStream.AuthenticateAsClient</c>, then a new wrapper
    /// is attached to the <c>SslStream</c>, so handshake records are excluded and post-handshake NNTP
    /// bytes are counted once. Synchronous <c>Read</c>/<c>Write</c> throw; the provider uses async I/O only.
    /// A successful <c>WriteAsync</c> counts the whole buffer (the stream contract writes it all or throws).
    /// A successful <c>ReadAsync</c> counts only the returned count.
    /// </para>
    /// </remarks>
    internal sealed class NntpByteCountingStream : Stream
    {
        private Stream? _inner;
        private readonly string _backbone;
        private int _disposed;

        private NntpByteCountingStream(Stream inner, string backbone)
        {
            ArgumentNullException.ThrowIfNull(inner);
            ArgumentException.ThrowIfNullOrWhiteSpace(backbone);
            _inner = inner;
            _backbone = backbone;
        }

        /// <summary>
        /// Wraps <paramref name="inner"/> for backbone byte accounting.
        /// </summary>
        /// <param name="inner">Transport to wrap (cleartext or TLS).</param>
        /// <param name="backbone">Canonical backbone label for metrics.</param>
        /// <returns>
        /// <paramref name="inner"/> when it is already an <see cref="NntpByteCountingStream"/>;
        /// otherwise a new wrapper that owns <paramref name="inner"/>.
        /// </returns>
        internal static Stream Wrap(Stream inner, string backbone)
        {
            ArgumentNullException.ThrowIfNull(inner);
            if (inner is NntpByteCountingStream existing)
            {
                return existing;
            }

            return new NntpByteCountingStream(inner, backbone);
        }

        /// <summary>
        /// Releases the inner stream without disposing it so STARTTLS can wrap the cleartext transport.
        /// </summary>
        /// <returns>The former inner stream.</returns>
        /// <exception cref="ObjectDisposedException">This wrapper was already disposed or detached.</exception>
        internal Stream DetachInner()
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            var inner = Interlocked.Exchange(ref _inner, null)
                ?? throw new ObjectDisposedException(nameof(NntpByteCountingStream));
            Volatile.Write(ref _disposed, 1);
            return inner;
        }

        /// <inheritdoc />
        public override bool CanRead => Inner.CanRead;

        /// <inheritdoc />
        public override bool CanSeek => false;

        /// <inheritdoc />
        public override bool CanWrite => Inner.CanWrite;

        /// <inheritdoc />
        public override long Length => throw new NotSupportedException();

        /// <inheritdoc />
        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        /// <inheritdoc />
        public override void Flush() => Inner.Flush();

        /// <inheritdoc />
        public override Task FlushAsync(CancellationToken cancellationToken) =>
            Inner.FlushAsync(cancellationToken);

        /// <inheritdoc />
        public override int Read(byte[] buffer, int offset, int count) =>
            throw new NotSupportedException("Use ReadAsync.");

        /// <inheritdoc />
        public override async ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            var read = await Inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (read > 0)
            {
                BackFillerPrometheusMetrics.Current.RecordNntpRxBytes(_backbone, read);
            }

            return read;
        }

        /// <inheritdoc />
        public override void Write(byte[] buffer, int offset, int count) =>
            throw new NotSupportedException("Use WriteAsync.");

        /// <inheritdoc />
        public override async ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            await Inner.WriteAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (!buffer.IsEmpty)
            {
                BackFillerPrometheusMetrics.Current.RecordNntpTxBytes(_backbone, buffer.Length);
            }
        }

        /// <inheritdoc />
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        /// <inheritdoc />
        public override void SetLength(long value) => throw new NotSupportedException();

        /// <inheritdoc />
        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                // Keep _inner assigned so in-flight reads/writes observe the inner stream's
                // post-dispose exceptions (e.g. PipeReader InvalidOperationException) rather than
                // an ObjectDisposedException from this wrapper nulling the field first.
                _inner?.Dispose();
            }

            base.Dispose(disposing);
        }

        /// <inheritdoc />
        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            if (_inner is { } inner)
            {
                await inner.DisposeAsync().ConfigureAwait(false);
            }
        }

        private Stream Inner =>
            _inner ?? throw new ObjectDisposedException(nameof(NntpByteCountingStream));
    }
}
