namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Forwards reads to an inner stream and invokes a one-shot release action on dispose.
    /// Used to drop disk-segment reader leases when the consumer closes the article stream.
    /// </summary>
    internal sealed class LeaseReleasingStream : Stream
    {
        /// <summary>Owned inner payload stream (disposed with this wrapper).</summary>
        private readonly Stream _inner;

        /// <summary>One-shot lease release (typically <see cref="DiskSegmentLeaseTracker.Release"/>).</summary>
        private readonly Action _release;

        /// <summary>1 after <see cref="ReleaseOnce"/> has run (idempotent dispose).</summary>
        private int _released;

        /// <summary>Wraps <paramref name="inner"/> and calls <paramref name="release"/> once on dispose.</summary>
        public LeaseReleasingStream(Stream inner, Action release)
        {
            ArgumentNullException.ThrowIfNull(inner);
            ArgumentNullException.ThrowIfNull(release);
            _inner = inner;
            _release = release;
        }

        /// <inheritdoc />
        public override bool CanRead => _inner.CanRead;

        /// <inheritdoc />
        public override bool CanSeek => _inner.CanSeek;

        /// <inheritdoc />
        public override bool CanWrite => false;

        /// <inheritdoc />
        public override long Length => _inner.Length;

        /// <inheritdoc />
        public override long Position
        {
            get => _inner.Position;
            set => _inner.Position = value;
        }

        /// <inheritdoc />
        public override void Flush() => _inner.Flush();

        /// <inheritdoc />
        public override int Read(byte[] buffer, int offset, int count) =>
            _inner.Read(buffer, offset, count);

        /// <inheritdoc />
        public override int Read(Span<byte> buffer) => _inner.Read(buffer);

        /// <inheritdoc />
        public override ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default) =>
            _inner.ReadAsync(buffer, cancellationToken);

        /// <inheritdoc />
        public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);

        /// <inheritdoc />
        public override void SetLength(long value) => throw new NotSupportedException();

        /// <inheritdoc />
        public override void Write(byte[] buffer, int offset, int count) =>
            throw new NotSupportedException();

        /// <inheritdoc />
        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                _inner.Dispose();
                ReleaseOnce();
            }

            base.Dispose(disposing);
        }

        /// <inheritdoc />
        public override async ValueTask DisposeAsync()
        {
            await _inner.DisposeAsync().ConfigureAwait(false);
            ReleaseOnce();
            await base.DisposeAsync().ConfigureAwait(false);
        }

        /// <summary>Invokes <see cref="_release"/> exactly once across sync/async dispose.</summary>
        private void ReleaseOnce()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                _release();
            }
        }
    }
}
