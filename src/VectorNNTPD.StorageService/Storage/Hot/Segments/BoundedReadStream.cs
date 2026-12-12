namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Sequential read view over a fixed byte range of an underlying file stream.
    /// Disposes the inner stream when disposed.
    /// </summary>
    internal sealed class BoundedReadStream : Stream
    {
        /// <summary>Owned file stream positioned within the bounded range; disposed with this view.</summary>
        private readonly FileStream _inner;

        /// <summary>Absolute file offset of the payload start.</summary>
        private readonly long _start;

        /// <summary>Payload length in octets (logical stream length).</summary>
        private readonly long _length;

        /// <summary>Logical position within <c>[0, length]</c>.</summary>
        private long _position;

        /// <summary>True after dispose.</summary>
        private bool _disposed;

        /// <summary>Creates a bounded view starting at <paramref name="start"/> for <paramref name="length"/> octets.</summary>
        public BoundedReadStream(FileStream inner, long start, long length)
        {
            ArgumentNullException.ThrowIfNull(inner);
            ArgumentOutOfRangeException.ThrowIfNegative(start);
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            _inner = inner;
            _start = start;
            _length = length;
            _inner.Position = start;
        }

        /// <inheritdoc />
        public override bool CanRead => true;

        /// <inheritdoc />
        public override bool CanSeek => true;

        /// <inheritdoc />
        public override bool CanWrite => false;

        /// <inheritdoc />
        public override long Length => _length;

        /// <inheritdoc />
        public override long Position
        {
            get => _position;
            set
            {
                ArgumentOutOfRangeException.ThrowIfNegative(value);
                ArgumentOutOfRangeException.ThrowIfGreaterThan(value, _length);
                _position = value;
                _inner.Position = _start + value;
            }
        }

        /// <inheritdoc />
        public override void Flush()
        {
        }

        /// <inheritdoc />
        public override int Read(byte[] buffer, int offset, int count) =>
            Read(buffer.AsSpan(offset, count));

        /// <inheritdoc />
        public override int Read(Span<byte> buffer)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var remaining = _length - _position;
            if (remaining <= 0 || buffer.IsEmpty)
            {
                return 0;
            }

            var toRead = (int)Math.Min(buffer.Length, remaining);
            var read = _inner.Read(buffer[..toRead]);
            _position += read;
            return read;
        }

        /// <inheritdoc />
        public override async ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var remaining = _length - _position;
            if (remaining <= 0 || buffer.IsEmpty)
            {
                return 0;
            }

            var toRead = (int)Math.Min(buffer.Length, remaining);
            var read = await _inner.ReadAsync(buffer[..toRead], cancellationToken).ConfigureAwait(false);
            _position += read;
            return read;
        }

        /// <inheritdoc />
        public override long Seek(long offset, SeekOrigin origin)
        {
            var next = origin switch
            {
                SeekOrigin.Begin => offset,
                SeekOrigin.Current => _position + offset,
                SeekOrigin.End => _length + offset,
                _ => throw new ArgumentOutOfRangeException(nameof(origin)),
            };
            Position = next;
            return _position;
        }

        /// <inheritdoc />
        public override void SetLength(long value) => throw new NotSupportedException();

        /// <inheritdoc />
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        /// <inheritdoc />
        protected override void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                if (disposing)
                {
                    _inner.Dispose();
                }

                _disposed = true;
            }

            base.Dispose(disposing);
        }
    }
}
