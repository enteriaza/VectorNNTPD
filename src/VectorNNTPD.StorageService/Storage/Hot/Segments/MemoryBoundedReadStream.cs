namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Sequential read over a fixed range of a <see cref="MemorySegmentBuffer"/>.
    /// Releases the buffer reader lease on dispose.
    /// </summary>
    internal sealed class MemoryBoundedReadStream : Stream
    {
        /// <summary>Live segment buffer; reader ref released on dispose.</summary>
        private readonly MemorySegmentBuffer _buffer;

        /// <summary>Absolute offset of the payload within <see cref="MemorySegmentBuffer.Data"/>.</summary>
        private readonly int _start;

        /// <summary>Payload length in octets.</summary>
        private readonly int _length;

        /// <summary>Logical position within <c>[0, length]</c>.</summary>
        private int _position;

        /// <summary>True after dispose (reader ref already released).</summary>
        private bool _disposed;

        /// <summary>Creates a view over <paramref name="buffer"/>[<paramref name="start"/> .. +length).</summary>
        public MemoryBoundedReadStream(MemorySegmentBuffer buffer, int start, int length)
        {
            ArgumentNullException.ThrowIfNull(buffer);
            ArgumentOutOfRangeException.ThrowIfNegative(start);
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            _buffer = buffer;
            _start = start;
            _length = length;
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
                _position = (int)value;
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

            var toRead = Math.Min(buffer.Length, remaining);
            _buffer.Data.AsSpan(_start + _position, toRead).CopyTo(buffer);
            _position += toRead;
            return toRead;
        }

        /// <inheritdoc />
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new ValueTask<int>(Read(buffer.Span));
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
                    _buffer.ReleaseReaderRef();
                }

                _disposed = true;
            }

            base.Dispose(disposing);
        }
    }
}
