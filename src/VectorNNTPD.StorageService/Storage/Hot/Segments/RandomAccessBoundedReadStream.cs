using Microsoft.Win32.SafeHandles;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Sequential read view over a fixed file range using <see cref="RandomAccess"/>.
    /// Does not dispose the shared <see cref="SafeFileHandle"/> (owned by <see cref="SegmentReadHandleCache"/>).
    /// </summary>
    internal sealed class RandomAccessBoundedReadStream : Stream
    {
        /// <summary>Shared handle owned by <see cref="SegmentReadHandleCache"/> (not disposed here).</summary>
        private readonly SafeFileHandle _handle;

        /// <summary>Absolute file offset of the payload start.</summary>
        private readonly long _start;

        /// <summary>Payload length in octets.</summary>
        private readonly long _length;

        /// <summary>Logical position within <c>[0, length]</c>.</summary>
        private long _position;

        /// <summary>True after dispose (handle remains owned by the cache).</summary>
        private bool _disposed;

        /// <summary>Creates a bounded view starting at <paramref name="start"/> for <paramref name="length"/> octets.</summary>
        public RandomAccessBoundedReadStream(SafeFileHandle handle, long start, long length)
        {
            ArgumentNullException.ThrowIfNull(handle);
            ArgumentOutOfRangeException.ThrowIfNegative(start);
            ArgumentOutOfRangeException.ThrowIfNegative(length);
            _handle = handle;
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
                _position = value;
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
            var read = RandomAccess.Read(_handle, buffer[..toRead], _start + _position);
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
            var read = await RandomAccess.ReadAsync(_handle, buffer[..toRead], _start + _position, cancellationToken)
                .ConfigureAwait(false);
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
            _disposed = true;
            base.Dispose(disposing);
        }
    }
}
