using System.Buffers;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Write-only growable buffer backed by <see cref="ArrayPool{T}"/> for unknown-length
    /// opaque payload accumulation outside the append gate.
    /// </summary>
    internal sealed class PooledGrowingWriteStream : Stream, IDisposable
    {
        /// <summary>Rented accumulator; returned to <see cref="ArrayPool{T}"/> on dispose.</summary>
        private byte[] _buffer;

        /// <summary>Exact written length (may be less than rented capacity).</summary>
        private int _length;

        /// <summary>True after dispose.</summary>
        private bool _disposed;

        /// <summary>Creates an empty accumulator with an initial rented capacity.</summary>
        public PooledGrowingWriteStream(int initialCapacity = 64 * 1024)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(initialCapacity, 1);
            _buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
            _length = 0;
        }

        /// <summary>Written payload octets (exact length; may be smaller than rented capacity).</summary>
        public ReadOnlyMemory<byte> WrittenMemory => _buffer.AsMemory(0, _length);

        /// <inheritdoc />
        public override bool CanRead => false;

        /// <inheritdoc />
        public override bool CanSeek => false;

        /// <inheritdoc />
        public override bool CanWrite => !_disposed;

        /// <inheritdoc />
        public override long Length => _length;

        /// <inheritdoc />
        public override long Position
        {
            get => _length;
            set => throw new NotSupportedException();
        }

        /// <inheritdoc />
        public override void Flush()
        {
        }

        /// <inheritdoc />
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        /// <inheritdoc />
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        /// <inheritdoc />
        public override void SetLength(long value) => throw new NotSupportedException();

        /// <inheritdoc />
        public override void Write(byte[] buffer, int offset, int count) =>
            Write(buffer.AsSpan(offset, count));

        /// <inheritdoc />
        public override void Write(ReadOnlySpan<byte> buffer)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (buffer.IsEmpty)
            {
                return;
            }

            EnsureCapacity(_length + buffer.Length);
            buffer.CopyTo(_buffer.AsSpan(_length));
            _length += buffer.Length;
        }

        /// <inheritdoc />
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }

        /// <inheritdoc />
        protected override void Dispose(bool disposing)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (disposing)
            {
                ArrayPool<byte>.Shared.Return(_buffer);
                _buffer = [];
                _length = 0;
            }

            base.Dispose(disposing);
        }

        /// <summary>
        /// Grows the rented buffer (doubling up to <see cref="Array.MaxLength"/>) so
        /// <paramref name="required"/> octets fit; throws when the platform array limit is exceeded.
        /// </summary>
        /// <param name="required">Minimum capacity needed after the next write.</param>
        /// <exception cref="InvalidOperationException">Required length exceeds <see cref="Array.MaxLength"/>.</exception>
        private void EnsureCapacity(int required)
        {
            if (required <= _buffer.Length)
            {
                return;
            }

            if (required > Array.MaxLength)
            {
                throw new InvalidOperationException(
                    "Payload exceeds maximum allocatable array length (" + Array.MaxLength + ").");
            }

            var newCapacity = _buffer.Length;
            while (newCapacity < required)
            {
                var next = newCapacity <= Array.MaxLength / 2
                    ? newCapacity * 2
                    : Array.MaxLength;
                if (next <= newCapacity)
                {
                    newCapacity = required;
                    break;
                }

                newCapacity = next;
            }

            if (newCapacity < required)
            {
                newCapacity = required;
            }

            var grown = ArrayPool<byte>.Shared.Rent(newCapacity);
            Buffer.BlockCopy(_buffer, 0, grown, 0, _length);
            ArrayPool<byte>.Shared.Return(_buffer);
            _buffer = grown;
        }
    }
}
