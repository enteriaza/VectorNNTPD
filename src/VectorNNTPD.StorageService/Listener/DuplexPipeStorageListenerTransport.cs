using System.IO.Pipelines;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// In-process duplex-pipe transport for Storage feed session tests and cleartext harnesses.
    /// </summary>
    /// <remarks>
    /// Client writes to <see cref="ClientWriter"/>; the session reads <see cref="Input"/>.
    /// Session writes to <see cref="Output"/>; the client reads <see cref="ClientReader"/>.
    /// </remarks>
    public sealed class DuplexPipeStorageListenerTransport : IStorageListenerTransport
    {
        /// <summary>Inbound pipe: client writes, session reads <see cref="Input"/>.</summary>
        private readonly Pipe _inbound = new();

        /// <summary>Outbound pipe: session writes <see cref="Output"/>, client reads <see cref="ClientReader"/>.</summary>
        private readonly Pipe _outbound = new();

        /// <summary>1 after pipe ends have been completed.</summary>
        private int _disposed;

        /// <summary>Non-zero while the session has suspended the read no-progress timer.</summary>
        private int _readProgressSuspended;

        /// <inheritdoc />
        public PipeReader Input => _inbound.Reader;

        /// <inheritdoc />
        public PipeWriter Output => _outbound.Writer;

        /// <summary>Client-side writer that feeds the session <see cref="Input"/>.</summary>
        public PipeWriter ClientWriter => _inbound.Writer;

        /// <summary>Client-side reader that observes session <see cref="Output"/>.</summary>
        public PipeReader ClientReader => _outbound.Reader;

        /// <summary>Whether the session has suspended the read no-progress timer.</summary>
        public bool IsReadProgressSuspended => Volatile.Read(ref _readProgressSuspended) != 0;

        /// <inheritdoc />
        public void SetReadProgressSuspended(bool suspended) =>
            Volatile.Write(ref _readProgressSuspended, suspended ? 1 : 0);

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return ValueTask.CompletedTask;
            }

            _inbound.Writer.Complete();
            _inbound.Reader.Complete();
            _outbound.Writer.Complete();
            _outbound.Reader.Complete();
            return ValueTask.CompletedTask;
        }
    }
}
