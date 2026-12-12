using System.IO.Pipelines;
using VectorNNTPD.Common.Networking.Transport;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Pipe-native Storage feed transport over an established <see cref="INntpConnection"/>.
    /// </summary>
    /// <remarks>
    /// Does not introduce a second socket or receive loop. The session reads
    /// <see cref="INntpConnection.Input"/> and writes <see cref="INntpConnection.Output"/> directly.
    /// When constructed with <c>ownsConnection: false</c>, the listener retains connection lifetime
    /// (typical production path).
    /// </remarks>
    public sealed class NntpConnectionStorageListenerTransport : IStorageListenerTransport
    {
        private readonly INntpConnection _connection;
        private readonly bool _ownsConnection;
        private int _disposed;

        /// <summary>Initializes a transport over an established NNTP connection.</summary>
        public NntpConnectionStorageListenerTransport(INntpConnection connection, bool ownsConnection = false)
        {
            ArgumentNullException.ThrowIfNull(connection);
            _connection = connection;
            _ownsConnection = ownsConnection;
        }

        /// <inheritdoc />
        public PipeReader Input => _connection.Input;

        /// <inheritdoc />
        public PipeWriter Output => _connection.Output;

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            if (_ownsConnection)
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
