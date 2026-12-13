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
        /// <summary>Underlying TLS NNTP connection supplying the duplex pipes.</summary>
        private readonly INntpConnection _connection;

        /// <summary>When <see langword="true"/>, <see cref="DisposeAsync"/> disposes <see cref="_connection"/>.</summary>
        private readonly bool _ownsConnection;

        /// <summary>1 after dispose has run.</summary>
        private int _disposed;

        /// <summary>Initializes a transport over an established NNTP connection.</summary>
        /// <param name="connection">Established Common NNTP connection.</param>
        /// <param name="ownsConnection">
        /// When <see langword="true"/>, disposing this transport disposes <paramref name="connection"/>.
        /// Production listener passes <see langword="false"/> and retains connection lifetime.
        /// </param>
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
        public long OutboundIdleVersion => _connection.OutboundIdleVersion;

        /// <inheritdoc />
        public Task WaitForOutboundDeliveryAsync(
            long outboundIdleVersionBeforeFlush,
            CancellationToken cancellationToken = default) =>
            _connection.WaitForOutboundDeliveryAsync(outboundIdleVersionBeforeFlush, cancellationToken);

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
