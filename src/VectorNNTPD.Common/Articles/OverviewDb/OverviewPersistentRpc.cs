using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net.Sockets;

namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Bounded persistent TCP pool for length-prefixed OverviewDB RPC frames.
    /// </summary>
    /// <remarks>
    /// One in-flight request occupies one connection because the version-1 protocols have no request
    /// correlation identifier. Connections are reused across sequential calls. A failed connection is
    /// discarded and is never treated as durable success or confirmed absence. The pool is bounded so
    /// concurrent callers apply backpressure instead of opening unbounded sockets.
    /// Transport security remains the existing cleartext TCP limitation.
    /// </remarks>
    internal sealed class OverviewPersistentRpc : IDisposable
    {
        /// <summary>Default maximum retained connections per endpoint.</summary>
        public const int DefaultMaxConnectionsPerEndpoint = 32;

        private readonly TimeSpan _timeout;
        private readonly int _maxConnectionsPerEndpoint;
        private readonly ConcurrentDictionary<string, EndpointPool> _endpoints = new(StringComparer.Ordinal);
        private int _disposed;

        /// <summary>Creates a pool with a per-call timeout and a per-endpoint connection bound.</summary>
        /// <param name="timeout">Connect and response timeout.</param>
        /// <param name="maxConnectionsPerEndpoint">Maximum retained connections for one endpoint.</param>
        public OverviewPersistentRpc(TimeSpan timeout, int maxConnectionsPerEndpoint = DefaultMaxConnectionsPerEndpoint)
        {
            if (timeout <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(timeout), "RPC timeout must be positive.");
            }

            if (maxConnectionsPerEndpoint < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(maxConnectionsPerEndpoint), "RPC connection bound must be positive.");
            }

            _timeout = timeout;
            _maxConnectionsPerEndpoint = maxConnectionsPerEndpoint;
        }

        /// <summary>Sends one length-prefixed request and returns the response payload.</summary>
        /// <param name="endpoint">Catalogue-recorded <c>host:port</c> endpoint.</param>
        /// <param name="request">Encoded request body.</param>
        /// <param name="maxFrameBytes">Maximum accepted response frame body.</param>
        /// <param name="timeoutMessage">Timeout failure text that does not include credentials.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The response frame body.</returns>
        public async Task<byte[]> CallAsync(
            string endpoint,
            byte[] request,
            int maxFrameBytes,
            string timeoutMessage,
            CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
            ArgumentNullException.ThrowIfNull(request);
            ArgumentException.ThrowIfNullOrWhiteSpace(timeoutMessage);
            if (!OverviewMembershipEndpoint.TryParse(endpoint, out var host, out var port))
            {
                throw new InvalidOperationException("OverviewDB RPC endpoint is not a host:port value.");
            }

            var pool = _endpoints.GetOrAdd(endpoint, static (_, state) => new EndpointPool(state.Host, state.Port, state.Max), (Host: host, Port: port, Max: _maxConnectionsPerEndpoint));
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(_timeout);
            PooledConnection? connection = null;
            try
            {
                connection = await pool.RentAsync(timeoutCts.Token).ConfigureAwait(false);
                await WriteFrameAsync(connection.Stream, request, maxFrameBytes, timeoutCts.Token).ConfigureAwait(false);
                var payload = await ReadFrameAsync(connection.Stream, maxFrameBytes, timeoutCts.Token).ConfigureAwait(false);
                pool.Return(connection);
                connection = null;
                return payload;
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new IOException(timeoutMessage);
            }
            finally
            {
                if (connection is not null)
                {
                    pool.Discard(connection);
                }
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            foreach (var pair in _endpoints)
            {
                pair.Value.Dispose();
            }

            _endpoints.Clear();
        }

        private static async Task WriteFrameAsync(NetworkStream stream, byte[] payload, int maxFrameBytes, CancellationToken cancellationToken)
        {
            if (payload.Length is < 1 || payload.Length > maxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB RPC frame length is invalid.");
            }

            var prefix = new byte[4];
            BinaryPrimitives.WriteUInt32LittleEndian(prefix, (uint)payload.Length);
            await stream.WriteAsync(prefix, cancellationToken).ConfigureAwait(false);
            await stream.WriteAsync(payload, cancellationToken).ConfigureAwait(false);
            await stream.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        private static async Task<byte[]> ReadFrameAsync(NetworkStream stream, int maxFrameBytes, CancellationToken cancellationToken)
        {
            var prefix = new byte[4];
            await ReadExactAsync(stream, prefix, cancellationToken).ConfigureAwait(false);
            var length = BinaryPrimitives.ReadUInt32LittleEndian(prefix);
            if (length is < 1 || length > (uint)maxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB RPC frame length is invalid.");
            }

            var payload = new byte[length];
            await ReadExactAsync(stream, payload, cancellationToken).ConfigureAwait(false);
            return payload;
        }

        private static async Task ReadExactAsync(NetworkStream stream, byte[] buffer, CancellationToken cancellationToken)
        {
            var offset = 0;
            while (offset < buffer.Length)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), cancellationToken)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    throw new IOException("OverviewDB RPC connection closed before the frame completed.");
                }

                offset += read;
            }
        }

        private sealed class EndpointPool : IDisposable
        {
            private readonly string _host;
            private readonly int _port;
            private readonly int _max;
            private readonly ConcurrentBag<PooledConnection> _idle = [];
            private readonly SemaphoreSlim _slots;
            private int _disposed;

            public EndpointPool(string host, int port, int max)
            {
                _host = host;
                _port = port;
                _max = max;
                _slots = new SemaphoreSlim(max, max);
            }

            public async Task<PooledConnection> RentAsync(CancellationToken cancellationToken)
            {
                await _slots.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    while (_idle.TryTake(out var idle))
                    {
                        if (idle.IsUsable)
                        {
                            return idle;
                        }

                        idle.Dispose();
                    }

                    var client = new TcpClient();
                    try
                    {
                        await client.ConnectAsync(_host, _port, cancellationToken).ConfigureAwait(false);
                        return new PooledConnection(client);
                    }
                    catch
                    {
                        client.Dispose();
                        throw;
                    }
                }
                catch
                {
                    _slots.Release();
                    throw;
                }
            }

            public void Return(PooledConnection connection)
            {
                if (Volatile.Read(ref _disposed) == 1 || !connection.IsUsable)
                {
                    Discard(connection);
                    return;
                }

                _idle.Add(connection);
                _slots.Release();
            }

            public void Discard(PooledConnection connection)
            {
                connection.Dispose();
                _slots.Release();
            }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 1)
                {
                    return;
                }

                while (_idle.TryTake(out var idle))
                {
                    idle.Dispose();
                }

                _slots.Dispose();
            }
        }

        private sealed class PooledConnection : IDisposable
        {
            public PooledConnection(TcpClient client)
            {
                Client = client;
                Stream = client.GetStream();
            }

            public TcpClient Client { get; }

            public NetworkStream Stream { get; }

            /// <summary>
            /// Gets whether the pooled socket is still connected to a live peer.
            /// </summary>
            /// <remarks>
            /// <see cref="TcpClient.Connected"/> stays true after the remote process exits until a later
            /// read or write fails. A readable socket with no available bytes means the peer closed.
            /// </remarks>
            public bool IsUsable
            {
                get
                {
                    try
                    {
                        var socket = Client.Client;
                        if (socket is null || !socket.Connected)
                        {
                            return false;
                        }

                        return !(socket.Poll(0, SelectMode.SelectRead) && socket.Available == 0);
                    }
                    catch (SocketException)
                    {
                        return false;
                    }
                    catch (ObjectDisposedException)
                    {
                        return false;
                    }
                }
            }

            public void Dispose()
            {
                Stream.Dispose();
                Client.Dispose();
            }
        }
    }
}
