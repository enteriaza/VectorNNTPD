using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.OverviewDbService.Tests.TestDoubles
{
    /// <summary>Offline RabbitMQ factory for OverviewDB host tests. Does not open a broker socket.</summary>
    internal sealed class FakeOverviewDbRabbitMqConnectionFactory : IRabbitMqConnectionFactory
    {
        private readonly List<FakeOverviewDbRabbitMqConnection> _connections = [];
        private int _nextConnectionId;

        /// <summary>Gets or sets an exception thrown by the next connect attempt.</summary>
        public Exception? ConnectException { get; set; }

        /// <summary>
        /// Copied onto each created connection as <see cref="FakeOverviewDbRabbitMqConnection.QueueDeclareException"/>.
        /// </summary>
        public Exception? QueueDeclareException { get; set; }

        /// <summary>Gets the number of connect attempts, including failures.</summary>
        public int ConnectCount { get; private set; }

        /// <summary>Gets the last opened fake connection, or <see langword="null"/> before the first success.</summary>
        public FakeOverviewDbRabbitMqConnection? LastConnection { get; private set; }

        /// <summary>Gets every connection opened by this factory.</summary>
        public IReadOnlyList<FakeOverviewDbRabbitMqConnection> Connections => _connections;

        /// <summary>Signaled when a topology queue declaration begins on any created connection.</summary>
        public TaskCompletionSource? QueueDeclareStarted { get; set; }

        /// <summary>When set, queue declaration waits on this source before completing.</summary>
        public TaskCompletionSource? BlockQueueDeclare { get; set; }

        /// <summary>Gets the highest number of overlapping queue declarations observed across connections.</summary>
        public int MaxConcurrentQueueDeclares { get; private set; }

        /// <summary>Records one in-flight declaration and updates <see cref="MaxConcurrentQueueDeclares"/>.</summary>
        internal void ObserveConcurrentDeclare(int current)
        {
            if (current > MaxConcurrentQueueDeclares)
            {
                MaxConcurrentQueueDeclares = current;
            }
        }

        /// <inheritdoc />
        public Task<IRabbitMqConnection> ConnectAsync(
            RabbitMqRuntimeOptions runtime,
            string connectionName,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(runtime);
            return ConnectAsync(
                new RabbitMqOptions
                {
                    Hosts = [.. runtime.Hosts],
                    Port = runtime.Port,
                    Username = runtime.Username,
                    Password = runtime.Password,
                    VirtualHost = runtime.VirtualHost,
                    EnableSsl = runtime.EnableSsl,
                },
                connectionName,
                cancellationToken);
        }

        /// <inheritdoc />
        public Task<IRabbitMqConnection> ConnectAsync(
            RabbitMqOptions options,
            string connectionName,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);
            cancellationToken.ThrowIfCancellationRequested();
            ConnectCount++;
            if (ConnectException is not null)
            {
                throw ConnectException;
            }

            var host = options.Hosts is { Length: > 0 } ? options.Hosts[0]! : "127.0.0.1";
            var connection = new FakeOverviewDbRabbitMqConnection(
                this,
                Interlocked.Increment(ref _nextConnectionId),
                host,
                options.Port ?? 5672,
                string.IsNullOrWhiteSpace(options.VirtualHost) ? "/" : options.VirtualHost.Trim(),
                connectionName)
            {
                QueueDeclareException = QueueDeclareException,
            };
            LastConnection = connection;
            _connections.Add(connection);
            return Task.FromResult<IRabbitMqConnection>(connection);
        }
    }

    /// <summary>Recorded queue declaration used by topology compatibility tests.</summary>
    internal sealed record FakeOverviewDbQueueDeclaration(
        string Name,
        bool Durable,
        bool Exclusive,
        bool AutoDelete,
        IReadOnlyDictionary<string, object?>? Arguments);

    /// <summary>Fake AMQP connection that can raise <see cref="ConnectionLost"/> for recovery tests.</summary>
    internal sealed class FakeOverviewDbRabbitMqConnection : IRabbitMqConnection
    {
        private readonly FakeOverviewDbRabbitMqConnectionFactory _factory;
        private readonly List<FakeOverviewDbTopologyChannel> _topologyChannels = [];
        private readonly List<FakeOverviewDbQueueDeclaration> _queueDeclarations = [];
        private int _inFlightQueueDeclares;

        /// <summary>Creates an open fake connection.</summary>
        public FakeOverviewDbRabbitMqConnection(
            FakeOverviewDbRabbitMqConnectionFactory factory,
            int connectionId,
            string host,
            int port,
            string virtualHost,
            string clientProvidedName)
        {
            _factory = factory;
            ConnectionId = connectionId;
            Host = host;
            Port = port;
            VirtualHost = virtualHost;
            ClientProvidedName = clientProvidedName;
        }

        /// <summary>Gets a factory-assigned identifier unique to this connection instance.</summary>
        public int ConnectionId { get; }

        /// <inheritdoc />
        public bool IsOpen { get; private set; } = true;

        /// <inheritdoc />
        public string Host { get; }

        /// <inheritdoc />
        public string VirtualHost { get; }

        /// <inheritdoc />
        public int Port { get; }

        /// <inheritdoc />
        public string ClientProvidedName { get; }

        /// <summary>Gets the number of dispose calls.</summary>
        public int DisposeCount { get; private set; }

        /// <summary>Gets or sets an exception thrown by the next queue declaration.</summary>
        public Exception? QueueDeclareException { get; set; }

        /// <summary>Gets topology channels created on this connection.</summary>
        public IReadOnlyList<FakeOverviewDbTopologyChannel> TopologyChannels => _topologyChannels;

        /// <summary>Gets queue declarations issued on this connection.</summary>
        public IReadOnlyList<FakeOverviewDbQueueDeclaration> QueueDeclarations => _queueDeclarations;

        /// <summary>Gets the number of exchange declarations issued on this connection.</summary>
        public int ExchangeDeclareCount { get; private set; }

        /// <summary>Gets the number of queue bindings issued on this connection.</summary>
        public int QueueBindCount { get; private set; }

        /// <summary>Gets the number of queue delete attempts. Topology declaration must leave this at zero.</summary>
        public int QueueDeleteCount { get; private set; }

        /// <inheritdoc />
        public event EventHandler<RabbitMqConnectionLostEventArgs>? ConnectionLost;

        /// <inheritdoc />
        public event EventHandler<RabbitMqConnectionBlockedEventArgs>? ConnectionBlocked
        {
            add { }
            remove { }
        }

        /// <inheritdoc />
        public event EventHandler? ConnectionUnblocked
        {
            add { }
            remove { }
        }

        /// <summary>Marks the connection closed and raises <see cref="ConnectionLost"/>.</summary>
        public void SimulateLost()
        {
            IsOpen = false;
            ConnectionLost?.Invoke(this, new RabbitMqConnectionLostEventArgs(320, "unit-test-loss", "peer"));
        }

        /// <inheritdoc />
        public Task<IRabbitMqTopologyChannel> CreateTopologyChannelAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsOpen)
            {
                throw new InvalidOperationException("Cannot create a topology channel on a closed connection.");
            }

            var channel = new FakeOverviewDbTopologyChannel(this);
            _topologyChannels.Add(channel);
            return Task.FromResult<IRabbitMqTopologyChannel>(channel);
        }

        /// <inheritdoc />
        public Task<IRabbitMqRpcChannel> CreateRpcChannelAsync(long generation, CancellationToken cancellationToken) =>
            throw new NotSupportedException("OverviewDB topology tests do not open RPC channels.");

        /// <inheritdoc />
        public Task<IRabbitMqManualAckChannel> CreateManualAckChannelAsync(
            long generation,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsOpen)
            {
                throw new InvalidOperationException("Cannot create a consume channel on a closed connection.");
            }

            return Task.FromResult<IRabbitMqManualAckChannel>(new FakeOverviewDbManualAckChannel(generation));
        }

        /// <inheritdoc />
        public Task<IRabbitMqPublishChannel> CreatePublishChannelAsync(
            long generation,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsOpen)
            {
                throw new InvalidOperationException("Cannot create a publish channel on a closed connection.");
            }

            return Task.FromResult<IRabbitMqPublishChannel>(new FakeOverviewDbPublishChannel(generation));
        }

        /// <inheritdoc />
        public Task<IRabbitMqAsyncConfirmPublishChannel> CreateAsyncConfirmPublishChannelAsync(
            long generation,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("OverviewDB topology tests do not open async-confirm channels.");

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            IsOpen = false;
            return ValueTask.CompletedTask;
        }

        internal async Task DeclareQueueAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            var inFlight = Interlocked.Increment(ref _inFlightQueueDeclares);
            _factory.ObserveConcurrentDeclare(inFlight);
            try
            {
                _factory.QueueDeclareStarted?.TrySetResult();
                var block = _factory.BlockQueueDeclare;
                if (block is not null)
                {
                    await block.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                cancellationToken.ThrowIfCancellationRequested();
                if (!IsOpen)
                {
                    throw new InvalidOperationException("Queue declaration used a closed connection.");
                }

                if (QueueDeclareException is not null)
                {
                    throw QueueDeclareException;
                }

                _queueDeclarations.Add(
                    new FakeOverviewDbQueueDeclaration(
                        queue,
                        durable,
                        exclusive,
                        autoDelete,
                        arguments is null
                            ? null
                            : new Dictionary<string, object?>(arguments, StringComparer.Ordinal)));
            }
            finally
            {
                Interlocked.Decrement(ref _inFlightQueueDeclares);
            }
        }

        internal void RecordExchangeDeclare() => ExchangeDeclareCount++;

        internal void RecordQueueBind() => QueueBindCount++;
    }

    /// <summary>Recording topology channel owned by OverviewDB declaration tests.</summary>
    internal sealed class FakeOverviewDbTopologyChannel : IRabbitMqTopologyChannel
    {
        private readonly FakeOverviewDbRabbitMqConnection _connection;
        private int _disposed;

        /// <summary>Creates a channel bound to <paramref name="connection"/>.</summary>
        public FakeOverviewDbTopologyChannel(FakeOverviewDbRabbitMqConnection connection) =>
            _connection = connection;

        /// <summary>Gets the connection that created this channel.</summary>
        public FakeOverviewDbRabbitMqConnection Connection => _connection;

        /// <summary>Gets the number of dispose calls.</summary>
        public int DisposeCount { get; private set; }

        /// <inheritdoc />
        public Task ExchangeDeclareAsync(
            string exchange,
            string type,
            bool durable,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            _ = exchange;
            _ = type;
            _ = durable;
            _ = autoDelete;
            _ = arguments;
            cancellationToken.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            _connection.RecordExchangeDeclare();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task QueueDeclareAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            return _connection.DeclareQueueAsync(
                queue,
                durable,
                exclusive,
                autoDelete,
                arguments,
                cancellationToken);
        }

        /// <inheritdoc />
        public Task<RabbitMqQueueStats> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken)
        {
            _ = queue;
            cancellationToken.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            return Task.FromResult(new RabbitMqQueueStats(0, 0));
        }

        /// <inheritdoc />
        public Task QueueBindAsync(
            string queue,
            string exchange,
            string routingKey,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            _ = queue;
            _ = exchange;
            _ = routingKey;
            _ = arguments;
            cancellationToken.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            _connection.RecordQueueBind();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return ValueTask.CompletedTask;
            }

            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>Offline manual-ack channel used so host tests can start the numbering consumer.</summary>
    internal sealed class FakeOverviewDbManualAckChannel(long generation) : IRabbitMqManualAckChannel
    {
        private int _disposed;
        private int _consumeCount;

        /// <inheritdoc />
        public long Generation { get; } = generation;

        /// <inheritdoc />
        public bool IsOpen { get; private set; } = true;

        /// <inheritdoc />
        public event EventHandler<RabbitMqChannelFaultedEventArgs>? ChannelFaulted
        {
            add { }
            remove { }
        }

        /// <inheritdoc />
        public Task ExchangeDeclareAsync(
            string exchange,
            string type,
            bool durable,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            _ = exchange;
            _ = type;
            _ = durable;
            _ = autoDelete;
            _ = arguments;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task QueueDeclareAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            _ = queue;
            _ = durable;
            _ = exclusive;
            _ = autoDelete;
            _ = arguments;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task QueueBindAsync(
            string queue,
            string exchange,
            string routingKey,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            _ = queue;
            _ = exchange;
            _ = routingKey;
            _ = arguments;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task<string> BasicConsumeAsync(
            string queue,
            ushort prefetchCount,
            Func<RabbitMqManualAckDelivery, Task> onDelivery,
            CancellationToken cancellationToken)
        {
            _ = queue;
            _ = prefetchCount;
            ArgumentNullException.ThrowIfNull(onDelivery);
            cancellationToken.ThrowIfCancellationRequested();
            _consumeCount++;
            return Task.FromResult("overviewdb-fake-" + Generation + "-" + _consumeCount);
        }

        /// <inheritdoc />
        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken)
        {
            _ = consumerTag;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken)
        {
            _ = deliveryTag;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken)
        {
            _ = deliveryTag;
            _ = requeue;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task BasicRejectAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken)
        {
            _ = deliveryTag;
            _ = requeue;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public void Abort(string reason)
        {
            _ = reason;
            IsOpen = false;
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return ValueTask.CompletedTask;
            }

            IsOpen = false;
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>Offline confirm channel used so host tests can start the numbering consumer.</summary>
    internal sealed class FakeOverviewDbPublishChannel(long generation) : IRabbitMqPublishChannel
    {
        private int _disposed;

        /// <inheritdoc />
        public long Generation { get; } = generation;

        /// <inheritdoc />
        public bool IsOpen { get; private set; } = true;

        /// <inheritdoc />
        public event EventHandler<RabbitMqChannelFaultedEventArgs>? ChannelFaulted
        {
            add { }
            remove { }
        }

        /// <inheritdoc />
        public Task PublishConfirmedAsync(RabbitMqConfirmedPublication publication, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(publication);
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task PublishConfirmedAsync(
            string exchange,
            string routingKey,
            string messageId,
            string appId,
            string expiration,
            ReadOnlyMemory<byte> body,
            CancellationToken cancellationToken)
        {
            _ = exchange;
            _ = routingKey;
            _ = messageId;
            _ = appId;
            _ = expiration;
            _ = body;
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return ValueTask.CompletedTask;
            }

            IsOpen = false;
            return ValueTask.CompletedTask;
        }
    }
}
