using System.Collections.Concurrent;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Process-local simulation of RabbitMQ exclusive-queue ownership for recording doubles.
    /// Shared across factories when tests model independent StorageService connections.
    /// </summary>
    /// <remarks>
    /// This is not a live broker. Cross-connection exclusivity assertions that use this table prove
    /// the test double's contract and the production declare flags; they do not substitute for a
    /// real RabbitMQ exclusive-queue integration test.
    /// </remarks>
    internal sealed class RecordingExclusiveQueueOwnershipTable
    {
        private readonly ConcurrentDictionary<string, RecordingStorageServerRabbitMqConnection> _owners =
            new(StringComparer.Ordinal);

        /// <summary>Claims <paramref name="queue"/> for <paramref name="owner"/> or throws when held elsewhere.</summary>
        public void ClaimExclusive(string queue, RecordingStorageServerRabbitMqConnection owner)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(queue);
            ArgumentNullException.ThrowIfNull(owner);

            while (true)
            {
                if (_owners.TryAdd(queue, owner))
                {
                    return;
                }

                if (_owners.TryGetValue(queue, out var existing) && ReferenceEquals(existing, owner))
                {
                    return;
                }

                throw new InvalidOperationException(
                    "RESOURCE_LOCKED - cannot declare exclusive queue '"
                    + queue
                    + "' because it is owned by another connection.");
            }
        }

        /// <summary>Releases every exclusive queue owned by <paramref name="owner"/>.</summary>
        public void ReleaseOwner(RecordingStorageServerRabbitMqConnection owner)
        {
            ArgumentNullException.ThrowIfNull(owner);
            foreach (var pair in _owners)
            {
                if (ReferenceEquals(pair.Value, owner))
                {
                    _owners.TryRemove(new KeyValuePair<string, RecordingStorageServerRabbitMqConnection>(pair.Key, owner));
                }
            }
        }

        /// <summary>True when <paramref name="queue"/> is currently exclusively owned.</summary>
        public bool IsHeld(string queue) =>
            !string.IsNullOrWhiteSpace(queue) && _owners.ContainsKey(queue);
    }

    /// <summary>Recording RabbitMQ factory for StorageServer advertisement publisher tests.</summary>
    internal sealed class RecordingStorageServerRabbitMqConnectionFactory : IRabbitMqConnectionFactory
    {
        private readonly List<RecordingStorageServerRabbitMqConnection> _connections = [];

        /// <summary>Creates a factory with a private exclusive-ownership table.</summary>
        public RecordingStorageServerRabbitMqConnectionFactory()
            : this(new RecordingExclusiveQueueOwnershipTable())
        {
        }

        /// <summary>Creates a factory that shares exclusive-ownership with peer factories.</summary>
        public RecordingStorageServerRabbitMqConnectionFactory(RecordingExclusiveQueueOwnershipTable exclusiveQueues)
        {
            ArgumentNullException.ThrowIfNull(exclusiveQueues);
            ExclusiveQueues = exclusiveQueues;
        }

        /// <summary>Shared exclusive-queue ownership table used by connections from this factory.</summary>
        public RecordingExclusiveQueueOwnershipTable ExclusiveQueues { get; }

        /// <summary>Most recently created connection.</summary>
        public RecordingStorageServerRabbitMqConnection? LastConnection =>
            _connections.Count == 0 ? null : _connections[^1];

        /// <summary>All connections created by this factory, in order.</summary>
        public IReadOnlyList<RecordingStorageServerRabbitMqConnection> Connections => _connections;

        public int ConnectCount { get; private set; }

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

        public Task<IRabbitMqConnection> ConnectAsync(
            RabbitMqOptions options,
            string connectionName,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);
            cancellationToken.ThrowIfCancellationRequested();
            ConnectCount++;
            var host = options.Hosts is { Length: > 0 } ? options.Hosts[0]! : "127.0.0.1";
            var connection = new RecordingStorageServerRabbitMqConnection(
                host,
                options.Port ?? 5672,
                string.IsNullOrWhiteSpace(options.VirtualHost) ? "/" : options.VirtualHost.Trim(),
                connectionName,
                ExclusiveQueues);
            _connections.Add(connection);
            return Task.FromResult<IRabbitMqConnection>(connection);
        }
    }

    internal sealed class RecordingStorageServerRabbitMqConnection : IRabbitMqConnection
    {
        private readonly RecordingExclusiveQueueOwnershipTable _exclusiveQueues;
        private int _disposed;

        public RecordingStorageServerRabbitMqConnection(
            string host,
            int port,
            string virtualHost,
            string clientProvidedName,
            RecordingExclusiveQueueOwnershipTable? exclusiveQueues = null)
        {
            Host = host;
            Port = port;
            VirtualHost = virtualHost;
            ClientProvidedName = clientProvidedName;
            _exclusiveQueues = exclusiveQueues ?? new RecordingExclusiveQueueOwnershipTable();
        }

        public bool IsOpen { get; set; } = true;

        public string Host { get; }

        public int Port { get; }

        public string VirtualHost { get; }

        public string ClientProvidedName { get; }

        public List<RecordingTopologyChannel> TopologyChannels { get; } = [];

        public List<RecordingManualAckChannel> ManualAckChannels { get; } = [];

        public List<RecordingPublishChannel> PublishChannels { get; } = [];

        /// <summary>Invoked before a confirmed publish is recorded. May throw or wait.</summary>
        public Func<RabbitMqConfirmedPublication, CancellationToken, Task>? BeforePublish { get; set; }

        public event EventHandler<RabbitMqConnectionLostEventArgs>? ConnectionLost
        {
            add { }
            remove { }
        }

        public event EventHandler<RabbitMqConnectionBlockedEventArgs>? ConnectionBlocked
        {
            add { }
            remove { }
        }

        public event EventHandler? ConnectionUnblocked
        {
            add { }
            remove { }
        }

        public Task<IRabbitMqTopologyChannel> CreateTopologyChannelAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var channel = new RecordingTopologyChannel(this, _exclusiveQueues);
            TopologyChannels.Add(channel);
            return Task.FromResult<IRabbitMqTopologyChannel>(channel);
        }

        public Task<IRabbitMqRpcChannel> CreateRpcChannelAsync(long generation, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IRabbitMqManualAckChannel> CreateManualAckChannelAsync(long generation, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var channel = new RecordingManualAckChannel(generation, this, _exclusiveQueues);
            ManualAckChannels.Add(channel);
            return Task.FromResult<IRabbitMqManualAckChannel>(channel);
        }

        public Task<IRabbitMqPublishChannel> CreatePublishChannelAsync(long generation, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var channel = new RecordingPublishChannel(generation, this);
            PublishChannels.Add(channel);
            return Task.FromResult<IRabbitMqPublishChannel>(channel);
        }

        public Task<IRabbitMqAsyncConfirmPublishChannel> CreateAsyncConfirmPublishChannelAsync(
            long generation,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return ValueTask.CompletedTask;
            }

            IsOpen = false;
            _exclusiveQueues.ReleaseOwner(this);
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class RecordingTopologyChannel : IRabbitMqTopologyChannel
    {
        private readonly RecordingStorageServerRabbitMqConnection? _connection;
        private readonly RecordingExclusiveQueueOwnershipTable? _exclusiveQueues;

        public RecordingTopologyChannel(
            RecordingStorageServerRabbitMqConnection? connection = null,
            RecordingExclusiveQueueOwnershipTable? exclusiveQueues = null)
        {
            _connection = connection;
            _exclusiveQueues = exclusiveQueues;
        }

        public List<(string Name, string Type, bool Durable, bool AutoDelete)> Exchanges { get; } = [];

        public List<(string Name, bool Durable, bool Exclusive, bool AutoDelete)> Queues { get; } = [];

        public int DisposeCount { get; private set; }

        public Task ExchangeDeclareAsync(
            string exchange,
            string type,
            bool durable,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Exchanges.Add((exchange, type, durable, autoDelete));
            return Task.CompletedTask;
        }

        public Task QueueDeclareAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (exclusive && _connection is not null && _exclusiveQueues is not null)
            {
                _exclusiveQueues.ClaimExclusive(queue, _connection);
            }

            Queues.Add((queue, durable, exclusive, autoDelete));
            return Task.CompletedTask;
        }

        public Task QueueBindAsync(
            string queue,
            string exchange,
            string routingKey,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        public Task<RabbitMqQueueStats> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(new RabbitMqQueueStats(MessageCount: 0, ConsumerCount: 0));
        }

        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class RecordingPublishChannel : IRabbitMqPublishChannel
    {
        private readonly RecordingStorageServerRabbitMqConnection? _connection;

        public RecordingPublishChannel(long generation, RecordingStorageServerRabbitMqConnection? connection = null)
        {
            Generation = generation;
            _connection = connection;
        }

        public long Generation { get; }

        public bool IsOpen { get; set; } = true;

        public event EventHandler<RabbitMqChannelFaultedEventArgs>? ChannelFaulted
        {
            add { }
            remove { }
        }

        public int DisposeCount { get; private set; }

        public List<RabbitMqConfirmedPublication> Publications { get; } = [];

        public Task PublishConfirmedAsync(
            string exchange,
            string routingKey,
            string messageId,
            string appId,
            string expiration,
            ReadOnlyMemory<byte> body,
            CancellationToken cancellationToken) =>
            PublishConfirmedAsync(
                new RabbitMqConfirmedPublication(
                    exchange,
                    routingKey,
                    messageId,
                    appId,
                    CorrelationId: null,
                    ContentType: null,
                    RequestIdHeader: null,
                    expiration,
                    Persistent: true,
                    Mandatory: true,
                    body),
                cancellationToken);

        public async Task PublishConfirmedAsync(
            RabbitMqConfirmedPublication publication,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(publication);
            cancellationToken.ThrowIfCancellationRequested();
            if (_connection?.BeforePublish is not null)
            {
                await _connection.BeforePublish(publication, cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            Publications.Add(publication with { Body = publication.Body.ToArray() });
        }

        public ValueTask DisposeAsync()
        {
            IsOpen = false;
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class RecordingManualAckChannel : IRabbitMqManualAckChannel
    {
        private readonly RecordingStorageServerRabbitMqConnection? _connection;
        private readonly RecordingExclusiveQueueOwnershipTable? _exclusiveQueues;

        public RecordingManualAckChannel(
            long generation,
            RecordingStorageServerRabbitMqConnection? connection = null,
            RecordingExclusiveQueueOwnershipTable? exclusiveQueues = null)
        {
            Generation = generation;
            _connection = connection;
            _exclusiveQueues = exclusiveQueues;
        }

        public long Generation { get; }

        public bool IsOpen { get; set; } = true;

        public event EventHandler<RabbitMqChannelFaultedEventArgs>? ChannelFaulted;

        public List<(string Name, string Type, bool Durable, bool AutoDelete)> Exchanges { get; } = [];

        public List<(string Name, bool Durable, bool Exclusive, bool AutoDelete, IReadOnlyDictionary<string, object?>? Arguments)> Queues { get; } = [];

        public List<(string Queue, string Exchange, string RoutingKey)> Bindings { get; } = [];

        public List<ulong> Acks { get; } = [];

        public List<(ulong DeliveryTag, bool Requeue)> Rejects { get; } = [];

        public List<(ulong DeliveryTag, bool Requeue)> Nacks { get; } = [];

        public Func<RabbitMqManualAckDelivery, Task>? DeliveryHandler { get; private set; }

        public string? ConsumedQueue { get; private set; }

        public ushort? PrefetchCount { get; private set; }

        public int ConsumeCount { get; private set; }

        public int CancelCount { get; private set; }

        public int DisposeCount { get; private set; }

        /// <summary>Raises <see cref="ChannelFaulted"/> for worker-failure tests.</summary>
        public void RaiseChannelFaulted(string reason = "test channel fault")
        {
            ChannelFaulted?.Invoke(
                this,
                new RabbitMqChannelFaultedEventArgs(RabbitMqChannelFaultKind.ChannelShutdown, reason));
        }

        public Task ExchangeDeclareAsync(
            string exchange,
            string type,
            bool durable,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Exchanges.Add((exchange, type, durable, autoDelete));
            return Task.CompletedTask;
        }

        public Task QueueDeclareAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (exclusive && _connection is not null && _exclusiveQueues is not null)
            {
                _exclusiveQueues.ClaimExclusive(queue, _connection);
            }

            Queues.Add((queue, durable, exclusive, autoDelete, arguments));
            return Task.CompletedTask;
        }

        public Task QueueBindAsync(
            string queue,
            string exchange,
            string routingKey,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Bindings.Add((queue, exchange, routingKey));
            return Task.CompletedTask;
        }

        public Task<string> BasicConsumeAsync(
            string queue,
            ushort prefetchCount,
            Func<RabbitMqManualAckDelivery, Task> onDelivery,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ConsumedQueue = queue;
            PrefetchCount = prefetchCount;
            ConsumeCount++;
            DeliveryHandler = onDelivery;
            return Task.FromResult("recording-manual-ack-consumer-" + ConsumeCount.ToString(System.Globalization.CultureInfo.InvariantCulture));
        }

        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            CancelCount++;
            return Task.CompletedTask;
        }

        public Task BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken)
        {
            Acks.Add(deliveryTag);
            return Task.CompletedTask;
        }

        public Task BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken)
        {
            Nacks.Add((deliveryTag, requeue));
            return Task.CompletedTask;
        }

        public Task BasicRejectAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken)
        {
            Rejects.Add((deliveryTag, requeue));
            return Task.CompletedTask;
        }

        public void Abort(string reason)
        {
            _ = reason;
            IsOpen = false;
        }

        public Task DeliverAsync(
            ulong deliveryTag,
            ReadOnlyMemory<byte> body,
            string correlationId,
            string replyTo,
            string? contentType = StorageArticleLookupWireProtocol.JsonContentType,
            string? exchange = null)
        {
            if (DeliveryHandler is null)
            {
                throw new InvalidOperationException("No consumer is registered.");
            }

            return DeliveryHandler(new RabbitMqManualAckDelivery(
                deliveryTag,
                body.ToArray(),
                correlationId,
                replyTo,
                contentType,
                RequestIdHeader: null,
                Redelivered: false,
                RoutingKey: string.Empty,
                Exchange: exchange ?? CacheFleetTopology.RequestsExchangeName,
                ConsumerTag: "recording-manual-ack-consumer",
                Generation));
        }

        public ValueTask DisposeAsync()
        {
            IsOpen = false;
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }
}
