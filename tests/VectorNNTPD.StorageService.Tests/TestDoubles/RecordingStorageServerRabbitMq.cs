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
        /// <summary>
        /// Verifies owners.
        /// </summary>
        /// <param name="Ordinal">The Ordinal argument.</param>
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
            using var loopEnumerator79 = (_owners).GetEnumerator();
            while (loopEnumerator79.MoveNext())
            {
                var pair = loopEnumerator79.Current;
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
        /// <summary>
        /// When <see langword="true"/>, recording connections/channels complete AMQP-style calls even
        /// if the token is cancelled (models an already-issued broker RPC that finishes after shutdown).
        /// </summary>
        public bool IgnoreAmqpCancellation
        {
            get => _ignoreAmqpCancellation;
            set
            {
                _ignoreAmqpCancellation = value;
                foreach (var connection in _connections)
                {
                    connection.SetIgnoreAmqpCancellation(value);
                }
            }
        }

        /// <summary>Backing field for <see cref="IgnoreAmqpCancellation"/>.</summary>
        private bool _ignoreAmqpCancellation;

        /// <summary>
        /// Verifies connections.
        /// </summary>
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

        /// <summary>
        /// Exposes ConnectCount for test assertions and scripting.
        /// </summary>
        public int ConnectCount { get; private set; }

        /// <summary>
        /// Verifies connect.
        /// </summary>
        /// <param name="runtime">Canonical StorageServer runtime options.</param>
        /// <param name="connectionName">The connectionName argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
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

        /// <summary>
        /// Verifies connect.
        /// </summary>
        /// <param name="options">The options argument.</param>
        /// <param name="connectionName">The connectionName argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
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
            connection.SetIgnoreAmqpCancellation(_ignoreAmqpCancellation);
            _connections.Add(connection);
            return Task.FromResult<IRabbitMqConnection>(connection);
        }
    }

    /// <summary>
    /// RecordingStorageServerRabbitMqConnection test support type.
    /// </summary>
    internal sealed class RecordingStorageServerRabbitMqConnection : IRabbitMqConnection
    {
        /// <summary>
        /// When <see langword="true"/>, channel create and AMQP calls ignore token cancellation.
        /// </summary>
        public bool IgnoreAmqpCancellation { get; private set; }

        /// <summary>Applies <see cref="IgnoreAmqpCancellation"/> to this connection and existing channels.</summary>
        public void SetIgnoreAmqpCancellation(bool value)
        {
            IgnoreAmqpCancellation = value;
            foreach (var channel in ManualAckChannels)
            {
                channel.IgnoreAmqpCancellation = value;
            }

            foreach (var channel in TopologyChannels)
            {
                channel.IgnoreAmqpCancellation = value;
            }
        }

        /// <summary>
        /// Verifies exclusive queues.
        /// </summary>
        private readonly RecordingExclusiveQueueOwnershipTable _exclusiveQueues;
        /// <summary>
        /// Verifies disposed.
        /// </summary>
        private int _disposed;

        /// <summary>
        /// Creates a RecordingStorageServerRabbitMqConnection instance for the surrounding test scenario.
        /// </summary>
        /// <param name="host">The host argument.</param>
        /// <param name="port">The port argument.</param>
        /// <param name="virtualHost">The virtualHost argument.</param>
        /// <param name="clientProvidedName">The clientProvidedName argument.</param>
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

        /// <summary>
        /// Exposes IsOpen for test assertions and scripting.
        /// </summary>
        public bool IsOpen { get; set; } = true;

        /// <summary>
        /// Exposes Host for test assertions and scripting.
        /// </summary>
        public string Host { get; }

        /// <summary>
        /// Exposes Port for test assertions and scripting.
        /// </summary>
        public int Port { get; }

        /// <summary>
        /// Exposes VirtualHost for test assertions and scripting.
        /// </summary>
        public string VirtualHost { get; }

        /// <summary>
        /// Exposes ClientProvidedName for test assertions and scripting.
        /// </summary>
        public string ClientProvidedName { get; }

        /// <summary>
        /// Exposes TopologyChannels for test assertions and scripting.
        /// </summary>
        public List<RecordingTopologyChannel> TopologyChannels { get; } = [];

        /// <summary>
        /// Exposes ManualAckChannels for test assertions and scripting.
        /// </summary>
        public List<RecordingManualAckChannel> ManualAckChannels { get; } = [];

        /// <summary>
        /// Exposes PublishChannels for test assertions and scripting.
        /// </summary>
        public List<RecordingPublishChannel> PublishChannels { get; } = [];

        /// <summary>Invoked before a confirmed publish is recorded. May throw or wait.</summary>
        public Func<RabbitMqConfirmedPublication, CancellationToken, Task>? BeforePublish { get; set; }

        /// <summary>
        /// Supports ConnectionLost for the surrounding StorageService test.
        /// </summary>
        public event EventHandler<RabbitMqConnectionLostEventArgs>? ConnectionLost
        {
            add { }
            remove { }
        }

        /// <summary>
        /// Supports ConnectionBlocked for the surrounding StorageService test.
        /// </summary>
        public event EventHandler<RabbitMqConnectionBlockedEventArgs>? ConnectionBlocked
        {
            add { }
            remove { }
        }

        /// <summary>
        /// Supports ConnectionUnblocked for the surrounding StorageService test.
        /// </summary>
        public event EventHandler? ConnectionUnblocked
        {
            add { }
            remove { }
        }

        /// <summary>
        /// Verifies create topology channel.
        /// </summary>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqTopologyChannel> CreateTopologyChannelAsync(CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            var channel = new RecordingTopologyChannel(this, _exclusiveQueues)
            {
                IgnoreAmqpCancellation = IgnoreAmqpCancellation,
            };
            TopologyChannels.Add(channel);
            return Task.FromResult<IRabbitMqTopologyChannel>(channel);
        }

        /// <summary>
        /// Verifies create rpc channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqRpcChannel> CreateRpcChannelAsync(long generation, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        /// <summary>
        /// Verifies create manual ack channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqManualAckChannel> CreateManualAckChannelAsync(long generation, CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            var channel = new RecordingManualAckChannel(generation, this, _exclusiveQueues)
            {
                IgnoreAmqpCancellation = IgnoreAmqpCancellation,
            };
            ManualAckChannels.Add(channel);
            return Task.FromResult<IRabbitMqManualAckChannel>(channel);
        }

        /// <summary>Honours cancellation unless <see cref="IgnoreAmqpCancellation"/> is set.</summary>
        private void ThrowIfCancellationRequestedUnlessIgnored(CancellationToken cancellationToken)
        {
            if (!IgnoreAmqpCancellation)
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
        }

        /// <summary>
        /// Verifies create publish channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqPublishChannel> CreatePublishChannelAsync(long generation, CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            var channel = new RecordingPublishChannel(generation, this);
            PublishChannels.Add(channel);
            return Task.FromResult<IRabbitMqPublishChannel>(channel);
        }

        /// <summary>
        /// Verifies create confirm publish channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqAsyncConfirmPublishChannel> CreateAsyncConfirmPublishChannelAsync(
            long generation,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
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

    /// <summary>
    /// RecordingTopologyChannel test support type.
    /// </summary>
    internal sealed class RecordingTopologyChannel : IRabbitMqTopologyChannel
    {
        /// <summary>
        /// Verifies connection.
        /// </summary>
        private readonly RecordingStorageServerRabbitMqConnection? _connection;
        /// <summary>
        /// Verifies exclusive queues.
        /// </summary>
        private readonly RecordingExclusiveQueueOwnershipTable? _exclusiveQueues;

        /// <summary>
        /// Creates a RecordingTopologyChannel instance for the surrounding test scenario.
        /// </summary>
        public RecordingTopologyChannel(
            RecordingStorageServerRabbitMqConnection? connection = null,
            RecordingExclusiveQueueOwnershipTable? exclusiveQueues = null)
        {
            _connection = connection;
            _exclusiveQueues = exclusiveQueues;
        }

        /// <summary>
        /// When <see langword="true"/>, declare/bind complete even if the token is cancelled.
        /// </summary>
        public bool IgnoreAmqpCancellation { get; set; }

        /// <summary>Recorded exchange declare calls on this topology channel.</summary>
        public List<(string Name, string Type, bool Durable, bool AutoDelete)> Exchanges { get; } = [];

        /// <summary>Recorded queue declare calls on this topology channel.</summary>
        public List<(string Name, bool Durable, bool Exclusive, bool AutoDelete)> Queues { get; } = [];

        /// <summary>
        /// Exposes DisposeCount for test assertions and scripting.
        /// </summary>
        public int DisposeCount { get; private set; }

        /// <summary>
        /// Verifies exchange declare.
        /// </summary>
        /// <param name="exchange">The exchange argument.</param>
        /// <param name="type">The type argument.</param>
        /// <param name="durable">The durable argument.</param>
        /// <param name="autoDelete">The autoDelete argument.</param>
        /// <param name="arguments">The arguments argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task ExchangeDeclareAsync(
            string exchange,
            string type,
            bool durable,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            Exchanges.Add((exchange, type, durable, autoDelete));
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies queue declare.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="durable">The durable argument.</param>
        /// <param name="exclusive">The exclusive argument.</param>
        /// <param name="autoDelete">The autoDelete argument.</param>
        /// <param name="arguments">The arguments argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task QueueDeclareAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            if (exclusive && _connection is not null && _exclusiveQueues is not null)
            {
                _exclusiveQueues.ClaimExclusive(queue, _connection);
            }

            Queues.Add((queue, durable, exclusive, autoDelete));
            return Task.CompletedTask;
        }

        /// <summary>Honours cancellation unless <see cref="IgnoreAmqpCancellation"/> is set.</summary>
        private void ThrowIfCancellationRequestedUnlessIgnored(CancellationToken cancellationToken)
        {
            if (!IgnoreAmqpCancellation)
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
        }

        /// <summary>
        /// Verifies queue bind.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="exchange">The exchange argument.</param>
        /// <param name="routingKey">The routingKey argument.</param>
        /// <param name="arguments">The arguments argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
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

        /// <summary>
        /// Verifies queue declare passive.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<RabbitMqQueueStats> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(new RabbitMqQueueStats(MessageCount: 0, ConsumerCount: 0));
        }

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// RecordingPublishChannel test support type.
    /// </summary>
    internal sealed class RecordingPublishChannel : IRabbitMqPublishChannel
    {
        /// <summary>
        /// Verifies connection.
        /// </summary>
        private readonly RecordingStorageServerRabbitMqConnection? _connection;

        /// <summary>
        /// Creates a RecordingPublishChannel instance for the surrounding test scenario.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        public RecordingPublishChannel(long generation, RecordingStorageServerRabbitMqConnection? connection = null)
        {
            Generation = generation;
            _connection = connection;
        }

        /// <summary>
        /// Exposes Generation for test assertions and scripting.
        /// </summary>
        public long Generation { get; }

        /// <summary>
        /// Exposes IsOpen for test assertions and scripting.
        /// </summary>
        public bool IsOpen { get; set; } = true;

        /// <summary>
        /// Supports ChannelFaulted for the surrounding StorageService test.
        /// </summary>
        public event EventHandler<RabbitMqChannelFaultedEventArgs>? ChannelFaulted
        {
            add { }
            remove { }
        }

        /// <summary>
        /// Exposes DisposeCount for test assertions and scripting.
        /// </summary>
        public int DisposeCount { get; private set; }

        /// <summary>
        /// Exposes Publications for test assertions and scripting.
        /// </summary>
        public List<RabbitMqConfirmedPublication> Publications { get; } = [];

        /// <summary>Most recent cancellation token observed by <see cref="PublishConfirmedAsync"/>.</summary>
        public CancellationToken LastPublishToken { get; private set; }

        /// <summary>How many times <see cref="PublishConfirmedAsync"/> was entered.</summary>
        public int PublishAttemptCount { get; private set; }

        /// <summary>
        /// Verifies publish confirmed.
        /// </summary>
        /// <param name="exchange">The exchange argument.</param>
        /// <param name="routingKey">The routingKey argument.</param>
        /// <param name="messageId">The messageId argument.</param>
        /// <param name="appId">The appId argument.</param>
        /// <param name="expiration">The expiration argument.</param>
        /// <param name="body">The body argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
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

        /// <summary>
        /// Verifies publish confirmed.
        /// </summary>
        /// <param name="publication">Confirmed AMQP publication under inspection.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public async Task PublishConfirmedAsync(
            RabbitMqConfirmedPublication publication,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(publication);
            PublishAttemptCount++;
            LastPublishToken = cancellationToken;
            cancellationToken.ThrowIfCancellationRequested();
            if (_connection?.BeforePublish is not null)
            {
                await _connection.BeforePublish(publication, cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            Publications.Add(publication with { Body = publication.Body.ToArray() });
        }

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync()
        {
            IsOpen = false;
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// RecordingManualAckChannel test support type.
    /// </summary>
    internal sealed class RecordingManualAckChannel : IRabbitMqManualAckChannel
    {
        /// <summary>
        /// Verifies connection.
        /// </summary>
        private readonly RecordingStorageServerRabbitMqConnection? _connection;
        /// <summary>
        /// Verifies exclusive queues.
        /// </summary>
        private readonly RecordingExclusiveQueueOwnershipTable? _exclusiveQueues;

        /// <summary>
        /// Creates a RecordingManualAckChannel instance for the surrounding test scenario.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        public RecordingManualAckChannel(
            long generation,
            RecordingStorageServerRabbitMqConnection? connection = null,
            RecordingExclusiveQueueOwnershipTable? exclusiveQueues = null)
        {
            Generation = generation;
            _connection = connection;
            _exclusiveQueues = exclusiveQueues;
        }

        /// <summary>
        /// When <see langword="true"/>, declare/bind/consume complete even if the token is cancelled.
        /// </summary>
        public bool IgnoreAmqpCancellation { get; set; }

        /// <summary>
        /// Exposes Generation for test assertions and scripting.
        /// </summary>
        public long Generation { get; }

        /// <summary>
        /// Exposes IsOpen for test assertions and scripting.
        /// </summary>
        public bool IsOpen { get; set; } = true;

        /// <summary>
        /// Exposes ChannelFaulted for test assertions and scripting.
        /// </summary>
        public event EventHandler<RabbitMqChannelFaultedEventArgs>? ChannelFaulted;

        /// <summary>Recorded exchange declare calls on this consumer channel.</summary>
        public List<(string Name, string Type, bool Durable, bool AutoDelete)> Exchanges { get; } = [];

        /// <summary>Recorded queue declare calls on this consumer channel.</summary>
        public List<(string Name, bool Durable, bool Exclusive, bool AutoDelete, IReadOnlyDictionary<string, object?>? Arguments)> Queues { get; } = [];

        /// <summary>Recorded queue-to-exchange bindings on this consumer channel.</summary>
        public List<(string Queue, string Exchange, string RoutingKey)> Bindings { get; } = [];

        /// <summary>
        /// Exposes Acks for test assertions and scripting.
        /// </summary>
        public List<ulong> Acks { get; } = [];

        /// <summary>Recorded basic.reject calls with delivery tag and requeue flag.</summary>
        public List<(ulong DeliveryTag, bool Requeue)> Rejects { get; } = [];

        /// <summary>Recorded basic.nack calls with delivery tag and requeue flag.</summary>
        public List<(ulong DeliveryTag, bool Requeue)> Nacks { get; } = [];

        /// <summary>
        /// Verifies delivery handler.
        /// </summary>
        public Func<RabbitMqManualAckDelivery, Task>? DeliveryHandler { get; private set; }

        /// <summary>
        /// Exposes ConsumedQueue for test assertions and scripting.
        /// </summary>
        public string? ConsumedQueue { get; private set; }

        /// <summary>
        /// Exposes PrefetchCount for test assertions and scripting.
        /// </summary>
        public ushort? PrefetchCount { get; private set; }

        /// <summary>
        /// Exposes ConsumeCount for test assertions and scripting.
        /// </summary>
        public int ConsumeCount { get; private set; }

        /// <summary>
        /// Exposes CancelCount for test assertions and scripting.
        /// </summary>
        public int CancelCount { get; private set; }

        /// <summary>
        /// Exposes DisposeCount for test assertions and scripting.
        /// </summary>
        public int DisposeCount { get; private set; }

        /// <summary>Raises <see cref="ChannelFaulted"/> for worker-failure tests.</summary>
        public void RaiseChannelFaulted(string reason = "test channel fault")
        {
            ChannelFaulted?.Invoke(
                this,
                new RabbitMqChannelFaultedEventArgs(RabbitMqChannelFaultKind.ChannelShutdown, reason));
        }

        /// <summary>
        /// Verifies exchange declare.
        /// </summary>
        /// <param name="exchange">The exchange argument.</param>
        /// <param name="type">The type argument.</param>
        /// <param name="durable">The durable argument.</param>
        /// <param name="autoDelete">The autoDelete argument.</param>
        /// <param name="arguments">The arguments argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task ExchangeDeclareAsync(
            string exchange,
            string type,
            bool durable,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            Exchanges.Add((exchange, type, durable, autoDelete));
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies queue declare.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="durable">The durable argument.</param>
        /// <param name="exclusive">The exclusive argument.</param>
        /// <param name="autoDelete">The autoDelete argument.</param>
        /// <param name="arguments">The arguments argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task QueueDeclareAsync(
            string queue,
            bool durable,
            bool exclusive,
            bool autoDelete,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            if (exclusive && _connection is not null && _exclusiveQueues is not null)
            {
                _exclusiveQueues.ClaimExclusive(queue, _connection);
            }

            Queues.Add((queue, durable, exclusive, autoDelete, arguments));
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies queue bind.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="exchange">The exchange argument.</param>
        /// <param name="routingKey">The routingKey argument.</param>
        /// <param name="arguments">The arguments argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task QueueBindAsync(
            string queue,
            string exchange,
            string routingKey,
            IReadOnlyDictionary<string, object?>? arguments,
            CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            Bindings.Add((queue, exchange, routingKey));
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies basic consume.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="prefetchCount">The prefetchCount argument.</param>
        /// <param name="onDelivery">The onDelivery argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<string> BasicConsumeAsync(
            string queue,
            ushort prefetchCount,
            Func<RabbitMqManualAckDelivery, Task> onDelivery,
            CancellationToken cancellationToken)
        {
            ThrowIfCancellationRequestedUnlessIgnored(cancellationToken);
            ConsumedQueue = queue;
            PrefetchCount = prefetchCount;
            ConsumeCount++;
            DeliveryHandler = onDelivery;
            return Task.FromResult("recording-manual-ack-consumer-" + ConsumeCount.ToString(System.Globalization.CultureInfo.InvariantCulture));
        }

        /// <summary>
        /// Verifies basic cancel.
        /// </summary>
        /// <param name="consumerTag">The consumerTag argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken)
        {
            // Cancel during dispose must still run after shutdown cancellation.
            CancelCount++;
            return Task.CompletedTask;
        }

        /// <summary>Honours cancellation unless <see cref="IgnoreAmqpCancellation"/> is set.</summary>
        private void ThrowIfCancellationRequestedUnlessIgnored(CancellationToken cancellationToken)
        {
            if (!IgnoreAmqpCancellation)
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
        }

        /// <summary>
        /// Verifies basic ack.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken)
        {
            Acks.Add(deliveryTag);
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies basic nack.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="requeue">The requeue argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken)
        {
            Nacks.Add((deliveryTag, requeue));
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies basic reject.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="requeue">The requeue argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicRejectAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken)
        {
            Rejects.Add((deliveryTag, requeue));
            return Task.CompletedTask;
        }

        /// <summary>
        /// Verifies abort.
        /// </summary>
        /// <param name="reason">The reason argument.</param>
        public void Abort(string reason)
        {
            _ = reason;
            IsOpen = false;
        }

        /// <summary>
        /// Verifies deliver.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="body">The body argument.</param>
        /// <param name="correlationId">The correlationId argument.</param>
        /// <param name="replyTo">The replyTo argument.</param>
        /// <param name="JsonContentType">The JsonContentType argument.</param>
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

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync()
        {
            IsOpen = false;
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }
}
