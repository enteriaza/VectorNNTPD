using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{

    /// <summary>Minimal offline RabbitMQ factory for StorageServer host composition tests.</summary>
    internal sealed class FakeStorageServerRabbitMqConnectionFactory : IRabbitMqConnectionFactory
    {
        /// <summary>Gets the number of successful connects.</summary>
        public int ConnectCount { get; private set; }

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
            var host = options.Hosts is { Length: > 0 } ? options.Hosts[0]! : "127.0.0.1";
            return Task.FromResult<IRabbitMqConnection>(
                new FakeStorageServerRabbitMqConnection(
                    host,
                    options.Port ?? 5672,
                    string.IsNullOrWhiteSpace(options.VirtualHost) ? "/" : options.VirtualHost.Trim(),
                    connectionName));
        }
    }

    /// <summary>
    /// FakeStorageServerRabbitMqConnection test support type.
    /// </summary>
    internal sealed class FakeStorageServerRabbitMqConnection : IRabbitMqConnection
    {
        /// <summary>
        /// Creates a FakeStorageServerRabbitMqConnection instance for the surrounding test scenario.
        /// </summary>
        /// <param name="host">The host argument.</param>
        /// <param name="port">The port argument.</param>
        /// <param name="virtualHost">The virtualHost argument.</param>
        /// <param name="clientProvidedName">The clientProvidedName argument.</param>
        public FakeStorageServerRabbitMqConnection(string host, int port, string virtualHost, string clientProvidedName)
        {
            Host = host;
            Port = port;
            VirtualHost = virtualHost;
            ClientProvidedName = clientProvidedName;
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
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult<IRabbitMqTopologyChannel>(new NoOpTopologyChannel());
        }

        /// <summary>
        /// Verifies create rpc channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqRpcChannel> CreateRpcChannelAsync(long generation, CancellationToken cancellationToken) =>
            throw new NotSupportedException("StorageServer host tests do not open RPC channels.");

        /// <summary>
        /// Verifies create manual ack channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqManualAckChannel> CreateManualAckChannelAsync(long generation, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var channel = new NoOpManualAckChannel(generation);
            return Task.FromResult<IRabbitMqManualAckChannel>(channel);
        }

        /// <summary>
        /// Verifies create publish channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqPublishChannel> CreatePublishChannelAsync(long generation, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult<IRabbitMqPublishChannel>(new NoOpPublishChannel(generation));
        }

        /// <summary>
        /// Verifies create confirm publish channel.
        /// </summary>
        /// <param name="generation">Volume generation correlated to inventory.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<IRabbitMqAsyncConfirmPublishChannel> CreateAsyncConfirmPublishChannelAsync(
            long generation,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("StorageServer host tests do not open async-confirm channels.");

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>
    /// NoOpTopologyChannel test support type.
    /// </summary>
    internal sealed class NoOpTopologyChannel : IRabbitMqTopologyChannel
    {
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
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>
        /// Verifies queue declare passive.
        /// </summary>
        /// <param name="queue">The queue argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<RabbitMqQueueStats> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken) =>
            Task.FromResult(new RabbitMqQueueStats(MessageCount: 0, ConsumerCount: 0));

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>
    /// NoOpPublishChannel test support type.
    /// </summary>
    /// <param name="generation">Volume generation correlated to inventory.</param>
    internal sealed class NoOpPublishChannel(long generation) : IRabbitMqPublishChannel
    {
        /// <summary>
        /// Exposes Generation for test assertions and scripting.
        /// </summary>
        public long Generation { get; } = generation;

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
            Task.CompletedTask;

        /// <summary>
        /// Verifies publish confirmed.
        /// </summary>
        /// <param name="publication">Confirmed AMQP publication under inspection.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task PublishConfirmedAsync(
            RabbitMqConfirmedPublication publication,
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync()
        {
            IsOpen = false;
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// NoOpManualAckChannel test support type.
    /// </summary>
    /// <param name="generation">Volume generation correlated to inventory.</param>
    internal sealed class NoOpManualAckChannel(long generation) : IRabbitMqManualAckChannel
    {
        /// <summary>
        /// Exposes Generation for test assertions and scripting.
        /// </summary>
        public long Generation { get; } = generation;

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
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
            CancellationToken cancellationToken) =>
            Task.FromResult("noop-manual-ack-consumer");

        /// <summary>
        /// Verifies basic cancel.
        /// </summary>
        /// <param name="consumerTag">The consumerTag argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicCancelAsync(string consumerTag, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>
        /// Verifies basic ack.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicAckAsync(ulong deliveryTag, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>
        /// Verifies basic nack.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="requeue">The requeue argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicNackAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <summary>
        /// Verifies basic reject.
        /// </summary>
        /// <param name="deliveryTag">The deliveryTag argument.</param>
        /// <param name="requeue">The requeue argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task BasicRejectAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken) =>
            Task.CompletedTask;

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
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync()
        {
            IsOpen = false;
            return ValueTask.CompletedTask;
        }
    }
}
