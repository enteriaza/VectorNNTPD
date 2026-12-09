using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.Common.Tests.Messaging.RabbitMq
{
    /// <summary>
    /// H3: <see cref="RabbitMqService.StopAsync"/> bounds recovery and connection-disposal waits by the host token.
    /// </summary>
    public sealed class RabbitMqServiceShutdownTests
    {
        /// <summary>Normal stop disposes the connection once and completes without cancellation.</summary>
        [Fact]
        public async Task StopAsync_disposes_connection_when_cleanup_completes()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);

            await service.StopAsync(CancellationToken.None);

            Assert.Equal(1, connection.DisposeCount);
            Assert.False(service.IsReady);
        }

        /// <summary>Blocked connection disposal does not keep StopAsync past the host deadline.</summary>
        [Fact]
        public async Task StopAsync_returns_when_connection_dispose_blocks_past_deadline()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            var disposeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            connection.DisposeStarted = disposeStarted;
            connection.BlockDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            var stopTask = service.StopAsync(budget.Token);
            await disposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);

            connection.BlockDispose.TrySetResult();
            await connection.DisposeCompleted.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>An already-cancelled host token does not wait unbounded for blocked disposal.</summary>
        [Fact]
        public async Task StopAsync_already_canceled_token_abandons_blocked_dispose()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            connection.BlockDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            var stopTask = service.StopAsync(canceled.Token);
            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);

            connection.BlockDispose.TrySetResult();
            await connection.DisposeCompleted.WaitAsync(TimeSpan.FromSeconds(2));
        }

        /// <summary>A disposal fault is logged by quiet dispose and does not escape StopAsync as that fault.</summary>
        [Fact]
        public async Task StopAsync_observes_dispose_fault_without_rethrowing_it()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            connection.DisposeException = new InvalidOperationException("dispose boom");

            await service.StopAsync(CancellationToken.None);
            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>A synchronous dispose throw is observed the same way as an async fault.</summary>
        [Fact]
        public async Task StopAsync_observes_synchronous_dispose_exception()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            connection.ThrowSynchronouslyOnDispose = true;

            await service.StopAsync(CancellationToken.None);
            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>Blocked recovery connect does not keep StopAsync past the host deadline.</summary>
        [Fact]
        public async Task StopAsync_returns_when_recovery_connect_blocks_past_deadline()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var first = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            var connectStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            factory.ConnectStarted = connectStarted;
            factory.BlockConnect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            first.SimulateLost();
            await connectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            var stopTask = service.StopAsync(budget.Token);
            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);

            factory.BlockConnect.TrySetCanceled();
        }

        /// <summary>Repeated StopAsync and DisposeAsync dispose the connection once.</summary>
        [Fact]
        public async Task Repeated_stop_and_dispose_are_idempotent()
        {
            var factory = new ShutdownFakeFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);

            await service.StopAsync(CancellationToken.None);
            await service.StopAsync(CancellationToken.None);
            await service.DisposeAsync();
            await service.DisposeAsync();

            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>After bounded Stop abandons dispose, DisposeAsync does not wait on the abandoned dispose again.</summary>
        [Fact]
        public async Task DisposeAsync_after_abandoned_stop_does_not_reintroduce_unbounded_wait()
        {
            var factory = new ShutdownFakeFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            var disposeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            connection.DisposeStarted = disposeStarted;
            connection.BlockDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => service.StopAsync(budget.Token));
            await disposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var disposeTask = service.DisposeAsync().AsTask();
            var completed = await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(disposeTask, completed);
            await disposeTask;

            connection.BlockDispose.TrySetResult();
            await connection.DisposeCompleted.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>Hosted adapter forwards the host token so a blocked dispose cannot hang adapter stop.</summary>
        [Fact]
        public async Task Hosted_adapter_stop_observes_host_token()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            connection.BlockDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            // Exercise the same StopAsync contract the BackFiller adapter forwards.
            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            var stopTask = ((IApplicationService)service).StopAsync(budget.Token);
            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);

            connection.BlockDispose.TrySetResult();
            await connection.DisposeCompleted.WaitAsync(TimeSpan.FromSeconds(2));
        }

        /// <summary>Late dispose fault after abandon is observed without becoming an unobserved task exception.</summary>
        [Fact]
        public async Task Abandoned_dispose_late_fault_is_observed()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            var disposeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            connection.DisposeStarted = disposeStarted;
            connection.BlockDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            connection.DisposeException = new InvalidOperationException("late dispose boom");

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => service.StopAsync(budget.Token));
            await disposeStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            connection.BlockDispose.TrySetResult();
            await connection.DisposeCompleted.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>Concurrent StopAsync and DisposeAsync dispose the connection at most once.</summary>
        [Fact]
        public async Task Concurrent_stop_and_dispose_are_safe()
        {
            var factory = new ShutdownFakeFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);

            var stopTask = service.StopAsync(CancellationToken.None);
            var disposeTask = service.DisposeAsync().AsTask();
            await Task.WhenAll(stopTask, disposeTask);
            await service.DisposeAsync();

            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>Recovery retirement of the lost connection does not race into a second dispose on Stop.</summary>
        [Fact]
        public async Task Recovery_retire_then_stop_does_not_double_dispose()
        {
            var factory = new ShutdownFakeFactory();
            await using var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var first = Assert.IsType<ShutdownFakeConnection>(factory.LastConnection);
            var connectStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            factory.ConnectStarted = connectStarted;
            factory.BlockConnect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            first.SimulateLost();
            await connectStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

            // RecoverAsync retires the lost connection before connect; Stop must not dispose it again.
            Assert.Equal(1, first.DisposeCount);

            factory.BlockConnect.TrySetResult();
            await service.StopAsync(CancellationToken.None);
            Assert.Equal(1, first.DisposeCount);
            Assert.NotNull(factory.LastConnection);
            Assert.Equal(1, factory.LastConnection!.DisposeCount);
        }

        private static RabbitMqService CreateService(ShutdownFakeFactory factory)
        {
            var options = RabbitMqOptionsValidatorTests.CreateValidConnectivityOnly();
            options.Username = "nntparticles";
            options.Password = "unit-test-password";
            options.PoolReconnectBaseDelayMs = 1;
            options.PoolReconnectMaxDelayMs = 1;
            return new RabbitMqService(
                factory,
                Options.Create(options),
                new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.Common.Tests:h3"),
                NullLogger<RabbitMqService>.Instance);
        }

        /// <summary>Factory that creates <see cref="ShutdownFakeConnection"/> instances with optional connect gating.</summary>
        private sealed class ShutdownFakeFactory : IRabbitMqConnectionFactory
        {
            /// <summary>Successful connect count.</summary>
            private int _connectCount;

            /// <summary>Most recent connection.</summary>
            public ShutdownFakeConnection? LastConnection { get; private set; }

            /// <summary>Signaled when connect begins, before optional blocking.</summary>
            public TaskCompletionSource? ConnectStarted { get; set; }

            /// <summary>
            /// When set, connect waits until released and ignores <c>cancellationToken</c>.
            /// Models a non-cooperative broker connect for deadline abandonment tests.
            /// </summary>
            public TaskCompletionSource? BlockConnect { get; set; }

            /// <inheritdoc />
            public Task<IRabbitMqConnection> ConnectAsync(
                RabbitMqRuntimeOptions runtime,
                string connectionName,
                CancellationToken cancellationToken) =>
                ConnectAsync(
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

            /// <inheritdoc />
            public async Task<IRabbitMqConnection> ConnectAsync(
                RabbitMqOptions options,
                string connectionName,
                CancellationToken cancellationToken)
            {
                ConnectStarted?.TrySetResult();
                if (BlockConnect is not null)
                {
                    // Intentionally ignore cancellationToken so recovery remains stuck until released.
                    await BlockConnect.Task.ConfigureAwait(false);
                }
                else
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }

                Interlocked.Increment(ref _connectCount);
                var connection = new ShutdownFakeConnection(
                    options.Hosts is { Length: > 0 } ? options.Hosts[0]! : "127.0.0.1",
                    options.Port ?? 5672,
                    string.IsNullOrWhiteSpace(options.VirtualHost) ? "/" : options.VirtualHost.Trim(),
                    connectionName);
                LastConnection = connection;
                return connection;
            }
        }

        /// <summary>Connection double with controllable dispose for H3 deadline tests.</summary>
        private sealed class ShutdownFakeConnection : IRabbitMqConnection
        {
            /// <summary>Completes when dispose finishes (success or logged failure path).</summary>
            private readonly TaskCompletionSource _disposeCompleted =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Creates an open fake connection.</summary>
            public ShutdownFakeConnection(string host, int port, string virtualHost, string clientProvidedName)
            {
                Host = host;
                Port = port;
                VirtualHost = virtualHost;
                ClientProvidedName = clientProvidedName;
            }

            /// <inheritdoc />
            public bool IsOpen { get; private set; } = true;

            /// <inheritdoc />
            public string Host { get; }

            /// <inheritdoc />
            public int Port { get; }

            /// <inheritdoc />
            public string VirtualHost { get; }

            /// <inheritdoc />
            public string ClientProvidedName { get; }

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

            /// <summary>Number of dispose attempts that passed the start gate.</summary>
            public int DisposeCount { get; private set; }

            /// <summary>Completed when dispose begins.</summary>
            public TaskCompletionSource? DisposeStarted { get; set; }

            /// <summary>When set, dispose waits until released.</summary>
            public TaskCompletionSource? BlockDispose { get; set; }

            /// <summary>Thrown after the dispose gate when set.</summary>
            public Exception? DisposeException { get; set; }

            /// <summary>When true, dispose throws synchronously before awaiting the block gate.</summary>
            public bool ThrowSynchronouslyOnDispose { get; set; }

            /// <summary>Completes when dispose returns.</summary>
            public Task DisposeCompleted => _disposeCompleted.Task;

            /// <summary>Raises <see cref="ConnectionLost"/> for recovery tests.</summary>
            public void SimulateLost()
            {
                IsOpen = false;
                ConnectionLost?.Invoke(this, new RabbitMqConnectionLostEventArgs(320, "unit-test-loss", "peer"));
            }

            /// <inheritdoc />
            public Task<IRabbitMqTopologyChannel> CreateTopologyChannelAsync(CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public Task<IRabbitMqRpcChannel> CreateRpcChannelAsync(long generation, CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public Task<IRabbitMqManualAckChannel> CreateManualAckChannelAsync(
                long generation,
                CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public Task<IRabbitMqPublishChannel> CreatePublishChannelAsync(
                long generation,
                CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public Task<IRabbitMqAsyncConfirmPublishChannel> CreateAsyncConfirmPublishChannelAsync(
                long generation,
                CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                if (ThrowSynchronouslyOnDispose)
                {
                    DisposeCount++;
                    IsOpen = false;
                    _disposeCompleted.TrySetResult();
                    throw new InvalidOperationException("sync dispose boom");
                }

                DisposeStarted?.TrySetResult();
                if (BlockDispose is not null)
                {
                    await BlockDispose.Task.ConfigureAwait(false);
                }

                DisposeCount++;
                IsOpen = false;
                if (DisposeException is not null)
                {
                    var exception = DisposeException;
                    _disposeCompleted.TrySetResult();
                    throw exception;
                }

                _disposeCompleted.TrySetResult();
            }
        }
    }
}
