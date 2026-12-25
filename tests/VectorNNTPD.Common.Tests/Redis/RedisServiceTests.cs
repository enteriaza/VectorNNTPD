using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.Common.Tests.TestDoubles;

namespace VectorNNTPD.Common.Tests.Redis
{
    /// <summary>Locks shared Redis connection lifecycle, GET/SET, cancellation, and circuit recovery.</summary>
    public sealed class RedisServiceTests
    {
        /// <summary>Start connects once and pings the shared database.</summary>
        [Fact]
        public async Task StartAsync_ConnectsOnce_AndPings()
        {
            var factory = new FakeRedisConnectionFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);

            Assert.Equal(1, factory.ConnectCount);
            Assert.Equal(1, service.ConnectionCount);
            Assert.Equal(1, factory.LastConnection!.Database.PingCount);
            Assert.Same(factory.LastConnection.Database, service.Database);
            await service.DisposeAsync();
        }

        /// <summary>Repeated operations reuse the same connection.</summary>
        [Fact]
        public async Task Operations_ReuseSharedConnection()
        {
            var factory = new FakeRedisConnectionFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);

            await service.SetAsync("k"u8.ToArray(), "v"u8.ToArray());
            var stored = await service.GetAsync("k"u8.ToArray());
            await service.SetAsync("k"u8.ToArray(), "ttl"u8.ToArray(), TimeSpan.FromSeconds(2));

            Assert.Equal("v"u8.ToArray(), stored);
            Assert.Equal(1, factory.ConnectCount);
            Assert.Equal(TimeSpan.FromSeconds(2), factory.LastConnection!.Database.LastSetExpiry);
            await service.DisposeAsync();
        }

        /// <summary>SET without expiry keeps the key until it is deleted.</summary>
        [Fact]
        public async Task SetAsync_WithoutExpiry_StoresValueUntilDelete()
        {
            var factory = new FakeRedisConnectionFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);

            await service.SetAsync("plain"u8.ToArray(), "value"u8.ToArray());
            Assert.Equal("value"u8.ToArray(), await service.GetAsync("plain"u8.ToArray()));
            Assert.True(await service.KeyDeleteAsync("plain"u8.ToArray()));
            Assert.Null(await service.GetAsync("plain"u8.ToArray()));
            await service.DisposeAsync();
        }

        /// <summary>SET with native TTL expires the key.</summary>
        [Fact]
        public async Task SetAsync_WithTtl_ExpiresKey()
        {
            var factory = new FakeRedisConnectionFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);

            await service.SetAsync("exp"u8.ToArray(), "v"u8.ToArray(), TimeSpan.FromMilliseconds(40));
            Assert.NotNull(await service.GetAsync("exp"u8.ToArray()));
            factory.LastConnection!.Database.Expire("exp"u8.ToArray());
            Assert.Null(await service.GetAsync("exp"u8.ToArray()));
            await service.DisposeAsync();
        }

        /// <summary>A connect failure fails start and does not leave a live connection.</summary>
        [Fact]
        public async Task StartAsync_Fails_WhenConnectThrows()
        {
            var factory = new FakeRedisConnectionFactory
            {
                ConnectException = new RedisUnavailableException("down"),
            };
            var service = CreateService(factory);

            await Assert.ThrowsAsync<RedisUnavailableException>(() => service.StartAsync(CancellationToken.None));
            Assert.Equal(0, service.ConnectionCount);
            await service.DisposeAsync();
        }

        /// <summary>Stop and dispose close the shared connection once.</summary>
        [Fact]
        public async Task StopAsync_DisposesConnectionOnce()
        {
            var factory = new FakeRedisConnectionFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            var connection = factory.LastConnection!;

            await service.StopAsync(CancellationToken.None);
            await service.DisposeAsync();

            Assert.Equal(1, connection.DisposeCount);
        }

        /// <summary>Cancelled GET does not open the cooldown.</summary>
        [Fact]
        public async Task CancelledGet_DoesNotOpenCooldown()
        {
            var factory = new FakeRedisConnectionFactory();
            var service = CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            using var cts = new CancellationTokenSource();
            cts.Cancel();

            Assert.True(service.TryBeginOperation(out var isRecoveryProbe));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => service.GetAsync("k"u8.ToArray(), cts.Token).AsTask());
            service.AbandonOperation(isRecoveryProbe);
            Assert.False(service.IsUnavailable);
            await service.DisposeAsync();
        }

        /// <summary>A failed GET opens cooldown until a successful recovery probe.</summary>
        [Fact]
        public async Task GetFailure_OpensCooldown_ThenRecoveryProbeRestoresHealth()
        {
            var clock = new ManualTimeProvider();
            var factory = new FakeRedisConnectionFactory();
            var service = new RedisService(
                factory,
                Options.Create(new RedisOptions { Host = ["127.0.0.1"], Port = 6379 }),
                NullLogger<RedisService>.Instance,
                clock,
                TimeSpan.FromSeconds(1));
            await service.StartAsync(CancellationToken.None);
            factory.LastConnection!.Database.GetException = new RedisUnavailableException("timeout");

            Assert.True(service.TryBeginOperation(out var failedProbe));
            var failed = await Assert.ThrowsAsync<RedisUnavailableException>(
                () => service.GetAsync("k"u8.ToArray()).AsTask());
            service.CompleteOperation(failedProbe, succeeded: false, failed);
            Assert.True(service.IsUnavailable);
            Assert.False(service.TryBeginOperation(out _));

            clock.Advance(TimeSpan.FromSeconds(1));
            factory.LastConnection.Database.GetException = null;
            await service.SetAsync("k"u8.ToArray(), "ok"u8.ToArray());
            Assert.True(service.TryBeginOperation(out var recoveryProbe));
            Assert.True(recoveryProbe);
            Assert.Equal("ok"u8.ToArray(), await service.GetAsync("k"u8.ToArray()));
            service.CompleteOperation(recoveryProbe, succeeded: true);
            Assert.False(service.IsUnavailable);
            await service.DisposeAsync();
        }

        /// <summary>Failed operations open cooldown; only the recovery probe can restore health.</summary>
        [Fact]
        public void RecoveryProbe_Alone_CanClearCooldown()
        {
            var clock = new ManualTimeProvider();
            var circuit = new RedisAvailability(clock, TimeSpan.FromSeconds(1));
            Assert.True(circuit.TryBegin(out var healthyGrant));
            Assert.False(healthyGrant);
            circuit.Complete(isRecoveryProbe: false, succeeded: false, out var becameUnavailable, out _);
            Assert.True(becameUnavailable);
            Assert.True(circuit.IsUnavailable);
            Assert.False(circuit.TryBegin(out _));

            clock.Advance(TimeSpan.FromSeconds(1));
            Assert.True(circuit.TryBegin(out var probe));
            Assert.True(probe);
            Assert.False(circuit.TryBegin(out var other));
            Assert.False(other);

            circuit.Complete(isRecoveryProbe: false, succeeded: true, out _, out var recoveredByOther);
            Assert.False(recoveredByOther);
            Assert.False(circuit.TryBegin(out _));

            circuit.Complete(isRecoveryProbe: true, succeeded: true, out _, out var recoveredByProbe);
            Assert.True(recoveredByProbe);
            Assert.False(circuit.IsUnavailable);
        }

        /// <summary>A failed recovery probe restarts cooldown.</summary>
        [Fact]
        public void RecoveryProbe_Failure_RestartsCooldown()
        {
            var clock = new ManualTimeProvider();
            var circuit = new RedisAvailability(clock, TimeSpan.FromSeconds(1));
            Assert.True(circuit.TryBegin(out _));
            circuit.Complete(isRecoveryProbe: false, succeeded: false, out _, out _);
            clock.Advance(TimeSpan.FromSeconds(1));
            Assert.True(circuit.TryBegin(out var probe));
            Assert.True(probe);
            circuit.Complete(isRecoveryProbe: true, succeeded: false, out var becameUnavailable, out var recovered);
            Assert.False(recovered);
            Assert.False(becameUnavailable);
            Assert.True(circuit.IsUnavailable);
        }

        /// <summary>Registration adds one shared Redis service and does not connect.</summary>
        [Fact]
        public async Task AddRedisInfrastructure_RegistersSingletons_WithoutConnecting()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["Redis:Host:0"] = "198.18.0.70",
                    ["Redis:Port"] = "6379",
                })
                .Build();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton<IConfiguration>(configuration);
            var factory = new FakeRedisConnectionFactory();
            services.AddSingleton<IRedisConnectionFactory>(factory);
            services.AddRedisInfrastructure();

            await using var provider = services.BuildServiceProvider();
            var service = provider.GetRequiredService<IRedisService>();
            Assert.Same(provider.GetRequiredService<RedisService>(), service);
            Assert.Equal(["198.18.0.70"], provider.GetRequiredService<IOptions<RedisOptions>>().Value.Host);
            Assert.Equal(0, factory.ConnectCount);
        }

        private static RedisService CreateService(FakeRedisConnectionFactory factory) =>
            new(
                factory,
                Options.Create(new RedisOptions { Host = ["127.0.0.1"], Port = 6379 }),
                NullLogger<RedisService>.Instance);

        private sealed class ManualTimeProvider : TimeProvider
        {
            private DateTimeOffset _utc = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

            /// <inheritdoc />
            public override DateTimeOffset GetUtcNow() => _utc;

            /// <summary>Advances the clock by <paramref name="delta"/>.</summary>
            public void Advance(TimeSpan delta) => _utc += delta;
        }
    }
}
