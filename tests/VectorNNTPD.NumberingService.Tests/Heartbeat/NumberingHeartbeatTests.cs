using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Heartbeat;
using VectorNNTPD.NumberingService.Tests.Fixtures;
using VectorNNTPD.NumberingService.Tests.TestDoubles;

namespace VectorNNTPD.NumberingService.Tests.Heartbeat
{
    /// <summary>
    /// Heartbeat codec constants, Redis TTL, readiness transitions, and shutdown publication.
    /// </summary>
    public sealed class NumberingHeartbeatTests
    {
        /// <summary>Heartbeat key, 1,000 ms interval, and 2-second TTL match the settled contract.</summary>
        [Fact]
        public void Codec_UsesSettledIntervalAndTtl()
        {
            Assert.Equal(TimeSpan.FromMilliseconds(1000), NumberingHeartbeatCodec.Interval);
            Assert.Equal(TimeSpan.FromSeconds(2), NumberingHeartbeatCodec.Ttl);
            Assert.Equal("nntpd:numbering:hb"u8.ToArray(), NumberingHeartbeatCodec.Key.ToArray());
        }

        /// <summary>One publication SET uses a native 2-second expiry and encodes Starting readiness.</summary>
        [Fact]
        public async Task PublishOnce_SetsNativeTtlOfTwoSeconds()
        {
            var redis = new FakeRedisService();
            var heartbeat = CreateHeartbeat(redis);

            await heartbeat.PublishOnceAsync(CancellationToken.None);

            Assert.Equal(1, redis.SetCount);
            Assert.Equal(TimeSpan.FromSeconds(2), redis.LastSetExpiry);
            var payload = redis.GetStored(NumberingHeartbeatCodec.Key);
            Assert.NotNull(payload);
            Assert.True(NumberingHeartbeatCodec.TryDecode(payload, out var decoded));
            Assert.Equal(NumberingHeartbeatReadiness.Starting, decoded.Readiness);
            Assert.Equal((ushort)2, decoded.TtlSeconds);
            await heartbeat.DisposeAsync();
        }

        /// <summary>A failed SET does not rewrite the previously stored heartbeat value.</summary>
        [Fact]
        public async Task FailedPublish_DoesNotRefreshPreviousHealthyValue()
        {
            var redis = new FakeRedisService();
            var heartbeat = CreateHeartbeat(redis);
            await heartbeat.PublishOnceAsync(CancellationToken.None);
            var previous = redis.GetStored(NumberingHeartbeatCodec.Key);
            Assert.NotNull(previous);

            redis.SetException = new RedisUnavailableException("timeout");
            await heartbeat.PublishOnceAsync(CancellationToken.None);

            Assert.Equal(1, heartbeat.SuccessfulPublishCount);
            Assert.Equal(1, heartbeat.FailedPublishCount);
            Assert.Equal(previous, redis.GetStored(NumberingHeartbeatCodec.Key));
            await heartbeat.DisposeAsync();
        }

        /// <summary>Heartbeat publication success and failure increment the process-local counters used by Prometheus export.</summary>
        [Fact]
        public async Task PublishOnce_RecordsHeartbeatMetricsOnSuccessAndFailure()
        {
            var redis = new FakeRedisService();
            var counters = new NumberingMetrics();
            var heartbeat = new NumberingHeartbeatService(redis, NullLogger<NumberingHeartbeatService>.Instance, metrics: counters);
            await heartbeat.PublishOnceAsync(CancellationToken.None);
            Assert.Equal(1, counters.HeartbeatPublishSuccess);
            Assert.Equal(0, counters.HeartbeatPublishFailures);

            redis.SetException = new RedisUnavailableException("timeout");
            await heartbeat.PublishOnceAsync(CancellationToken.None);
            Assert.Equal(1, counters.HeartbeatPublishSuccess);
            Assert.Equal(1, counters.HeartbeatPublishFailures);
            await heartbeat.DisposeAsync();
        }

        /// <summary>Redis cooldown skips SET and leaves the previous heartbeat value in place.</summary>
        [Fact]
        public async Task Cooldown_DoesNotRewritePreviousHeartbeat()
        {
            var redis = new FakeRedisService();
            var heartbeat = CreateHeartbeat(redis);
            await heartbeat.PublishOnceAsync(CancellationToken.None);
            var previous = redis.GetStored(NumberingHeartbeatCodec.Key);
            redis.IsUnavailable = true;

            await heartbeat.PublishOnceAsync(CancellationToken.None);

            Assert.Equal(1, redis.SetCount);
            Assert.Equal(previous, redis.GetStored(NumberingHeartbeatCodec.Key));
            await heartbeat.DisposeAsync();
        }

        /// <summary>Graceful stop publishes Unavailable and stops accepting batches.</summary>
        [Fact]
        public async Task StopAsync_PublishesUnavailable()
        {
            var redis = new FakeRedisService();
            var heartbeat = CreateHeartbeat(redis);
            await heartbeat.StartAsync(CancellationToken.None);
            await heartbeat.PublishOnceAsync(CancellationToken.None);

            await heartbeat.StopAsync(CancellationToken.None);

            var payload = redis.GetStored(NumberingHeartbeatCodec.Key);
            Assert.NotNull(payload);
            Assert.True(NumberingHeartbeatCodec.TryDecode(payload, out var decoded));
            Assert.Equal(NumberingHeartbeatReadiness.Unavailable, decoded.Readiness);
            Assert.False(decoded.AcceptingBatches);
            await heartbeat.DisposeAsync();
        }

        /// <summary>When Redis is in cooldown at stop, the heartbeat key is deleted.</summary>
        [Fact]
        public async Task StopAsync_DeletesKeyWhenRedisIsInCooldown()
        {
            var redis = new FakeRedisService();
            var heartbeat = CreateHeartbeat(redis);
            await heartbeat.PublishOnceAsync(CancellationToken.None);
            redis.IsUnavailable = true;

            await heartbeat.StopAsync(CancellationToken.None);

            Assert.Null(redis.GetStored(NumberingHeartbeatCodec.Key));
            await heartbeat.DisposeAsync();
        }

        /// <summary>When the Unavailable SET fails at stop, the heartbeat key is deleted.</summary>
        [Fact]
        public async Task StopAsync_DeletesKeyWhenUnavailablePublishFails()
        {
            var redis = new FakeRedisService();
            var heartbeat = CreateHeartbeat(redis);
            await heartbeat.PublishOnceAsync(CancellationToken.None);
            redis.SetException = new RedisUnavailableException("timeout");

            await heartbeat.StopAsync(CancellationToken.None);

            Assert.Null(redis.GetStored(NumberingHeartbeatCodec.Key));
            await heartbeat.DisposeAsync();
        }

        /// <summary>Cancelling the start token does not stop the heartbeat loop; a later SET still occurs.</summary>
        [Fact]
        public async Task CancelledStartToken_DoesNotStopHeartbeatLoop()
        {
            var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var redis = new FakeRedisService { SetStarted = published };
            var heartbeat = CreateHeartbeat(redis);
            using var start = new CancellationTokenSource();
            await heartbeat.StartAsync(start.Token);
            start.Cancel();
            start.Dispose();

            using var safety = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await published.Task.WaitAsync(safety.Token);
            Assert.NotNull(redis.GetStored(NumberingHeartbeatCodec.Key));
            await heartbeat.DisposeAsync();
        }

        /// <summary>
        /// Allocation completes while a heartbeat SET is blocked, so heartbeat publication does not
        /// hold the allocation path.
        /// </summary>
        [Fact]
        public async Task Allocation_CompletesWhileHeartbeatSetIsBlocked()
        {
            var redis = new FakeRedisService
            {
                BlockSet = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                SetStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            var heartbeat = CreateHeartbeat(redis);
            await heartbeat.StartAsync(CancellationToken.None);

            using var safety = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await redis.SetStarted.Task.WaitAsync(safety.Token);

            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<hb@example.test>", 1, "alt.test");

                Assert.False(batch.Rejected);
                Assert.Equal(1UL, batch.Allocations[0].ArticleNumber);
                Assert.False(redis.BlockSet.Task.IsCompleted);

                redis.BlockSet.TrySetResult();
                await heartbeat.DisposeAsync();
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Redis infrastructure binds the shared <c>Redis</c> configuration section.</summary>
        [Fact]
        public async Task AddRedisInfrastructure_BindsSharedRedisSection()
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
            services.AddRedisInfrastructure();

            await using var provider = services.BuildServiceProvider();
            var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<RedisOptions>>().Value;
            Assert.Equal(["198.18.0.70"], options.Host);
            Assert.Equal(6379, options.Port);
            Assert.Same(provider.GetRequiredService<RedisService>(), provider.GetRequiredService<IRedisService>());
        }

        /// <summary>
        /// Live Redis SET uses native TTL: the key is present immediately after publication and
        /// disappears after expiry. Skipped unless <c>VECTORNNTP_REDIS_INTEGRATION</c> is set.
        /// </summary>
        [NumberingLiveRedisFact]
        public async Task LiveRedis_HeartbeatPublish_UsesNativeTtl()
        {
            var options = NumberingLiveRedis.TryGetOptions()
                ?? throw new InvalidOperationException("Live Redis options were not configured.");
            var service = new RedisService(
                new StackExchangeRedisConnectionFactory(),
                Microsoft.Extensions.Options.Options.Create(options),
                NullLogger<RedisService>.Instance);
            var heartbeat = new NumberingHeartbeatService(service, NullLogger<NumberingHeartbeatService>.Instance);
            try
            {
                await service.StartAsync(CancellationToken.None);
                await heartbeat.PublishOnceAsync(CancellationToken.None);
                var payload = await service.GetAsync(NumberingHeartbeatCodec.Key);
                Assert.NotNull(payload);
                Assert.True(NumberingHeartbeatCodec.TryDecode(payload, out var decoded));
                Assert.Equal((ushort)2, decoded.TtlSeconds);

                using var safety = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                byte[]? remaining;
                do
                {
                    remaining = await service.GetAsync(NumberingHeartbeatCodec.Key, safety.Token);
                    if (remaining is null)
                    {
                        break;
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(50), safety.Token);
                }
                while (true);

                Assert.Null(remaining);
            }
            finally
            {
                await heartbeat.DisposeAsync();
                try
                {
                    _ = await service.KeyDeleteAsync(NumberingHeartbeatCodec.Key);
                }
                catch (Exception)
                {
                }

                await service.DisposeAsync();
            }
        }

        /// <summary>Creates a heartbeat service with no numbering runtime attached.</summary>
        /// <param name="redis">Fake Redis used by the test.</param>
        /// <returns>A heartbeat service that reports Starting readiness.</returns>
        private static NumberingHeartbeatService CreateHeartbeat(FakeRedisService redis) =>
            new(redis, NullLogger<NumberingHeartbeatService>.Instance);
    }
}
