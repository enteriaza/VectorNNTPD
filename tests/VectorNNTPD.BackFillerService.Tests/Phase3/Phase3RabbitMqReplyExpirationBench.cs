using System.Diagnostics;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase3
{
    /// <summary>
    /// Opt-in empirics for the production reply AMQP Expiration (1000 ms) against the lab RabbitMQ broker.
    /// Gated by <c>VECTORNNTPD_PHASE3_RABBIT=1</c>. Does not publish to <c>backfiller.*</c> work queues.
    /// </summary>
    public sealed class Phase3RabbitMqReplyExpirationBench
    {
        public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE3_RABBIT";
        public const string OutputEnvironmentVariable = "VECTORNNTPD_PHASE3_OUTPUT";

        private readonly ITestOutputHelper _output;

        public Phase3RabbitMqReplyExpirationBench(ITestOutputHelper output) => _output = output;

        [Fact]
        public async Task Reply_expiration_and_delivery_latency_on_lab_broker_when_enabled()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable(EnableEnvironmentVariable), "1", StringComparison.Ordinal))
            {
                return;
            }

            var options = StressHarnessOptions.FromEnvironment();
            var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable)
                ?? Path.Combine(Path.GetTempPath(), "phase3-rabbit");
            Directory.CreateDirectory(outDir);

            var factory = new ConnectionFactory
            {
                HostName = options.RabbitMqHost,
                Port = options.RabbitMqPort,
                VirtualHost = options.RabbitMqVirtualHost,
                UserName = options.RabbitMqUsername,
                Password = options.RabbitMqPassword,
                RequestedHeartbeat = TimeSpan.FromSeconds(30),
                AutomaticRecoveryEnabled = false,
                ClientProvidedName = "VectorNNTPD.Phase3.ReplyExpiration",
            };

            await using var connection = await factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
            var results = new Dictionary<string, object?>
            {
                ["brokerHost"] = options.RabbitMqHost,
                ["expirationMs"] = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                ["fidelity"] = "real RabbitMQ broker; exclusive auto-delete queues; not BackFiller work path",
            };

            // Scenario E1: publish with Expiration=1000, consume immediately.
            results["E1_immediate"] = await RunImmediateConsumeAsync(connection, count: 50);

            // Scenario E2: publish with Expiration=1000, wait 1500 ms, BasicGet — must be empty.
            results["E2_expire_before_consume"] = await RunExpireBeforeConsumeAsync(connection, count: 20);

            // Scenario E3: publish, wait 500 ms, consume — should still arrive.
            results["E3_consume_after_500ms"] = await RunDelayedConsumeAsync(connection, delayMs: 500, count: 20);

            // Scenario E4: concurrent publishers into one reply queue, consumer racing.
            results["E4_concurrent_publish_consume"] = await RunConcurrentAsync(connection, publishers: 32, each: 25);

            // Scenario E5: unknown correlation — publish Success-shaped body to a queue with no waiter map.
            results["E5_orphan_reply_survives_until_ttl"] = await RunOrphanReplyTtlAsync(connection);

            var path = Path.Combine(outDir, $"phase3-rabbit-reply-expiration-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
            await File.WriteAllTextAsync(
                path,
                JsonSerializer.Serialize(results, new JsonSerializerOptions { WriteIndented = true }),
                TestContext.Current.CancellationToken);
            _output.WriteLine("Wrote " + path);

            var e2 = (ExpireResult)results["E2_expire_before_consume"]!;
            Assert.Equal(0, e2.Delivered);
            Assert.Equal(e2.Published, e2.MissingAfterWait);

            var e1 = (LatencyResult)results["E1_immediate"]!;
            Assert.True(e1.Delivered >= e1.Published - 1, $"immediate delivery {e1.Delivered}/{e1.Published}");
            Assert.True(e1.LatencyMsP99 < 1000, $"immediate p99 {e1.LatencyMsP99} should be well under reply TTL");

            var e3 = (LatencyResult)results["E3_consume_after_500ms"]!;
            Assert.True(e3.Delivered >= e3.Published - 1, $"500ms delay delivery {e3.Delivered}/{e3.Published}");
        }

        private static async Task<LatencyResult> RunImmediateConsumeAsync(IConnection connection, int count)
        {
            await using var pub = await connection.CreateChannelAsync();
            await using var sub = await connection.CreateChannelAsync();
            var queue = (await sub.QueueDeclareAsync(
                queue: "phase3.reply.imm." + Guid.NewGuid().ToString("N"),
                durable: false,
                exclusive: true,
                autoDelete: true)).QueueName;

            var latencies = new List<double>(count);
            for (var i = 0; i < count; i++)
            {
                var sw = Stopwatch.StartNew();
                var props = new BasicProperties
                {
                    ContentType = "application/json",
                    CorrelationId = Guid.NewGuid().ToString("N"),
                    Expiration = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                    DeliveryMode = DeliveryModes.Transient,
                };
                var body = Encoding.UTF8.GetBytes("""{"outcome":"Success","version":1}""");
                await pub.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: queue,
                    mandatory: false,
                    basicProperties: props,
                    body: body);
                var got = await sub.BasicGetAsync(queue, autoAck: true);
                sw.Stop();
                if (got is not null)
                {
                    latencies.Add(sw.Elapsed.TotalMilliseconds);
                }
            }

            latencies.Sort();
            return new LatencyResult(count, latencies.Count, Percentile(latencies, 0.50), Percentile(latencies, 0.99), latencies.Count == 0 ? 0 : latencies[^1]);
        }

        private static async Task<ExpireResult> RunExpireBeforeConsumeAsync(IConnection connection, int count)
        {
            await using var pub = await connection.CreateChannelAsync();
            await using var sub = await connection.CreateChannelAsync();
            var queue = (await sub.QueueDeclareAsync(
                queue: "phase3.reply.exp." + Guid.NewGuid().ToString("N"),
                durable: false,
                exclusive: true,
                autoDelete: true)).QueueName;

            for (var i = 0; i < count; i++)
            {
                var props = new BasicProperties
                {
                    ContentType = "application/json",
                    CorrelationId = Guid.NewGuid().ToString("N"),
                    Expiration = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                    DeliveryMode = DeliveryModes.Transient,
                };
                await pub.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: queue,
                    mandatory: false,
                    basicProperties: props,
                    body: "expired-probe"u8.ToArray());
            }

            await Task.Delay(1500);
            var delivered = 0;
            for (var i = 0; i < count; i++)
            {
                var got = await sub.BasicGetAsync(queue, autoAck: true);
                if (got is not null)
                {
                    delivered++;
                }
            }

            return new ExpireResult(count, delivered, count - delivered, waitMs: 1500);
        }

        private static async Task<LatencyResult> RunDelayedConsumeAsync(IConnection connection, int delayMs, int count)
        {
            await using var pub = await connection.CreateChannelAsync();
            await using var sub = await connection.CreateChannelAsync();
            var queue = (await sub.QueueDeclareAsync(
                queue: "phase3.reply.delay." + Guid.NewGuid().ToString("N"),
                durable: false,
                exclusive: true,
                autoDelete: true)).QueueName;

            var latencies = new List<double>(count);
            for (var i = 0; i < count; i++)
            {
                var sw = Stopwatch.StartNew();
                var props = new BasicProperties
                {
                    ContentType = "application/json",
                    CorrelationId = Guid.NewGuid().ToString("N"),
                    Expiration = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                    DeliveryMode = DeliveryModes.Transient,
                };
                await pub.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: queue,
                    mandatory: false,
                    basicProperties: props,
                    body: "delay-probe"u8.ToArray());
                await Task.Delay(delayMs);
                var got = await sub.BasicGetAsync(queue, autoAck: true);
                sw.Stop();
                if (got is not null)
                {
                    latencies.Add(sw.Elapsed.TotalMilliseconds);
                }
            }

            latencies.Sort();
            return new LatencyResult(count, latencies.Count, Percentile(latencies, 0.50), Percentile(latencies, 0.99), latencies.Count == 0 ? 0 : latencies[^1]);
        }

        private static async Task<object> RunConcurrentAsync(IConnection connection, int publishers, int each)
        {
            await using var sub = await connection.CreateChannelAsync();
            var queue = (await sub.QueueDeclareAsync(
                queue: "phase3.reply.conc." + Guid.NewGuid().ToString("N"),
                durable: false,
                exclusive: true,
                autoDelete: true)).QueueName;

            var published = 0;
            await Parallel.ForEachAsync(
                Enumerable.Range(0, publishers),
                new ParallelOptions { MaxDegreeOfParallelism = publishers },
                async (_, token) =>
                {
                    await using var pub = await connection.CreateChannelAsync(cancellationToken: token);
                    for (var i = 0; i < each; i++)
                    {
                        var props = new BasicProperties
                        {
                            ContentType = "application/json",
                            CorrelationId = Guid.NewGuid().ToString("N"),
                            Expiration = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                            DeliveryMode = DeliveryModes.Transient,
                        };
                        await pub.BasicPublishAsync(
                            exchange: string.Empty,
                            routingKey: queue,
                            mandatory: false,
                            basicProperties: props,
                            body: "conc"u8.ToArray(),
                            cancellationToken: token);
                        Interlocked.Increment(ref published);
                    }
                });

            var sw = Stopwatch.StartNew();
            var delivered = 0;
            while (sw.Elapsed < TimeSpan.FromSeconds(5))
            {
                var got = await sub.BasicGetAsync(queue, autoAck: true);
                if (got is null)
                {
                    if (delivered >= published)
                    {
                        break;
                    }

                    await Task.Delay(5);
                    continue;
                }

                delivered++;
            }

            return new
            {
                published,
                delivered,
                expected = publishers * each,
                drainMs = sw.Elapsed.TotalMilliseconds,
            };
        }

        private static async Task<object> RunOrphanReplyTtlAsync(IConnection connection)
        {
            await using var pub = await connection.CreateChannelAsync();
            await using var sub = await connection.CreateChannelAsync();
            var queue = (await sub.QueueDeclareAsync(
                queue: "phase3.reply.orphan." + Guid.NewGuid().ToString("N"),
                durable: false,
                exclusive: true,
                autoDelete: true)).QueueName;

            var props = new BasicProperties
            {
                ContentType = "application/json",
                CorrelationId = "orphan-correlation",
                Expiration = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                DeliveryMode = DeliveryModes.Transient,
            };
            await pub.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: queue,
                mandatory: false,
                basicProperties: props,
                body: """{"outcome":"Success"}"""u8.ToArray());

            await Task.Delay(200);
            var early = await sub.BasicGetAsync(queue, autoAck: false);
            if (early is not null)
            {
                await sub.BasicNackAsync(early.DeliveryTag, multiple: false, requeue: true);
            }

            await Task.Delay(1500);
            var late = await sub.BasicGetAsync(queue, autoAck: true);
            return new
            {
                presentAt200ms = early is not null,
                presentAt1700ms = late is not null,
                expirationMs = ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
            };
        }

        private static double Percentile(List<double> sorted, double p)
        {
            if (sorted.Count == 0)
            {
                return 0;
            }

            var idx = (int)Math.Clamp(Math.Ceiling(p * sorted.Count) - 1, 0, sorted.Count - 1);
            return sorted[idx];
        }

        private sealed record LatencyResult(int Published, int Delivered, double LatencyMsP50, double LatencyMsP99, double LatencyMsMax);

        private sealed record ExpireResult(int Published, int Delivered, int MissingAfterWait, int waitMs);
    }
}
