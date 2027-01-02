using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.TransitService.Newsgroups;
using VectorNNTPD.TransitService.Tests.Fixtures;
using VectorNNTPD.TransitService.Tests.RabbitMq;
using VectorNNTPD.TransitService.Tests.TestDoubles;

namespace VectorNNTPD.TransitService.Tests.ArticleIngestion;

/// <summary>
/// Transit workers check the NumberingService heartbeat before NMIB publication and leave
/// journal work pending when the heartbeat is missing, malformed, or not Healthy.
/// </summary>
[Collection(SerilogCollection.Name)]
public sealed class IncomingSpoolNumberingHandoffTests
{
    [Fact]
    public Task MissingHeartbeat_LeavesJournalPending_AndDoesNotPublishMembershipRpc() =>
        RunUntilFrozenThenAssertPendingAsync(heartbeat: null);

    [Fact]
    public Task MalformedHeartbeat_LeavesJournalPending_AndDoesNotPublishMembershipRpc() =>
        RunUntilFrozenThenAssertPendingAsync("not-a-heartbeat"u8.ToArray());

    [Fact]
    public Task DegradedHeartbeat_LeavesJournalPending_AndDoesNotPublishMembershipRpc()
    {
        var heartbeat = NumberingHeartbeatCodec.Encode(
            Guid.NewGuid(),
            ownerGeneration: 1,
            NumberingHeartbeatReadiness.Degraded,
            acceptingBatches: false,
            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        return RunUntilFrozenThenAssertPendingAsync(heartbeat);
    }

    [Fact]
    public async Task HealthyHeartbeat_PublishesNmibWithoutTreatingConfirmAsSettlement()
    {
        var redisFactory = new FakeRedisConnectionFactory();
        var rabbitFactory = new FakeRabbitMqConnectionFactory();
        await using var redis = CreateRedis(redisFactory);
        await using var rabbit = CreateRabbitMqService(rabbitFactory);
        await redis.StartAsync(CancellationToken.None);
        await rabbit.StartAsync(CancellationToken.None);
        await redis.SetAsync(
            NumberingHeartbeatCodec.Key,
            NumberingHeartbeatCodec.Encode(
                Guid.NewGuid(),
                ownerGeneration: 1,
                NumberingHeartbeatReadiness.Healthy,
                acceptingBatches: true,
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
            TimeSpan.FromSeconds(2));

        var sink = new AutoCompleteOverviewDbMembershipSink();
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var writer = CreateWriter(queue, redis, rabbit);
        writer.OverviewMembershipSink = sink;
        await writer.StartAsync(CancellationToken.None);
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(CreateArticle(), CancellationToken.None));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        while (true)
        {
            cts.Token.ThrowIfCancellationRequested();
            var connection = rabbitFactory.LastConnection;
            if (connection is not null
                && connection.PublishChannels.Exists(static channel =>
                    channel.Publications.Exists(static publication =>
                        publication.RoutingKey == NumberingTopology.InputQueue)))
            {
                break;
            }

            await Task.Delay(20, cts.Token);
        }

        Assert.True(writer.OverviewJournal!.GetPending().Length > 0);
        Assert.Equal(0, sink.PublishCount);
        foreach (var membership in writer.OverviewJournal.GetMemberships(writer.OverviewJournal.GetPending()[0].ProducerSeq))
        {
            Assert.Equal(0UL, membership.ArticleNumber);
            Assert.NotEqual(OverviewJournalMembershipState.Committed, membership.State);
        }

        queue.Complete();
        await writer.StopAsync(CancellationToken.None);
    }

    private static async Task RunUntilFrozenThenAssertPendingAsync(byte[]? heartbeat)
    {
        var redisFactory = new FakeRedisConnectionFactory();
        var rabbitFactory = new FakeRabbitMqConnectionFactory();
        await using var redis = CreateRedis(redisFactory);
        await using var rabbit = CreateRabbitMqService(rabbitFactory);
        await redis.StartAsync(CancellationToken.None);
        await rabbit.StartAsync(CancellationToken.None);
        if (heartbeat is not null)
        {
            await redis.SetAsync(NumberingHeartbeatCodec.Key, heartbeat, TimeSpan.FromSeconds(2));
        }

        var sink = new AutoCompleteOverviewDbMembershipSink();
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var writer = CreateWriter(queue, redis, rabbit);
        writer.OverviewMembershipSink = sink;
        await writer.StartAsync(CancellationToken.None);
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(CreateArticle(), CancellationToken.None));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        while (true)
        {
            cts.Token.ThrowIfCancellationRequested();
            var pending = writer.OverviewJournal?.GetPending();
            if (pending is { Length: > 0 }
                && Array.TrueForAll(
                    writer.OverviewJournal!.GetMemberships(pending[0].ProducerSeq),
                    static membership => membership.PartitionId != 0))
            {
                break;
            }

            await Task.Delay(20, cts.Token);
        }

        var settledUntil = DateTime.UtcNow.AddMilliseconds(250);
        while (DateTime.UtcNow < settledUntil)
        {
            cts.Token.ThrowIfCancellationRequested();
            Assert.True(writer.OverviewJournal!.GetPending().Length > 0);
            Assert.Equal(0, sink.PublishCount);
            var connection = rabbitFactory.LastConnection;
            if (connection is not null)
            {
                Assert.DoesNotContain(
                    connection.PublishChannels.SelectMany(static channel => channel.Publications),
                    static publication => publication.RoutingKey == NumberingTopology.InputQueue);
            }

            await Task.Delay(20, cts.Token);
        }

        queue.Complete();
        await writer.StopAsync(CancellationToken.None);
    }

    private static IncomingSpoolWriterService CreateWriter(
        IArticleIngestionQueue queue,
        IRedisService redis,
        IRabbitMqService rabbitMq) =>
        new(
            queue,
            Options.Create(new NntpdOptions
            {
                ArticleIngestion = new ArticleIngestionOptions
                {
                    MinWorkers = 1,
                    MaxWorkers = 1,
                    MaxPublishConcurrency = 1,
                    OverviewDbMinPublisherWorkers = 1,
                    OverviewDbMaxPublisherWorkers = 1,
                    ScaleIntervalSeconds = 3600,
                },
                Transit = new TransitOptions { WantTrash = true, LogTrash = true },
                OverviewDbJournalDirectory = OverviewDbJournalTestSupport.CreateDirectory(),
            }),
            NullLogger<IncomingSpoolWriterService>.Instance,
            catalogue: new StaticNewsgroupCatalogue(
                NewsgroupSnapshot.Create(
                    [new NewsgroupDefinition("alt.test", string.Empty, 2, 1, NewsgroupPostingStatus.Allowed)])),
            overviewHandoff: new RecordingOverviewDbHandoffPublisher(),
            redis: redis,
            rabbitMq: rabbitMq);

    private static InboundArticle CreateArticle() =>
        CanonicalArticleText.CreateQueued(
            "<numbering@example.test>",
            InboundArticleProducer.TakeThis,
            body: "numbering-body\r\n",
            newsgroups: "alt.test",
            subject: "numbering-subject",
            from: "poster@example.test",
            references: "<prev@example.test>");

    private static RedisService CreateRedis(FakeRedisConnectionFactory factory) =>
        new(
            factory,
            Options.Create(new RedisOptions { Host = ["127.0.0.1"], Port = 6379 }),
            NullLogger<RedisService>.Instance);

    private static RabbitMqService CreateRabbitMqService(FakeRabbitMqConnectionFactory factory)
    {
        var options = RabbitMqOptionsTests.CreateValid();
        options.PoolReconnectBaseDelayMs = 50;
        options.PoolReconnectMaxDelayMs = 50;
        return new RabbitMqService(
            factory,
            Options.Create(options),
            new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.TransitService:nntpd01.usenet.ninja"),
            NullLogger<RabbitMqService>.Instance);
    }
}
