using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.ArticleIngestion.OverviewDb;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.TransitService.Newsgroups;
using VectorNNTPD.TransitService.Tests.Fixtures;
using VectorNNTPD.TransitService.Tests.TestDoubles;

namespace VectorNNTPD.TransitService.Tests.ArticleIngestion;

/// <summary>
/// Live Transit worker, NumberingService, and OverviewDB catalogue path.
/// Queue admission is the ingestion-queue contract; this test does not speak NNTP TAKETHIS.
/// </summary>
[Collection(OverviewDbLiveHostCollection.Name)]
public sealed class NumberingOverviewDbEndToEndLiveTests
{
    [NumberingEndToEndLiveFact]
    public async Task LiveWorker_AllocatesCommitsAndReplaysOriginalNumbers()
    {
        var connectionString = OverviewDbLiveMySql.TryGetConnectionString()
            ?? throw new InvalidOperationException(OverviewDbLiveMySql.SkipReason);
        var redis = ParseRedis();
        var database = new NntpDbService(
            new MySqlNntpDbConnectionFactory(),
            Options.Create(new NntpDbOptions { ConnectionString = connectionString, StartupTimeout = TimeSpan.FromSeconds(15) }),
            NullLogger<NntpDbService>.Instance);
        await database.StartAsync(CancellationToken.None);
        var firstId = UniqueId();
        var secondId = UniqueId();
        var firstPartition = UniqueId();
        var secondPartition = UniqueId();
        var firstGroup = "d5.e2e.a." + firstId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var secondGroup = "d5.e2e.b." + secondId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var overviewDirectory = Path.Combine(Path.GetTempPath(), "overviewdb-e2e-" + Guid.NewGuid().ToString("N"));
        var numberingDirectory = Path.Combine(Path.GetTempPath(), "numbering-e2e-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(overviewDirectory);
        Directory.CreateDirectory(numberingDirectory);
        Process? overview = null;
        Process? numbering = null;
        RedisService? redisService = null;
        RabbitMqService? rabbit = null;
        IncomingSpoolWriterService? writer = null;
        ArticleIngestionQueue? queue = null;
        try
        {
            await using (var session = await database.OpenAsync())
            {
                await OverviewDbPlacementSchema.EnsureCreatedAsync(session);
            }

            await OverviewDbLiveMySql.RestoreLabLocatorShardSeedAsync(database);
            await InsertNumberingGroupAsync(connectionString, firstGroup);
            await InsertNumberingGroupAsync(connectionString, secondGroup);
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.CreateNewsgroupWithTailAsync(firstId, Encoding.ASCII.GetBytes(firstGroup), firstPartition, 8);
            await catalogue.CreateNewsgroupWithTailAsync(secondId, Encoding.ASCII.GetBytes(secondGroup), secondPartition, 8);

            numbering = StartNumbering(numberingDirectory, connectionString, redis.Host, redis.Port);
            redisService = new RedisService(
                new StackExchangeRedisConnectionFactory(),
                Options.Create(new RedisOptions { Host = [redis.Host], Port = redis.Port }),
                NullLogger<RedisService>.Instance);
            await redisService.StartAsync(CancellationToken.None);
            await WaitForHealthyHeartbeatAsync(redisService);

            var overviewPort = AllocatePort();
            var locatorPort = AllocatePort();
            var endpoint = "127.0.0.1:" + overviewPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
            overview = StartOverviewDb(overviewDirectory, endpoint, locatorPort, connectionString);
            await WaitForEndpointAsync(overviewPort);

            rabbit = await StartRabbitMqAsync(connectionString);
            var sink = new OverviewDbRemoteMembershipSink(
                new OverviewDbPlacementReader(database),
                new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10)));
            queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 8 });
            writer = CreateWriter(queue, redisService, rabbit, sink, [firstGroup, secondGroup]);
            await writer.StartAsync(CancellationToken.None);

            var firstMessageId = "<e2e-" + Guid.NewGuid().ToString("N") + "@example.test>";
            Assert.Equal(
                ArticleEnqueueResult.Accepted,
                await queue.EnqueueAsync(
                    CanonicalArticleText.CreateQueued(firstMessageId, InboundArticleProducer.TakeThis, newsgroups: firstGroup),
                    CancellationToken.None));
            var firstGeneration = (await catalogue.GetPartitionAsync(firstPartition)).Generation;
            var firstLookup = await WaitForPresentAsync(sink, firstGroup, firstMessageId, firstPartition, firstGeneration);
            await WaitForJournalIdleAsync(writer);
            Assert.True(firstLookup.Membership!.ArticleNumber > 0);

            Assert.Equal(
                ArticleEnqueueResult.Accepted,
                await queue.EnqueueAsync(
                    CanonicalArticleText.CreateQueued(firstMessageId, InboundArticleProducer.TakeThis, newsgroups: firstGroup),
                    CancellationToken.None));
            var duplicate = await WaitForPresentAsync(sink, firstGroup, firstMessageId, firstPartition, firstGeneration);
            await WaitForJournalIdleAsync(writer);
            Assert.Equal(firstLookup.Membership.ArticleNumber, duplicate.Membership!.ArticleNumber);

            var crossMessageId = "<e2e-x-" + Guid.NewGuid().ToString("N") + "@example.test>";
            Assert.Equal(
                ArticleEnqueueResult.Accepted,
                await queue.EnqueueAsync(
                    CanonicalArticleText.CreateQueued(
                        crossMessageId,
                        InboundArticleProducer.TakeThis,
                        newsgroups: firstGroup + "," + secondGroup),
                    CancellationToken.None));
            var secondGeneration = (await catalogue.GetPartitionAsync(secondPartition)).Generation;
            var crossFirst = await WaitForPresentAsync(sink, firstGroup, crossMessageId, firstPartition, firstGeneration);
            var crossSecond = await WaitForPresentAsync(sink, secondGroup, crossMessageId, secondPartition, secondGeneration);
            await WaitForJournalIdleAsync(writer);
            Assert.True(crossFirst.Membership!.ArticleNumber > 0);
            Assert.True(crossSecond.Membership!.ArticleNumber > 0);
            Assert.NotEqual(firstLookup.Membership.ArticleNumber, crossFirst.Membership.ArticleNumber);

            numbering.Kill(entireProcessTree: true);
            await numbering.WaitForExitAsync();
            numbering.Dispose();
            numbering = null;
            await WaitForHeartbeatExpiryAsync(redisService);

            var pendingId = "<e2e-hb-" + Guid.NewGuid().ToString("N") + "@example.test>";
            Assert.Equal(
                ArticleEnqueueResult.Accepted,
                await queue.EnqueueAsync(
                    CanonicalArticleText.CreateQueued(pendingId, InboundArticleProducer.TakeThis, newsgroups: firstGroup),
                    CancellationToken.None));
            await WaitForJournalPendingAsync(writer);
            await Task.Delay(1500);
            Assert.Contains(
                writer.OverviewJournal!.GetPending(),
                entry => Encoding.ASCII.GetString(OverviewArticleV1Codec.Decode(entry.Payload).MessageId) == pendingId);
            foreach (var pending in writer.OverviewJournal.GetPending())
            {
                foreach (var membership in writer.OverviewJournal.GetMemberships(pending.ProducerSeq))
                {
                    Assert.Equal(0UL, membership.ArticleNumber);
                }
            }

            await Task.Delay(TimeSpan.FromSeconds(16));
            numbering = StartNumbering(numberingDirectory, connectionString, redis.Host, redis.Port);
            await WaitForHealthyHeartbeatAsync(redisService);
            OverviewMembershipLookupResult recovered;
            try
            {
                recovered = await WaitForPresentAsync(sink, firstGroup, pendingId, firstPartition, firstGeneration);
            }
            catch (TimeoutException ex)
            {
                var pending = writer.OverviewJournal?.GetPending() ?? [];
                var detail = new StringBuilder(ex.Message);
                foreach (var entry in pending)
                {
                    detail.Append(" seq=").Append(entry.ProducerSeq);
                    foreach (var membership in writer.OverviewJournal!.GetMemberships(entry.ProducerSeq))
                    {
                        detail.Append(" part=").Append(membership.PartitionId)
                            .Append(" num=").Append(membership.ArticleNumber)
                            .Append(" state=").Append(membership.State)
                            .Append(" fail=").Append(membership.LastFailure);
                    }
                }

                detail.Append(" overviewAlive=").Append(overview is { HasExited: false });
                detail.Append(" numberingAlive=").Append(numbering is { HasExited: false });
                var evidence = Path.Combine(Path.GetTempPath(), "vectornntp-e2e-fail-" + Guid.NewGuid().ToString("N"));
                Kill(overview);
                Kill(numbering);
                overview = null;
                numbering = null;
                CopyLogs(overviewDirectory, Path.Combine(evidence, "overview"));
                CopyLogs(numberingDirectory, Path.Combine(evidence, "numbering"));
                detail.Append(" first=").Append(firstLookup.Membership!.ArticleNumber)
                    .Append(" cross=").Append(crossFirst.Membership!.ArticleNumber);
                detail.Append(" evidence=").Append(evidence);
                throw new TimeoutException(detail.ToString());
            }

            await WaitForJournalIdleAsync(writer);
            Assert.True(recovered.Membership!.ArticleNumber > 0);

            overview.Kill(entireProcessTree: true);
            await overview.WaitForExitAsync();
            overview.Dispose();
            overview = StartOverviewDb(overviewDirectory, endpoint, locatorPort, connectionString);
            await WaitForEndpointAsync(overviewPort);
            var afterRestart = await WaitForPresentAsync(sink, firstGroup, firstMessageId, firstPartition, firstGeneration);
            Assert.Equal(firstLookup.Membership.ArticleNumber, afterRestart.Membership!.ArticleNumber);

            queue.Complete();
            await writer.StopAsync(CancellationToken.None);
        }
        finally
        {
            if (writer is not null)
            {
                try
                {
                    queue?.Complete();
                    await writer.StopAsync(CancellationToken.None);
                }
                catch (Exception)
                {
                }
            }

            if (rabbit is not null)
            {
                await rabbit.StopAsync(CancellationToken.None);
                await rabbit.DisposeAsync();
            }

            if (redisService is not null)
            {
                await redisService.StopAsync(CancellationToken.None);
                await redisService.DisposeAsync();
            }

            Kill(overview);
            Kill(numbering);
            await DeleteNumberingGroupAsync(connectionString, firstGroup);
            await DeleteNumberingGroupAsync(connectionString, secondGroup);
            try
            {
                await OverviewDbLiveMySql.RestoreLabLocatorShardSeedAsync(database);
            }
            catch (Exception)
            {
            }

            await using var cleanup = await database.OpenAsync();
            await DeleteOverviewGroupAsync(cleanup, firstId);
            await DeleteOverviewGroupAsync(cleanup, secondId);
            await database.DisposeAsync();
            TryDelete(overviewDirectory);
            TryDelete(numberingDirectory);
        }
    }

    private static IncomingSpoolWriterService CreateWriter(
        IArticleIngestionQueue queue,
        IRedisService redis,
        IRabbitMqService rabbitMq,
        IOverviewDbMembershipSink sink,
        string[] groups)
    {
        var definitions = new NewsgroupDefinition[groups.Length];
        for (var i = 0; i < groups.Length; i++)
        {
            definitions[i] = new NewsgroupDefinition(groups[i], string.Empty, 2, 1, NewsgroupPostingStatus.Allowed);
        }

        var writer = new IncomingSpoolWriterService(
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
            catalogue: new StaticNewsgroupCatalogue(NewsgroupSnapshot.Create(definitions)),
            redis: redis,
            rabbitMq: rabbitMq);
        writer.OverviewMembershipSink = sink;
        return writer;
    }

    private static Process StartNumbering(string dataDirectory, string connectionString, string redisHost, int redisPort)
    {
        var exe = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.NumberingService.exe");
        Assert.True(File.Exists(exe), "NumberingService executable is missing from the test output.");
        var start = new ProcessStartInfo
        {
            FileName = exe,
            WorkingDirectory = AppContext.BaseDirectory,
            UseShellExecute = false,
        };
        start.Environment["ConnectionStrings__NntpDB"] = connectionString;
        start.Environment["Numbering__DataDirectory"] = dataDirectory;
        start.Environment["Numbering__Logging__File__LogDir"] = Path.Combine(dataDirectory, "logs");
        start.Environment["Numbering__BloomFilterMemoryBytes"] = "8388608";
        start.Environment["Redis__Host__0"] = redisHost;
        start.Environment["Redis__Port"] = redisPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        return Process.Start(start) ?? throw new InvalidOperationException("NumberingService failed to start.");
    }

    private static Process StartOverviewDb(string dataDirectory, string endpoint, int locatorPort, string connectionString)
    {
        var exe = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.exe");
        Assert.True(File.Exists(exe), "OverviewDB production host executable is missing from the test output.");
        var start = new ProcessStartInfo
        {
            FileName = exe,
            UseShellExecute = false,
        };
        start.Environment["OverviewDb__DataDirectory"] = dataDirectory;
        start.Environment["OverviewDb__ServerId"] = "1";
        start.Environment["OverviewDb__QueryEndpoint"] = endpoint;
        start.Environment["OverviewDb__LocatorListenAddress"] = "127.0.0.1";
        start.Environment["OverviewDb__LocatorListenPort"] = locatorPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["OverviewDb__LocatorAdvertisedAddress"] = "127.0.0.1";
        start.Environment["OverviewDb__LocatorAdvertisedPort"] = locatorPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
        start.Environment["OverviewDb__Logging__File__LogDir"] = Path.Combine(dataDirectory, "logs");
        start.Environment["ConnectionStrings__NntpDB"] = connectionString;
        return Process.Start(start) ?? throw new InvalidOperationException("OverviewDB production host failed to start.");
    }

    private static async Task<RabbitMqService> StartRabbitMqAsync(string connectionString)
    {
        await using var mysql = new MySqlConnection(connectionString);
        await mysql.OpenAsync();
        await using var command = mysql.CreateCommand();
        command.CommandText =
            """
            SELECT rabbitmqhosts, rabbitmqport, rabbitmqenablessl, rabbitmqvirtualhost,
                   rabbitmqusername, rabbitmqpassword
            FROM nntpsharedconfig LIMIT 1;
            """;
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        var options = new RabbitMqOptions
        {
            Hosts = reader.GetString(0).Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries),
            Port = reader.GetInt32(1),
            EnableSsl = reader.GetInt32(2) != 0,
            VirtualHost = reader.GetString(3),
            Username = reader.GetString(4),
            Password = reader.GetString(5),
        };
        var rabbit = new RabbitMqService(
            new RabbitMqClientConnectionFactory(NullLogger<RabbitMqClientConnectionFactory>.Instance),
            Options.Create(options),
            new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.TransitService.Tests.e2e"),
            NullLogger<RabbitMqService>.Instance);
        await rabbit.StartAsync(CancellationToken.None);
        return rabbit;
    }

    private static async Task WaitForHealthyHeartbeatAsync(IRedisService redis)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        while (!timeout.IsCancellationRequested)
        {
            var payload = await redis.GetAsync(NumberingHeartbeatCodec.Key, timeout.Token);
            if (payload is not null
                && NumberingHeartbeatCodec.TryDecode(payload, out var heartbeat)
                && heartbeat.Readiness == NumberingHeartbeatReadiness.Healthy
                && heartbeat.AcceptingBatches)
            {
                return;
            }

            await Task.Delay(100, timeout.Token);
        }

        throw new TimeoutException("NumberingService did not publish a Healthy heartbeat.");
    }

    private static async Task WaitForHeartbeatExpiryAsync(IRedisService redis)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        while (!timeout.IsCancellationRequested)
        {
            var payload = await redis.GetAsync(NumberingHeartbeatCodec.Key, timeout.Token);
            if (payload is null)
            {
                return;
            }

            await Task.Delay(100, timeout.Token);
        }

        throw new TimeoutException("NumberingService heartbeat did not expire.");
    }

    private static async Task<OverviewMembershipLookupResult> WaitForPresentAsync(
        IOverviewDbMembershipSink sink,
        string group,
        string messageId,
        ulong partitionId,
        ulong generation)
    {
        var deadline = DateTime.UtcNow.AddSeconds(40);
        OverviewMembershipLookupResult? last = null;
        while (DateTime.UtcNow < deadline)
        {
            last = await sink.TryGetMembershipAsync(
                Encoding.ASCII.GetBytes(group),
                Encoding.ASCII.GetBytes(messageId),
                partitionId,
                generation);
            if (last.Status == OverviewMembershipLookupStatus.Present)
            {
                return last;
            }

            await Task.Delay(100);
        }

        throw new TimeoutException(
            "OverviewDB did not expose the numbered membership. Last status="
            + last?.Status
            + " reason="
            + last?.FailureReason);
    }

    private static async Task WaitForJournalIdleAsync(IncomingSpoolWriterService writer)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline)
        {
            if (writer.OverviewJournal?.GetPending() is { Length: 0 })
            {
                return;
            }

            await Task.Delay(50);
        }

        var pending = writer.OverviewJournal?.GetPending() ?? [];
        var detail = new StringBuilder();
        foreach (var entry in pending)
        {
            detail.Append(" seq=").Append(entry.ProducerSeq);
            foreach (var membership in writer.OverviewJournal!.GetMemberships(entry.ProducerSeq))
            {
                detail.Append(" part=").Append(membership.PartitionId)
                    .Append(" num=").Append(membership.ArticleNumber)
                    .Append(" state=").Append(membership.State)
                    .Append(" fail=").Append(membership.LastFailure);
            }
        }

        throw new TimeoutException("Transit journal did not settle pending numbering work." + detail);
    }

    private static async Task WaitForJournalPendingAsync(IncomingSpoolWriterService writer)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!timeout.IsCancellationRequested)
        {
            if (writer.OverviewJournal?.GetPending() is { Length: > 0 })
            {
                return;
            }

            await Task.Delay(50, timeout.Token);
        }

        throw new TimeoutException("Transit journal did not retain pending work.");
    }

    private static async Task WaitForEndpointAsync(int port)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (!timeout.IsCancellationRequested)
        {
            try
            {
                using var client = new TcpClient();
                await client.ConnectAsync("127.0.0.1", port, timeout.Token);
                return;
            }
            catch (Exception) when (!timeout.IsCancellationRequested)
            {
                await Task.Delay(50, timeout.Token);
            }
        }

        throw new TimeoutException("OverviewDB production host did not bind the membership endpoint.");
    }

    private static async Task InsertNumberingGroupAsync(string connectionString, string groupName)
    {
        await using var connection = new MySqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText =
            """
            INSERT INTO nntpgroups(
              group_name, group_description, count_high, count_low, posting_status,
              last_update, last_stored_message_id, last_stored_article_date, last_stored_article_number)
            VALUES (@name, '', 0, 0, 'y', UTC_TIMESTAMP(), '', 0, 0);
            """;
        command.Parameters.AddWithValue("@name", groupName);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task DeleteNumberingGroupAsync(string connectionString, string groupName)
    {
        await using var connection = new MySqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "DELETE FROM nntpgroups WHERE group_name = @name;";
        command.Parameters.AddWithValue("@name", groupName);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task DeleteOverviewGroupAsync(INntpDbSession session, ulong id)
    {
        await DeleteAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", id);
        await DeleteAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", id);
        await DeleteAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", id);
        await DeleteAsync(session, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", id);
        await DeleteAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", id);
        await DeleteAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", id);
    }

    private static async Task DeleteAsync(INntpDbSession session, string sql, ulong id)
    {
        await using var command = session.CreateCommand();
        command.CommandText = sql;
        OverviewDbUnsigned64.Add(command, "@id", id);
        await command.ExecuteNonQueryAsync();
    }

    private static (string Host, int Port) ParseRedis()
    {
        var value = Environment.GetEnvironmentVariable("VECTORNNTP_REDIS_INTEGRATION")
            ?? throw new InvalidOperationException("VECTORNNTP_REDIS_INTEGRATION is required.");
        var parts = value.Split(':');
        return (parts[0], int.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture));
    }

    private static ulong UniqueId() => 1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);

    private static int AllocatePort()
    {
        var listener = new TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static void Kill(Process? process)
    {
        if (process is null)
        {
            return;
        }

        try
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }
        }
        catch (InvalidOperationException)
        {
        }

        process.Dispose();
    }

    private static void CopyLogs(string source, string destination)
    {
        try
        {
            if (!Directory.Exists(source))
            {
                return;
            }

            Directory.CreateDirectory(destination);
            foreach (var file in Directory.GetFiles(source, "*", SearchOption.AllDirectories))
            {
                var relative = Path.GetRelativePath(source, file);
                var target = Path.Combine(destination, relative);
                Directory.CreateDirectory(Path.GetDirectoryName(target)!);
                File.Copy(file, target, overwrite: true);
            }
        }
        catch (IOException)
        {
        }
    }

    private static void TryDelete(string path)
    {
        try
        {
            Directory.Delete(path, recursive: true);
        }
        catch (IOException)
        {
        }
    }
}
