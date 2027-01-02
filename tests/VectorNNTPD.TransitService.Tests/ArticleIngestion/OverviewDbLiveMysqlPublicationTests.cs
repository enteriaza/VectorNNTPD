using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.TransitService.ArticleIngestion.OverviewDb;
using VectorNNTPD.TransitService.Tests.Fixtures;

namespace VectorNNTPD.TransitService.Tests.ArticleIngestion;

/// <summary>Live Transit membership publication against MySQL and an independent OverviewDB production host.</summary>
[Collection(OverviewDbLiveHostCollection.Name)]
public sealed class OverviewDbLiveMysqlPublicationTests
{
    [OverviewDbLiveMySqlFact]
    public async Task LiveProductionHost_PublishesFrozenMembership_AndRecoversAfterRestart()
    {
        var connectionString = OverviewDbLiveMySql.TryGetConnectionString()
            ?? throw new InvalidOperationException(OverviewDbLiveMySql.SkipReason);
        var database = new NntpDbService(
            new MySqlNntpDbConnectionFactory(),
            Options.Create(new NntpDbOptions { ConnectionString = connectionString, StartupTimeout = TimeSpan.FromSeconds(15) }),
            NullLogger<NntpDbService>.Instance);
        await database.StartAsync(CancellationToken.None);
        var newsgroupId = 1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);
        var partitionId = 1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);
        var name = "d5.transit." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var dataDirectory = Path.Combine(Path.GetTempPath(), "overviewdb-transit-live-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDirectory);
        var journalDirectory = OverviewDbJournalTestSupport.CreateDirectory();
        Process? process = null;
        try
        {
            await using (var session = await database.OpenAsync())
            {
                await OverviewDbPlacementSchema.EnsureCreatedAsync(session);
            }

            await OverviewDbLiveMySql.RestoreLabLocatorShardSeedAsync(database);
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.CreateNewsgroupWithTailAsync(newsgroupId, Encoding.ASCII.GetBytes(name), partitionId, 8);
            var port = AllocatePort();
            var locatorPort = AllocatePort();
            var endpoint = "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
            process = StartOverviewDb(dataDirectory, endpoint, locatorPort, connectionString);
            await WaitForEndpointAsync(port);

            OverviewJournalMembership membership;
            var sink = new OverviewDbRemoteMembershipSink(
                new OverviewDbPlacementReader(database),
                new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10)));
            using (var journal = OverviewPublisherJournal.Open(journalDirectory))
            {
                var entry = journal.Append(CreateRecord("<transit-live@example.com>", name));
                var publication = new OverviewMembershipPublication(journal, sink);
                await publication.FreezePendingAsync();
                foreach (var frozen in journal.GetMemberships(entry.ProducerSeq))
                {
                    journal.RecordMembershipAllocated(entry.ProducerSeq, frozen.Newsgroup, 7);
                }

                Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq));
                membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
                Assert.True(membership.IsComplete);
                Assert.Equal(partitionId, membership.PartitionId);
                Assert.Equal(1UL, membership.ProducerSeq);
            }

            process.Kill(entireProcessTree: true);
            await process.WaitForExitAsync();
            process.Dispose();
            process = StartOverviewDb(dataDirectory, endpoint, locatorPort, connectionString);
            await WaitForEndpointAsync(port);

            using var recovered = OverviewPublisherJournal.Open(journalDirectory);
            Assert.Empty(recovered.GetPending());
            var lookup = await WaitForPresentAsync(
                sink,
                name,
                "<transit-live@example.com>",
                partitionId,
                membership.Generation);
            Assert.Equal(OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(membership.ArticleNumber, lookup.Membership!.ArticleNumber);
            Assert.Equal(membership.ProducerSeq, lookup.Membership.ProducerSeq);

            await using var cleanup = await database.OpenAsync();
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", newsgroupId);
        }
        finally
        {
            if (process is not null)
            {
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

            try
            {
                await OverviewDbLiveMySql.RestoreLabLocatorShardSeedAsync(database);
            }
            catch (Exception)
            {
            }

            await database.DisposeAsync();
            TryDelete(dataDirectory);
            TryDelete(journalDirectory);
        }
    }

    [OverviewDbLiveMySqlFact]
    public async Task UnavailableEndpoint_IsNotTreatedAsAbsence()
    {
        var connectionString = OverviewDbLiveMySql.TryGetConnectionString()
            ?? throw new InvalidOperationException(OverviewDbLiveMySql.SkipReason);
        var database = new NntpDbService(
            new MySqlNntpDbConnectionFactory(),
            Options.Create(new NntpDbOptions { ConnectionString = connectionString, StartupTimeout = TimeSpan.FromSeconds(15) }),
            NullLogger<NntpDbService>.Instance);
        await database.StartAsync(CancellationToken.None);
        var newsgroupId = 1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);
        var partitionId = 1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);
        var name = "d5.transit.down." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
        try
        {
            await using (var session = await database.OpenAsync())
            {
                await OverviewDbPlacementSchema.EnsureCreatedAsync(session);
            }

            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.CreateNewsgroupWithTailAsync(newsgroupId, Encoding.ASCII.GetBytes(name), partitionId, 8);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:1");
            var sink = new OverviewDbRemoteMembershipSink(
                new OverviewDbPlacementReader(database),
                new OverviewMembershipRpcClient(TimeSpan.FromSeconds(2)));
            var lookup = await sink.TryGetMembershipAsync(
                Encoding.ASCII.GetBytes(name),
                "<transit-down@example.com>"u8.ToArray(),
                partitionId,
                1);
            Assert.Equal(OverviewMembershipLookupStatus.PartitionUnavailable, lookup.Status);

            await using var cleanup = await database.OpenAsync();
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", newsgroupId);
            await DeleteAsync(cleanup, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", newsgroupId);
        }
        finally
        {
            await database.DisposeAsync();
        }
    }

    private static Process StartOverviewDb(string dataDirectory, string endpoint, int locatorPort, string connectionString)
    {
        var exe = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.exe");
        Assert.True(File.Exists(exe), "OverviewDB production host executable is missing from the test output.");
        var start = new ProcessStartInfo
        {
            FileName = exe,
            UseShellExecute = false,
            RedirectStandardOutput = false,
            RedirectStandardError = false,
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
        var process = Process.Start(start) ?? throw new InvalidOperationException("OverviewDB production host failed to start.");
        return process;
    }

    private static async Task<OverviewMembershipLookupResult> WaitForPresentAsync(
        IOverviewDbMembershipSink sink,
        string group,
        string messageId,
        ulong partitionId,
        ulong generation)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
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
            "OverviewDB did not expose the recovered membership. Last status="
            + last?.Status
            + " reason="
            + last?.FailureReason);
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

    private static int AllocatePort()
    {
        var listener = new TcpListener(System.Net.IPAddress.Loopback, 0);
        listener.Start();
        var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static ArticleRecord CreateRecord(string messageId, string group)
    {
        var destuffed =
            "Path: peer.example\r\n" +
            "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
            "Message-ID: " + messageId + "\r\n" +
            "Newsgroups: " + group + "\r\n" +
            "From: user@example.test\r\n" +
            "Subject: transit-live\r\n" +
            "\r\n" +
            "body\r\n";
        var created = ArticleRecordFactory.TryCreate(
            new NntpArticleParser("nntpd01.usenet.ninja"),
            Encoding.ASCII.GetBytes(destuffed));
        Assert.True(created.IsAccepted);
        return created.Record;
    }

    private static async Task DeleteAsync(INntpDbSession session, string sql, ulong id)
    {
        await using var command = session.CreateCommand();
        command.CommandText = sql;
        OverviewDbUnsigned64.Add(command, "@id", id);
        await command.ExecuteNonQueryAsync();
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
