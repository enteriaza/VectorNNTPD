using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Membership;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Breaks durable membership publication into measured steps on the production path.
    /// </summary>
    /// <remarks>
    /// Invoked only through <c>--bench-d6-profile</c>. Ordinary <c>dotnet test</c> does not run it.
    /// Live MySQL workloads restore UniqueId-range inventory afterwards. Connection strings are never written.
    /// </remarks>
    internal static class OverviewDbD6Profile
    {
        /// <summary>Runs local and live step profiles and writes reports under <paramref name="outputDirectory"/>.</summary>
        /// <param name="outputDirectory">Report directory.</param>
        /// <returns>Zero on success. Non-zero when a required live measurement fails.</returns>
        internal static async Task<int> RunAsync(string outputDirectory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
            Directory.CreateDirectory(outputDirectory);
            var scratch = Path.Combine(Path.GetTempPath(), "overviewdb-d6-profile-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(scratch);
            var results = new List<OverviewDbD6Result>();
            var notes = new List<string>();
            var connectionString = OverviewDbD6Lab.TryGetConnectionString();
            var mysqlVersion = string.Empty;
            var mysqlLocation = "not-configured";
            try
            {
                await MeasureLocalCostsAsync(Path.Combine(scratch, "local"), results, notes).ConfigureAwait(false);
                if (connectionString is null)
                {
                    notes.Add("live_mysql=skipped ConnectionStrings__NntpDB and VECTORNNTP_NNTPDB_INTEGRATION were unset.");
                }
                else
                {
                    var database = await OverviewDbD6Lab.StartDatabaseAsync(connectionString).ConfigureAwait(false);
                    await using (database.ConfigureAwait(false))
                    {
                        await OverviewDbD6Lab.RestoreLabTestInventoryAsync(database).ConfigureAwait(false);
                        mysqlVersion = await OverviewDbD6Lab.ReadMysqlVersionAsync(database).ConfigureAwait(false);
                        mysqlLocation = await OverviewDbD6Lab.ReadMysqlHostAsync(database).ConfigureAwait(false);
                        await MeasureLiveCostsAsync(
                                database,
                                connectionString,
                                Path.Combine(scratch, "live"),
                                results,
                                notes)
                            .ConfigureAwait(false);
                    }
                }

                OverviewDbD6Measurement.WriteEnvironment(outputDirectory, mysqlVersion, mysqlLocation, notes);
                OverviewDbD6Measurement.WriteResults(outputDirectory, "d6-profile", results);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-profile-notes.txt"), notes);
                Console.WriteLine("output=" + outputDirectory);
                return notes.Exists(static note => note.StartsWith("live-profile-failure=", StringComparison.Ordinal))
                    ? 1
                    : 0;
            }
            catch (Exception ex)
            {
                notes.Add("live-profile-failure=" + ex.GetType().Name + ": " + ex.Message);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-profile-notes.txt"), notes);
                Console.Error.WriteLine(ex);
                return 1;
            }
        }

        private static async Task MeasureLocalCostsAsync(
            string root,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            Directory.CreateDirectory(root);
            await MeasureRawFlushesAsync(Path.Combine(root, "flush"), results).ConfigureAwait(false);
            await MeasureLocatorStoreBreakdownAsync(Path.Combine(root, "store"), results, notes).ConfigureAwait(false);
            MeasureJournalFlushes(Path.Combine(root, "journal"), results, notes);
            await MeasureTcpConnectAsync(results).ConfigureAwait(false);
        }

        private static async Task MeasureRawFlushesAsync(string directory, List<OverviewDbD6Result> results)
        {
            Directory.CreateDirectory(directory);
            var path = Path.Combine(directory, "flush.bin");
            await using var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None);
            var payload = new byte[128];
            results.Add(await MeasureAsync(
                "raw-write-no-flush",
                200,
                _ =>
                {
                    stream.Write(payload);
                    return Task.CompletedTask;
                }).ConfigureAwait(false));
            results.Add(await MeasureAsync(
                "raw-flush-file-buffers",
                80,
                _ =>
                {
                    stream.Write(payload);
                    PlatformDurableStorage.Instance.FlushFile(stream);
                    return Task.CompletedTask;
                }).ConfigureAwait(false));
            results.Add(await MeasureAsync(
                "raw-flush-directory",
                80,
                _ =>
                {
                    PlatformDurableStorage.Instance.FlushDirectory(directory);
                    return Task.CompletedTask;
                }).ConfigureAwait(false));
        }

        private static async Task MeasureLocatorStoreBreakdownAsync(
            string directory,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            Directory.CreateDirectory(directory);
            var storage = new CountingDurableStorage();
            var options = new LocatorShardOptions
            {
                DataDirectory = directory,
                ShardId = 7,
                Storage = storage,
                MaxSegmentBytes = 256L * 1024 * 1024,
            };
            await using var store = await LocatorShardStore.OpenAsync(options).ConfigureAwait(false);
            const int count = 200;
            var flushBefore = storage.FlushFileCount;
            var dirBefore = storage.FlushDirectoryCount;
            var flushMsBefore = storage.FlushFileMilliseconds;
            var dirMsBefore = storage.FlushDirectoryMilliseconds;
            results.Add(await MeasureAsync(
                "locator-store-insert-instrumented",
                count,
                async i =>
                {
                    await store.UpsertAsync(
                        OverviewDbD6Lab.MessageId(i),
                        OverviewDbD6Lab.Newsgroup(i),
                        3,
                        OverviewDbD6Lab.ArticleNumber(i)).ConfigureAwait(false);
                }).ConfigureAwait(false));
            var flushCount = storage.FlushFileCount - flushBefore;
            var dirCount = storage.FlushDirectoryCount - dirBefore;
            notes.Add(
                "locator-insert-flush-file-calls=" + flushCount.ToString(CultureInfo.InvariantCulture)
                + " per_insert=" + (flushCount / (double)count).ToString("0.###", CultureInfo.InvariantCulture)
                + " flush_file_ms=" + (storage.FlushFileMilliseconds - flushMsBefore).ToString("0.###", CultureInfo.InvariantCulture)
                + " flush_directory_calls=" + dirCount.ToString(CultureInfo.InvariantCulture)
                + " per_insert=" + (dirCount / (double)count).ToString("0.###", CultureInfo.InvariantCulture)
                + " flush_directory_ms=" + (storage.FlushDirectoryMilliseconds - dirMsBefore).ToString("0.###", CultureInfo.InvariantCulture));
            var shardDirectory = LocatorShardStore.ShardDirectory(directory, 7);
            var logBytes = Directory.GetFiles(Path.Combine(shardDirectory, "log"), "*.ovll").Sum(static path => new FileInfo(path).Length);
            notes.Add(
                "locator-log-bytes=" + logBytes.ToString(CultureInfo.InvariantCulture)
                + " memberships=" + store.MembershipCount.ToString(CultureInfo.InvariantCulture)
                + " bytes_per_membership=" + (logBytes / (double)Math.Max(1, store.MembershipCount)).ToString("0.###", CultureInfo.InvariantCulture));
            const int concurrent = 64;
            var concurrentWatch = Stopwatch.StartNew();
            var concurrentTasks = new Task[concurrent];
            for (var i = 0; i < concurrent; i++)
            {
                var index = 10_000 + i;
                concurrentTasks[i] = store.UpsertAsync(
                    OverviewDbD6Lab.MessageId(index),
                    OverviewDbD6Lab.Newsgroup(index),
                    3,
                    OverviewDbD6Lab.ArticleNumber(index)).AsTask();
            }

            await Task.WhenAll(concurrentTasks).ConfigureAwait(false);
            concurrentWatch.Stop();
            notes.Add(
                "locator-concurrent-inserts=" + concurrent.ToString(CultureInfo.InvariantCulture)
                + " duration_ms=" + concurrentWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                + " ops_per_second=" + (concurrent / concurrentWatch.Elapsed.TotalSeconds).ToString("0.###", CultureInfo.InvariantCulture)
                + " memberships=" + store.MembershipCount.ToString(CultureInfo.InvariantCulture));
            var heapBefore = GC.GetTotalMemory(true);
            notes.Add("locator-index-heap-bytes=" + heapBefore.ToString(CultureInfo.InvariantCulture));
        }

        private static void MeasureJournalFlushes(string directory, List<OverviewDbD6Result> results, List<string> notes)
        {
            Directory.CreateDirectory(directory);
            using var journal = OverviewPublisherJournal.Open(directory);
            const int count = 40;
            var appendLatencies = new List<double>(count);
            var completedLatencies = new List<double>(count);
            var appendWatch = Stopwatch.StartNew();
            for (var i = 0; i < count; i++)
            {
                var record = OverviewDbD6Lab.CreateRecord(
                    "<profile.journal." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                    "alt.test");
                var started = Stopwatch.GetTimestamp();
                var entry = journal.Append(record);
                appendLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                journal.RecordMembershipResolved(entry.ProducerSeq, Encoding.ASCII.GetBytes("alt.test"), 11, 21, 1, 1);
                journal.AssignMembershipSequence(entry.ProducerSeq, Encoding.ASCII.GetBytes("alt.test"), (ulong)i + 1);
                journal.RecordMembershipAttempted(entry.ProducerSeq, Encoding.ASCII.GetBytes("alt.test"));
                var committedStarted = Stopwatch.GetTimestamp();
                journal.RecordMembershipCommitted(entry.ProducerSeq, Encoding.ASCII.GetBytes("alt.test"), (ulong)i + 1, (ulong)i + 1);
                journal.MarkLogicalCompleted(entry.ProducerSeq);
                completedLatencies.Add(Stopwatch.GetElapsedTime(committedStarted).TotalMilliseconds);
            }

            appendWatch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize("journal-append-flush", appendLatencies, appendWatch.Elapsed, 0, null, 0));
            results.Add(OverviewDbD6Measurement.Summarize("journal-commit-and-complete-flush", completedLatencies, appendWatch.Elapsed, 0, null, 0));
            notes.Add("journal-state-flushes-per-single-group-article=6 (append, resolved, assigned, attempted, committed, logical-completed)");
        }

        private static async Task MeasureTcpConnectAsync(List<OverviewDbD6Result> results)
        {
            var listener = new TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            var accept = AcceptLoopAsync(listener);
            try
            {
                results.Add(await MeasureAsync(
                    "tcp-connect-loopback-per-call",
                    80,
                    async _ =>
                    {
                        using var client = new TcpClient();
                        await client.ConnectAsync("127.0.0.1", port).ConfigureAwait(false);
                    }).ConfigureAwait(false));
                using var persistent = new TcpClient();
                await persistent.ConnectAsync("127.0.0.1", port).ConfigureAwait(false);
                results.Add(await MeasureAsync(
                    "tcp-already-connected-noop",
                    80,
                    _ => Task.CompletedTask).ConfigureAwait(false));
            }
            finally
            {
                listener.Stop();
                try
                {
                    await accept.ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is SocketException or ObjectDisposedException or InvalidOperationException)
                {
                    _ = ex;
                }
            }
        }

        private static async Task AcceptLoopAsync(TcpListener listener)
        {
            var accepted = new List<TcpClient>();
            try
            {
                while (true)
                {
                    accepted.Add(await listener.AcceptTcpClientAsync().ConfigureAwait(false));
                }
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException or InvalidOperationException)
            {
                _ = ex;
            }
            finally
            {
                foreach (var client in accepted)
                {
                    client.Dispose();
                }
            }
        }

        private static async Task MeasureLiveCostsAsync(
            NntpDbService database,
            string connectionString,
            string root,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            Directory.CreateDirectory(root);
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync().ConfigureAwait(false);
            results.Add(await MeasureAsync(
                "mysql-list-locator-shards",
                40,
                async _ =>
                {
                    var shards = await catalogue.ListLocatorShardsAsync().ConfigureAwait(false);
                    if (shards.Length == 0)
                    {
                        throw new InvalidOperationException("Locator shard catalogue is empty.");
                    }
                }).ConfigureAwait(false));
            results.Add(await MeasureAsync(
                "mysql-acquire-release-shard-fence",
                40,
                async _ =>
                {
                    await using var fence = await catalogue.AcquireShardFenceAsync(1, 1).ConfigureAwait(false);
                    await fence.ConfirmHeldAsync().ConfigureAwait(false);
                }).ConfigureAwait(false));
            results.Add(await MeasureConcurrentFenceAsync(
                catalogue,
                "mysql-acquire-release-16-distinct-shards",
                concurrency: 16,
                rounds: 20,
                includeWriteAuthority: false).ConfigureAwait(false));
            results.Add(await MeasureConcurrentFenceAsync(
                catalogue,
                "mysql-write-authority-16-distinct-shards",
                concurrency: 16,
                rounds: 20,
                includeWriteAuthority: true).ConfigureAwait(false));
            results.Add(await MeasureConcurrentFenceAsync(
                catalogue,
                "mysql-acquire-release-32-distinct-shards",
                concurrency: 32,
                rounds: 12,
                includeWriteAuthority: false).ConfigureAwait(false));
            results.Add(await MeasureAsync(
                "mysql-get-locator-bucket-and-shard",
                40,
                async i =>
                {
                    var bucket = LocatorHash.BucketId(OverviewDbD6Lab.MessageId(i));
                    var shardId = await catalogue.GetLocatorBucketShardAsync(bucket).ConfigureAwait(false);
                    _ = await catalogue.GetLocatorShardAsync(shardId).ConfigureAwait(false);
                    _ = await catalogue.GetServerAsync(1).ConfigureAwait(false);
                }).ConfigureAwait(false));
            results.Add(await MeasureAsync(
                "mysql-get-locator-shards-batch-32",
                40,
                async _ =>
                {
                    var ids = new ulong[32];
                    for (var i = 0; i < ids.Length; i++)
                    {
                        ids[i] = (ulong)(i + 1);
                    }

                    var shards = await catalogue.GetLocatorShardsAsync(ids).ConfigureAwait(false);
                    if (shards.Count != ids.Length)
                    {
                        throw new InvalidOperationException("Batch locator shard read missed a live row.");
                    }
                }).ConfigureAwait(false));

            var queryPort = OverviewDbD6Lab.AllocatePort();
            var locatorPort = OverviewDbD6Lab.AllocatePort();
            var groupId = OverviewDbD6Lab.UniqueId();
            var partitionId = OverviewDbD6Lab.UniqueId();
            var groupName = "d6.profile." + groupId.ToString(CultureInfo.InvariantCulture);
            await catalogue.CreateNewsgroupWithTailAsync(
                groupId,
                Encoding.ASCII.GetBytes(groupName),
                partitionId,
                1_000_000).ConfigureAwait(false);
            results.Add(await MeasureAsync(
                "mysql-get-partition",
                40,
                async _ =>
                {
                    var live = await catalogue.GetPartitionAsync(partitionId).ConfigureAwait(false);
                    if (live.PartitionId != partitionId)
                    {
                        throw new InvalidOperationException("Live partition read returned a different identity.");
                    }
                }).ConfigureAwait(false));
            results.Add(await MeasureAsync(
                "mysql-acquire-release-partition-fence",
                40,
                async _ =>
                {
                    var live = await catalogue.GetPartitionAsync(partitionId).ConfigureAwait(false);
                    await using var fence = await catalogue.AcquireAppendFenceAsync(partitionId, live.Generation)
                        .ConfigureAwait(false);
                    await fence.ConfirmHeldAsync().ConfigureAwait(false);
                }).ConfigureAwait(false));
            IHost? host = null;
            try
            {
                host = await OverviewDbD6Lab.StartProductionHostAsync(
                    Path.Combine(root, "server-1"),
                    connectionString,
                    1,
                    queryPort,
                    locatorPort).ConfigureAwait(false);
                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                var hostCatalogue = host.Services.GetRequiredService<IOverviewDbPlacementCatalogue>();
                results.Add(await MeasureAsync(
                    "host-mysql-get-partition-before-publish",
                    40,
                    async _ =>
                    {
                        var live = await hostCatalogue.GetPartitionAsync(partitionId).ConfigureAwait(false);
                        if (live.PartitionId != partitionId)
                        {
                            throw new InvalidOperationException("Host partition read returned a different identity.");
                        }
                    }).ConfigureAwait(false));
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10));
                var journalDirectory = Path.Combine(root, "journal");
                using var journal = OverviewPublisherJournal.Open(journalDirectory);
                var inner = new OverviewDbD6MembershipSink(catalogue, client);
                var timing = new TimingMembershipSink(inner);
                var publication = new OverviewMembershipPublication(journal, timing);

                const int warmup = 4;
                for (var i = 0; i < warmup; i++)
                {
                    var record = OverviewDbD6Lab.CreateRecord(
                        "<d6.profile.warmup." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                        groupName);
                    var entry = journal.Append(record);
                    if (!await publication.PublishLogicalAsync(entry.ProducerSeq).ConfigureAwait(false))
                    {
                        throw new InvalidOperationException("Warmup publication did not complete.");
                    }
                }

                timing.Reset();
                const int iterations = 40;
                var logicalLatencies = new List<double>(iterations);
                var journalAppendLatencies = new List<double>(iterations);
                var watch = Stopwatch.StartNew();
                var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
                for (var i = 0; i < iterations; i++)
                {
                    var record = OverviewDbD6Lab.CreateRecord(
                        "<d6.profile.pub." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                        groupName);
                    var appendStarted = Stopwatch.GetTimestamp();
                    var entry = journal.Append(record);
                    journalAppendLatencies.Add(Stopwatch.GetElapsedTime(appendStarted).TotalMilliseconds);
                    var started = Stopwatch.GetTimestamp();
                    if (!await publication.PublishLogicalAsync(entry.ProducerSeq).ConfigureAwait(false))
                    {
                        throw new InvalidOperationException("Profile publication did not complete.");
                    }

                    logicalLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                }

                watch.Stop();
                var allocated = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
                results.Add(OverviewDbD6Measurement.Summarize(
                    "profile-journal-append",
                    journalAppendLatencies,
                    watch.Elapsed,
                    0,
                    null,
                    0));
                results.Add(OverviewDbD6Measurement.Summarize(
                    "profile-membership-ack-single-group",
                    logicalLatencies,
                    watch.Elapsed,
                    0,
                    allocated,
                    0));
                results.Add(timing.Summarize("profile-sink-lookup"));
                results.Add(timing.Summarize("profile-sink-resolve"));
                results.Add(timing.Summarize("profile-sink-assign-sequence"));
                results.Add(timing.Summarize("profile-sink-publish"));
                var accounted = timing.Median("profile-sink-lookup")
                    + timing.Median("profile-sink-resolve")
                    + timing.Median("profile-sink-assign-sequence")
                    + timing.Median("profile-sink-publish");
                var logicalMedian = Median(logicalLatencies);
                notes.Add(
                    "publication-accounted-sink-median-ms=" + accounted.ToString("0.###", CultureInfo.InvariantCulture)
                    + " logical-median-ms=" + logicalMedian.ToString("0.###", CultureInfo.InvariantCulture)
                    + " unaccounted-journal-and-orchestration-ms=" + (logicalMedian - accounted).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("query-endpoint=" + endpoint);
                notes.Add("commit-interval-ms=5 linger is included in sink-publish because membership ingest submits one record per RPC.");
                notes.Add("rpc=persistent-pool lookup-and-publish max-connections-per-endpoint="
                    + OverviewPersistentRpc.DefaultMaxConnectionsPerEndpoint.ToString(CultureInfo.InvariantCulture));

                var lookupClient = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10));
                var server = await catalogue.GetServerAsync(1).ConfigureAwait(false);
                timing.Reset();
                OverviewMembershipBatchTimings.Reset();
                const int pipelineCount = 128;
                for (var i = 0; i < pipelineCount; i++)
                {
                    journal.Append(OverviewDbD6Lab.CreateRecord(
                        "<d6.profile.pipe." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                        groupName));
                }

                var pipelineWatch = Stopwatch.StartNew();
                await publication.PublishPendingAsync().ConfigureAwait(false);
                pipelineWatch.Stop();
                notes.Add("pipeline-includes=freeze-lookup-resolve,range-assign,batch-or-fallback-publish,journal-window-flush");
                notes.Add(
                    "pipeline-sink-lookup-count=" + timing.Count("profile-sink-lookup").ToString(CultureInfo.InvariantCulture)
                    + " lookup-sum-ms=" + timing.Sum("profile-sink-lookup").ToString("0.###", CultureInfo.InvariantCulture)
                    + " resolve-sum-ms=" + timing.Sum("profile-sink-resolve").ToString("0.###", CultureInfo.InvariantCulture)
                    + " publish-sum-ms=" + timing.Sum("profile-sink-publish").ToString("0.###", CultureInfo.InvariantCulture)
                    + " publish-count=" + timing.Count("profile-sink-publish").ToString(CultureInfo.InvariantCulture)
                    + " lookup-wall-ms=" + timing.WallMs("profile-sink-lookup").ToString("0.###", CultureInfo.InvariantCulture)
                    + " resolve-wall-ms=" + timing.WallMs("profile-sink-resolve").ToString("0.###", CultureInfo.InvariantCulture)
                    + " publish-wall-ms=" + timing.WallMs("profile-sink-publish").ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add(OverviewMembershipBatchTimings.Format());
                var pipelinePending = journal.GetPending();
                if (pipelinePending.Length != 0)
                {
                    for (var i = 0; i < pipelinePending.Length; i++)
                    {
                        var memberships = journal.GetMemberships(pipelinePending[i].ProducerSeq);
                        for (var m = 0; m < memberships.Length; m++)
                        {
                            notes.Add(
                                "pipeline-pending seq=" + pipelinePending[i].ProducerSeq.ToString(CultureInfo.InvariantCulture)
                                + " state=" + memberships[m].State
                                + " producerSeq=" + memberships[m].ProducerSeq.ToString(CultureInfo.InvariantCulture)
                                + " failure=" + (memberships[m].LastFailure ?? string.Empty));
                        }
                    }

                    throw new InvalidOperationException("Pipelined publication left pending journal articles.");
                }

                notes.Add(
                    "pipelined-pending-count=" + pipelineCount.ToString(CultureInfo.InvariantCulture)
                    + " duration_ms=" + pipelineWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                    + " memberships_per_second=" + (pipelineCount / pipelineWatch.Elapsed.TotalSeconds).ToString("0.###", CultureInfo.InvariantCulture));
                results.Add(OverviewDbD6Measurement.Summarize(
                    "profile-membership-ack-pipelined-128",
                    [pipelineWatch.Elapsed.TotalMilliseconds / pipelineCount],
                    pipelineWatch.Elapsed,
                    0,
                    null,
                    0));

                results.Add(await MeasureAsync(
                    "host-mysql-get-partition-after-pipeline",
                    40,
                    async _ =>
                    {
                        var live = await hostCatalogue.GetPartitionAsync(partitionId).ConfigureAwait(false);
                        if (live.PartitionId != partitionId)
                        {
                            throw new InvalidOperationException("Host partition read returned a different identity.");
                        }
                    }).ConfigureAwait(false));
                results.Add(await MeasureAsync(
                    "host-mysql-acquire-release-partition-fence-after-pipeline",
                    40,
                    async _ =>
                    {
                        var live = await hostCatalogue.GetPartitionAsync(partitionId).ConfigureAwait(false);
                        await using var fence = await hostCatalogue.AcquireAppendFenceAsync(partitionId, live.Generation)
                            .ConfigureAwait(false);
                        await fence.ConfirmHeldAsync().ConfigureAwait(false);
                    }).ConfigureAwait(false));
                results.Add(await MeasureAsync(
                    "profile-membership-lookup-rpc",
                    40,
                    async i =>
                    {
                        var messageId = Encoding.ASCII.GetBytes(
                            "<d6.profile.pub." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>");
                        var response = await lookupClient.CallAsync(
                            server.Endpoint,
                            OverviewMembershipRpc.EncodeLookup(
                                Encoding.ASCII.GetBytes(groupName),
                                messageId,
                                partitionId,
                                1,
                                1)).ConfigureAwait(false);
                        if (response.Status != (byte)OverviewMembershipLookupStatus.Present)
                        {
                            throw new InvalidOperationException("Profile lookup was not Present: " + response.Status);
                        }
                    }).ConfigureAwait(false));
            }
            catch (Exception ex)
            {
                notes.Add("live-profile-failure=" + ex.GetType().Name + ": " + ex.Message);
                throw;
            }
            finally
            {
                if (host is not null)
                {
                    await host.StopAsync().ConfigureAwait(false);
                    host.Dispose();
                }

                await OverviewDbD6Lab.RestoreLabTestInventoryAsync(database).ConfigureAwait(false);
                await OverviewDbD6Lab.RestoreLabLocatorShardSeedAsync(database).ConfigureAwait(false);
            }
        }

        private static double Median(List<double> values)
        {
            if (values.Count == 0)
            {
                return 0;
            }

            var ordered = values.OrderBy(static value => value).ToArray();
            return ordered[ordered.Length / 2];
        }

        /// <summary>
        /// Measures concurrent named-fence acquisition on distinct locator shards.
        /// </summary>
        /// <remarks>
        /// Each operation uses a live MySQL primary session. Write-authority rounds also perform the
        /// pre-write and post-write live shard and bucket reads used by the fenced locator path.
        /// </remarks>
        private static async Task<OverviewDbD6Result> MeasureConcurrentFenceAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            string name,
            int concurrency,
            int rounds,
            bool includeWriteAuthority)
        {
            var latencies = new ConcurrentBag<double>();
            var failures = 0;
            var watch = Stopwatch.StartNew();
            for (var round = 0; round < rounds; round++)
            {
                var tasks = new Task[concurrency];
                for (var i = 0; i < concurrency; i++)
                {
                    var shardId = (ulong)(i + 1);
                    tasks[i] = RunFenceRoundAsync(catalogue, shardId, includeWriteAuthority, latencies);
                }

                try
                {
                    await Task.WhenAll(tasks).ConfigureAwait(false);
                }
                catch
                {
                    failures += concurrency;
                    throw;
                }
            }

            watch.Stop();
            return OverviewDbD6Measurement.Summarize(name, [.. latencies], watch.Elapsed, 0, null, failures);
        }

        private static async Task RunFenceRoundAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            ulong shardId,
            bool includeWriteAuthority,
            ConcurrentBag<double> latencies)
        {
            var started = Stopwatch.GetTimestamp();
            await using var fence = await catalogue.AcquireShardFenceAsync(shardId, 1).ConfigureAwait(false);
            if (includeWriteAuthority)
            {
                var live = await fence.ReadLiveShardAsync().ConfigureAwait(false);
                var buckets = await fence.ReadLiveBucketShardsAsync([0, 255]).ConfigureAwait(false);
                if (live.ShardId != shardId || buckets.Count != 2)
                {
                    throw new InvalidOperationException("Concurrent fence authority read returned an unexpected shard or bucket map.");
                }

                await fence.ConfirmHeldAsync().ConfigureAwait(false);
                live = await fence.ReadLiveShardAsync().ConfigureAwait(false);
                buckets = await fence.ReadLiveBucketShardsAsync([0, 255]).ConfigureAwait(false);
                if (live.ShardId != shardId || buckets.Count != 2)
                {
                    throw new InvalidOperationException("Concurrent fence confirmation read returned an unexpected shard or bucket map.");
                }
            }
            else
            {
                await fence.ConfirmHeldAsync().ConfigureAwait(false);
            }

            latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        private static async Task<OverviewDbD6Result> MeasureAsync(string name, int iterations, Func<int, Task> operation)
        {
            var latencies = new List<double>(iterations);
            var failures = 0;
            var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
            var watch = Stopwatch.StartNew();
            for (var i = 0; i < iterations; i++)
            {
                var started = Stopwatch.GetTimestamp();
                try
                {
                    await operation(i).ConfigureAwait(false);
                }
                catch
                {
                    failures++;
                    throw;
                }

                latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }

            watch.Stop();
            var allocated = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
            return OverviewDbD6Measurement.Summarize(name, latencies, watch.Elapsed, 0, allocated, failures);
        }

        /// <summary>Counts and times durable flush calls without changing durability behaviour.</summary>
        private sealed class CountingDurableStorage : IDurableStorage
        {
            public int FlushFileCount;
            public int FlushDirectoryCount;
            public double FlushFileMilliseconds;
            public double FlushDirectoryMilliseconds;

            public void FlushFile(FileStream stream)
            {
                var started = Stopwatch.GetTimestamp();
                PlatformDurableStorage.Instance.FlushFile(stream);
                FlushFileMilliseconds += Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                FlushFileCount++;
            }

            public void FlushDirectory(string directory)
            {
                var started = Stopwatch.GetTimestamp();
                PlatformDurableStorage.Instance.FlushDirectory(directory);
                FlushDirectoryMilliseconds += Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                FlushDirectoryCount++;
            }
        }

        /// <summary>Times each membership-sink operation without changing publication semantics.</summary>
        private sealed class TimingMembershipSink : IOverviewDbMembershipSink
        {
            private readonly IOverviewDbMembershipSink _inner;
            private readonly object _timingGate = new();
            private readonly List<double> _lookup = [];
            private readonly List<double> _resolve = [];
            private readonly List<double> _assign = [];
            private readonly List<double> _publish = [];
            private long _lookupFirst;
            private long _lookupLast;
            private long _resolveFirst;
            private long _resolveLast;
            private long _publishFirst;
            private long _publishLast;

            public TimingMembershipSink(IOverviewDbMembershipSink inner) => _inner = inner;

            public void Reset()
            {
                lock (_timingGate)
                {
                    _lookup.Clear();
                    _resolve.Clear();
                    _assign.Clear();
                    _publish.Clear();
                    _lookupFirst = 0;
                    _lookupLast = 0;
                    _resolveFirst = 0;
                    _resolveLast = 0;
                    _publishFirst = 0;
                    _publishLast = 0;
                }
            }

            public OverviewDbD6Result Summarize(string name)
            {
                var values = Snapshot(name);
                return OverviewDbD6Measurement.Summarize(name, values, TimeSpan.FromMilliseconds(Math.Max(1, values.Sum())), 0, null, 0);
            }

            public double Median(string name) => OverviewDbD6Profile.Median(Snapshot(name));

            public int Count(string name) => Snapshot(name).Count;

            public double Sum(string name)
            {
                var values = Snapshot(name);
                var sum = 0d;
                for (var i = 0; i < values.Count; i++)
                {
                    sum += values[i];
                }

                return sum;
            }

            public double WallMs(string name)
            {
                lock (_timingGate)
                {
                    var first = name switch
                    {
                        "profile-sink-lookup" => _lookupFirst,
                        "profile-sink-resolve" => _resolveFirst,
                        _ => _publishFirst,
                    };
                    var last = name switch
                    {
                        "profile-sink-lookup" => _lookupLast,
                        "profile-sink-resolve" => _resolveLast,
                        _ => _publishLast,
                    };
                    return first == 0 ? 0 : Stopwatch.GetElapsedTime(first, last).TotalMilliseconds;
                }
            }

            private void Mark(string name, long started, long ended)
            {
                if (name == "profile-sink-lookup")
                {
                    if (_lookupFirst == 0)
                    {
                        _lookupFirst = started;
                    }

                    _lookupLast = ended;
                    return;
                }

                if (name == "profile-sink-resolve")
                {
                    if (_resolveFirst == 0)
                    {
                        _resolveFirst = started;
                    }

                    _resolveLast = ended;
                    return;
                }

                if (_publishFirst == 0)
                {
                    _publishFirst = started;
                }

                _publishLast = ended;
            }

            private List<double> Snapshot(string name)
            {
                lock (_timingGate)
                {
                    var source = name switch
                    {
                        "profile-sink-lookup" => _lookup,
                        "profile-sink-resolve" => _resolve,
                        "profile-sink-assign-sequence" => _assign,
                        _ => _publish,
                    };
                    return [.. source];
                }
            }

            public async Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default)
            {
                var started = Stopwatch.GetTimestamp();
                var result = await _inner.ResolveTargetAsync(newsgroup, cancellationToken).ConfigureAwait(false);
                lock (_timingGate)
                {
                    _resolve.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    Mark("profile-sink-resolve", started, Stopwatch.GetTimestamp());
                }

                return result;
            }

            public async Task<ulong> AssignProducerSequenceAsync(
                ulong partitionId,
                ulong producerId,
                ulong producerSeq,
                ulong generation,
                CancellationToken cancellationToken = default)
            {
                var started = Stopwatch.GetTimestamp();
                var result = await _inner.AssignProducerSequenceAsync(partitionId, producerId, producerSeq, generation, cancellationToken)
                    .ConfigureAwait(false);
                lock (_timingGate)
                {
                    _assign.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                }

                return result;
            }

            public Task<ulong> AssignProducerSequenceRangeAsync(
                ulong partitionId,
                ulong producerId,
                ulong firstProducerSeq,
                ulong lastProducerSeq,
                ulong generation,
                CancellationToken cancellationToken = default) =>
                _inner.AssignProducerSequenceRangeAsync(
                    partitionId,
                    producerId,
                    firstProducerSeq,
                    lastProducerSeq,
                    generation,
                    cancellationToken);

            public async Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
                byte[] newsgroup,
                byte[] messageId,
                ulong partitionId = 0,
                ulong generation = 0,
                CancellationToken cancellationToken = default)
            {
                var started = Stopwatch.GetTimestamp();
                var result = await _inner.TryGetMembershipAsync(newsgroup, messageId, partitionId, generation, cancellationToken)
                    .ConfigureAwait(false);
                lock (_timingGate)
                {
                    _lookup.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    Mark("profile-sink-lookup", started, Stopwatch.GetTimestamp());
                }

                return result;
            }

            public async Task<OverviewMembershipLookupResult[]> TryGetMembershipBatchAsync(
                byte[][] newsgroups,
                byte[][] messageIds,
                ulong partitionId,
                ulong generation,
                CancellationToken cancellationToken = default)
            {
                var started = Stopwatch.GetTimestamp();
                var result = await _inner.TryGetMembershipBatchAsync(
                        newsgroups,
                        messageIds,
                        partitionId,
                        generation,
                        cancellationToken)
                    .ConfigureAwait(false);
                lock (_timingGate)
                {
                    _lookup.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    Mark("profile-sink-lookup", started, Stopwatch.GetTimestamp());
                }

                return result;
            }

            public async Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
                OverviewMembershipPublishRequest request,
                CancellationToken cancellationToken = default)
            {
                var started = Stopwatch.GetTimestamp();
                var result = await _inner.PublishFrozenAsync(request, cancellationToken).ConfigureAwait(false);
                lock (_timingGate)
                {
                    _publish.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    Mark("profile-sink-publish", started, Stopwatch.GetTimestamp());
                }

                return result;
            }

            public async Task<OverviewMembershipPublishOutcome[]> PublishFrozenBatchAsync(
                OverviewMembershipPublishRequest[] requests,
                CancellationToken cancellationToken = default)
            {
                var started = Stopwatch.GetTimestamp();
                var result = await _inner.PublishFrozenBatchAsync(requests, cancellationToken).ConfigureAwait(false);
                lock (_timingGate)
                {
                    _publish.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    Mark("profile-sink-publish", started, Stopwatch.GetTimestamp());
                }

                return result;
            }
        }
    }
}
