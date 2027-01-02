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
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Measures completed D6 locator, OVDL, publication, lookup, rebuild, and movement paths.
    /// </summary>
    /// <remarks>
    /// This harness is invoked only through <c>--bench-d6</c>. Ordinary <c>dotnet test</c> does not run it.
    /// Live MySQL workloads restore UniqueId-range inventory and the 256-shard lab seed afterwards.
    /// </remarks>
    internal static class OverviewDbD6Benchmark
    {
        private static readonly int[] StoreSizes = [1_000, 5_000, 20_000];

        /// <summary>Runs D6 measurements and writes reports under <paramref name="outputDirectory"/>.</summary>
        /// <param name="outputDirectory">Report directory. Defaults are applied by <c>Program</c>.</param>
        /// <returns>Zero on success. Non-zero when a required live measurement fails.</returns>
        internal static async Task<int> RunAsync(string outputDirectory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
            Directory.CreateDirectory(outputDirectory);
            var scratch = Path.Combine(Path.GetTempPath(), "overviewdb-d6-bench-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(scratch);
            var results = new List<OverviewDbD6Result>();
            var notes = new List<string>();
            var connectionString = OverviewDbD6Lab.TryGetConnectionString();
            var mysqlVersion = string.Empty;
            var mysqlLocation = "not-configured";
            try
            {
                try
                {
                    await MeasureLocalStoreAsync(Path.Combine(scratch, "store"), results, notes).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    notes.Add("store-measurement-failure=" + ex.GetType().Name + ": " + ex.Message);
                }
                if (connectionString is null)
                {
                    notes.Add("live_mysql=skipped ConnectionStrings__NntpDB and VECTORNNTP_NNTPDB_INTEGRATION were unset.");
                    notes.Add("limitation=OVDL, publication, group-less lookup, rebuild, and movement were not measured without live MySQL.");
                }
                else
                {
                    await using var database = await LiveDatabase.StartAsync(connectionString).ConfigureAwait(false);
                    mysqlVersion = database.Version;
                    mysqlLocation = database.HostLabel;
                    try
                    {
                        await MeasureLiveAsync(database, Path.Combine(scratch, "live"), results, notes).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        notes.Add("live-measurement-failure=" + ex.GetType().Name + ": " + ex.Message);
                    }
                }

                OverviewDbD6Measurement.WriteEnvironment(
                    outputDirectory,
                    mysqlVersion,
                    mysqlLocation,
                    notes);
                OverviewDbD6Measurement.WriteResults(outputDirectory, "d6-results", results);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-notes.txt"), notes);
                Console.WriteLine("output=" + outputDirectory);
                var measurementFailed = notes.Exists(static note =>
                    note.StartsWith("live-measurement-failure=", StringComparison.Ordinal)
                    || note.StartsWith("store-measurement-failure=", StringComparison.Ordinal));
                return measurementFailed || results.Exists(static result => result.Failures > 0) ? 1 : 0;
            }
            finally
            {
                OverviewDbD6Lab.TryDeleteDirectory(scratch);
            }
        }

        private static async Task MeasureLocalStoreAsync(
            string root,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            Directory.CreateDirectory(root);
            foreach (var size in StoreSizes)
            {
                var directory = Path.Combine(root, "size-" + size.ToString(CultureInfo.InvariantCulture));
                Directory.CreateDirectory(directory);
                var ids = new byte[size][];
                var groups = new byte[size][];
                var articles = new ulong[size];
                for (var i = 0; i < size; i++)
                {
                    ids[i] = OverviewDbD6Lab.MessageId(i);
                    groups[i] = OverviewDbD6Lab.Newsgroup(i);
                    articles[i] = OverviewDbD6Lab.ArticleNumber(i);
                }

                await using var store = await LocatorShardStore.OpenAsync(StoreOptions(directory)).ConfigureAwait(false);
                results.Add(await MeasureAsync(
                    "store-insert-" + size.ToString(CultureInfo.InvariantCulture),
                    size,
                    async i =>
                    {
                        var status = await store.UpsertAsync(ids[i], groups[i], 3, articles[i]).ConfigureAwait(false);
                        if (status != LocatorUpsertStatus.Inserted)
                        {
                            throw new InvalidOperationException("Expected Inserted.");
                        }
                    },
                    bytes: EstimateStoreBytes(ids, groups)).ConfigureAwait(false));

                results.Add(await MeasureAsync(
                    "store-already-present-" + size.ToString(CultureInfo.InvariantCulture),
                    Math.Min(size, 2_000),
                    async i =>
                    {
                        var status = await store.UpsertAsync(ids[i], groups[i], 3, articles[i]).ConfigureAwait(false);
                        if (status != LocatorUpsertStatus.AlreadyPresent)
                        {
                            throw new InvalidOperationException("Expected AlreadyPresent.");
                        }
                    }).ConfigureAwait(false));

                var conflictFailures = 0;
                var conflictLatencies = new List<double>();
                var conflictWatch = Stopwatch.StartNew();
                for (var i = 0; i < Math.Min(size, 500); i++)
                {
                    var started = Stopwatch.GetTimestamp();
                    try
                    {
                        var conflictArticle = articles[i] == 1UL ? 2UL : articles[i] - 1UL;
                        await store.UpsertAsync(ids[i], groups[i], 3, conflictArticle).ConfigureAwait(false);
                        throw new InvalidOperationException("Conflict was accepted.");
                    }
                    catch (LocatorShardException ex) when (ex.Message.Contains("identity conflict", StringComparison.Ordinal))
                    {
                    }
                    catch (Exception)
                    {
                        conflictFailures++;
                    }

                    conflictLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                }

                conflictWatch.Stop();
                results.Add(OverviewDbD6Measurement.Summarize(
                    "store-conflict-" + size.ToString(CultureInfo.InvariantCulture),
                    conflictLatencies,
                    conflictWatch.Elapsed,
                    0,
                    null,
                    conflictFailures));

                results.Add(MeasureLookup(
                    "store-lookup-one-" + size.ToString(CultureInfo.InvariantCulture),
                    store,
                    ids,
                    expected: 1));

                var crossId = Encoding.ASCII.GetBytes("<d6.cross." + size.ToString(CultureInfo.InvariantCulture) + "@news.example.com>");
                await store.UpsertAsync(crossId, Encoding.ASCII.GetBytes("alt.aaa"), 3, 10).ConfigureAwait(false);
                await store.UpsertAsync(crossId, Encoding.ASCII.GetBytes("alt.mmm"), 4, 20).ConfigureAwait(false);
                await store.UpsertAsync(crossId, Encoding.ASCII.GetBytes("alt.zzz"), 5, ulong.MaxValue).ConfigureAwait(false);
                results.Add(MeasureLookup(
                    "store-lookup-crosspost-" + size.ToString(CultureInfo.InvariantCulture),
                    store,
                    [crossId],
                    expected: 3,
                    iterations: 2_000));

                results.Add(MeasureLookup(
                    "store-lookup-missing-" + size.ToString(CultureInfo.InvariantCulture),
                    store,
                    [Encoding.ASCII.GetBytes("<d6.missing@news.example.com>")],
                    expected: 0,
                    iterations: 2_000));

                var beforeHeap = GC.GetTotalMemory(true);
                var beforeWorking = Process.GetCurrentProcess().WorkingSet64;
                var membershipCount = store.MembershipCount;
                notes.Add(
                    "store-index-" + size.ToString(CultureInfo.InvariantCulture)
                    + " memberships=" + membershipCount.ToString(CultureInfo.InvariantCulture)
                    + " heap_open=" + beforeHeap.ToString(CultureInfo.InvariantCulture)
                    + " working_set_open=" + beforeWorking.ToString(CultureInfo.InvariantCulture));
                await store.DisposeAsync().ConfigureAwait(false);

                var recoverWatch = Stopwatch.StartNew();
                await using var recovered = await LocatorShardStore.OpenAsync(StoreOptions(directory)).ConfigureAwait(false);
                recoverWatch.Stop();
                notes.Add(
                    "store-recovery-" + size.ToString(CultureInfo.InvariantCulture)
                    + " duration_ms=" + recoverWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                    + " memberships=" + recovered.MembershipCount.ToString(CultureInfo.InvariantCulture)
                    + " heap_before=" + beforeHeap.ToString(CultureInfo.InvariantCulture)
                    + " heap_after=" + GC.GetTotalMemory(false).ToString(CultureInfo.InvariantCulture)
                    + " working_set_before=" + beforeWorking.ToString(CultureInfo.InvariantCulture)
                    + " working_set_after=" + Process.GetCurrentProcess().WorkingSet64.ToString(CultureInfo.InvariantCulture)
                    + " index_memberships=" + membershipCount.ToString(CultureInfo.InvariantCulture));
                if (recovered.MembershipCount != membershipCount)
                {
                    throw new InvalidOperationException("Recovered membership count did not match the pre-close index.");
                }
            }

            await MeasureMultiSegmentAsync(Path.Combine(root, "segments"), results, notes).ConfigureAwait(false);
            await MeasureSustainedAndMixedAsync(Path.Combine(root, "sustained"), results).ConfigureAwait(false);
            await MeasureOpenCloseCyclesAsync(Path.Combine(root, "cycles"), notes).ConfigureAwait(false);
            notes.Add("lookup_path=LocatorShardStore.Lookup uses the derived Message-ID index and does not scan the complete log.");
        }

        private static async Task MeasureMultiSegmentAsync(string directory, List<OverviewDbD6Result> results, List<string> notes)
        {
            Directory.CreateDirectory(directory);
            var options = StoreOptions(directory);
            options = new LocatorShardOptions
            {
                DataDirectory = directory,
                ShardId = 7,
                MaxSegmentBytes = 4_096,
            };
            await using var store = await LocatorShardStore.OpenAsync(options).ConfigureAwait(false);
            results.Add(await MeasureAsync(
                "store-insert-multisegment",
                400,
                async i =>
                {
                    await store.UpsertAsync(
                        OverviewDbD6Lab.MessageId(i),
                        OverviewDbD6Lab.Newsgroup(i),
                        3,
                        OverviewDbD6Lab.ArticleNumber(i)).ConfigureAwait(false);
                }).ConfigureAwait(false));
            var segments = Directory.GetFiles(Path.Combine(LocatorShardStore.ShardDirectory(directory, 7), "log"), "*.ovll");
            notes.Add("store-multisegment-count=" + segments.Length.ToString(CultureInfo.InvariantCulture));
            await store.DisposeAsync().ConfigureAwait(false);
            var watch = Stopwatch.StartNew();
            await using var recovered = await LocatorShardStore.OpenAsync(options).ConfigureAwait(false);
            watch.Stop();
            notes.Add("store-multisegment-recovery-ms=" + watch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                + " memberships=" + recovered.MembershipCount.ToString(CultureInfo.InvariantCulture));
        }

        private static async Task MeasureSustainedAndMixedAsync(string directory, List<OverviewDbD6Result> results)
        {
            Directory.CreateDirectory(directory);
            await using var store = await LocatorShardStore.OpenAsync(StoreOptions(directory)).ConfigureAwait(false);
            var inserted = 0;
            var insertLatencies = new List<double>();
            var insertWatch = Stopwatch.StartNew();
            while (insertWatch.Elapsed < TimeSpan.FromSeconds(8))
            {
                var started = Stopwatch.GetTimestamp();
                await store.UpsertAsync(
                    OverviewDbD6Lab.MessageId(inserted),
                    OverviewDbD6Lab.Newsgroup(inserted),
                    3,
                    OverviewDbD6Lab.ArticleNumber(inserted)).ConfigureAwait(false);
                insertLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                inserted++;
            }

            insertWatch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize("store-sustained-append-8s", insertLatencies, insertWatch.Elapsed, 0, null, 0));

            var mixedInsert = 0;
            var mixedLookup = 0;
            var mixedFailures = 0;
            var mixedLatencies = new List<double>();
            var mixedWatch = Stopwatch.StartNew();
            while (mixedWatch.Elapsed < TimeSpan.FromSeconds(8))
            {
                var started = Stopwatch.GetTimestamp();
                try
                {
                    if ((mixedInsert + mixedLookup) % 3 == 0)
                    {
                        await store.UpsertAsync(
                            OverviewDbD6Lab.MessageId(inserted + mixedInsert),
                            OverviewDbD6Lab.Newsgroup(inserted + mixedInsert),
                            3,
                            OverviewDbD6Lab.ArticleNumber(inserted + mixedInsert)).ConfigureAwait(false);
                        mixedInsert++;
                    }
                    else
                    {
                        var found = store.Lookup(OverviewDbD6Lab.MessageId(mixedLookup % Math.Max(inserted, 1)));
                        if (found.Count == 0)
                        {
                            mixedFailures++;
                        }

                        mixedLookup++;
                    }
                }
                catch (LocatorShardException)
                {
                    mixedFailures++;
                }

                mixedLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }

            mixedWatch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize("store-mixed-lookup-append-8s", mixedLatencies, mixedWatch.Elapsed, 0, null, mixedFailures));
        }

        private static async Task MeasureOpenCloseCyclesAsync(string directory, List<string> notes)
        {
            Directory.CreateDirectory(directory);
            await using (var store = await LocatorShardStore.OpenAsync(StoreOptions(directory)).ConfigureAwait(false))
            {
                for (var i = 0; i < 200; i++)
                {
                    await store.UpsertAsync(
                        OverviewDbD6Lab.MessageId(i),
                        OverviewDbD6Lab.Newsgroup(i),
                        3,
                        OverviewDbD6Lab.ArticleNumber(i)).ConfigureAwait(false);
                }
            }

            var start = OverviewDbD6Measurement.Capture(Process.GetCurrentProcess());
            for (var cycle = 0; cycle < 8; cycle++)
            {
                await using var reopened = await LocatorShardStore.OpenAsync(StoreOptions(directory)).ConfigureAwait(false);
                if (reopened.MembershipCount != 200)
                {
                    throw new InvalidOperationException("Open/close recovery lost memberships.");
                }
            }

            var end = OverviewDbD6Measurement.Capture(Process.GetCurrentProcess());
            notes.Add(
                "store-open-close-cycles=8 start_working_set=" + start.WorkingSetBytes.ToString(CultureInfo.InvariantCulture)
                + " end_working_set=" + end.WorkingSetBytes.ToString(CultureInfo.InvariantCulture)
                + " start_handles=" + start.HandleCount.ToString(CultureInfo.InvariantCulture)
                + " end_handles=" + end.HandleCount.ToString(CultureInfo.InvariantCulture));
        }

        private static async Task MeasureLiveAsync(
            LiveDatabase database,
            string root,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            Directory.CreateDirectory(root);
            var queryPort = OverviewDbD6Lab.AllocatePort();
            var locatorPort = OverviewDbD6Lab.AllocatePort();
            var dataDirectory = Path.Combine(root, "server-1");
            IHost? host = null;
            IHost? destHost = null;
            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database.Database, 1);
                await catalogue.VerifySchemaAsync().ConfigureAwait(false);
                var groupA = await CreateGroupAsync(catalogue, "d6.a.", grantSize: 1_000_000).ConfigureAwait(false);
                var groupB = await CreateGroupAsync(catalogue, "d6.b.", grantSize: 1_000_000).ConfigureAwait(false);
                host = await OverviewDbD6Lab.StartProductionHostAsync(
                    dataDirectory,
                    database.ConnectionString,
                    1,
                    queryPort,
                    locatorPort).ConfigureAwait(false);
                var options = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value;
                notes.Add("live-host-opened-shards=" + host.Services.GetRequiredService<LocatorShardHost>().OpenedCount.ToString(CultureInfo.InvariantCulture));
                notes.Add("live-query-endpoint=" + options.QueryEndpoint);
                notes.Add("live-locator-endpoint=127.0.0.1:" + locatorPort.ToString(CultureInfo.InvariantCulture));
                notes.Add("ovdl-client=OverviewLocatorRpcClient opens a new TCP connection per call");
                notes.Add("network_path=loopback");

                await MeasureOvdlAsync(catalogue, locatorPort, groupA, results, notes).ConfigureAwait(false);
                await MeasurePublicationAsync(host, catalogue, database, groupA, groupB, results, notes).ConfigureAwait(false);
                await MeasureExportAsync(catalogue, locatorPort, groupA, results, notes).ConfigureAwait(false);
                await MeasureGrouplessLookupAsync(host, catalogue, groupA, groupB, results, notes).ConfigureAwait(false);
                await MeasureRebuildAsync(host, groupA, results, notes).ConfigureAwait(false);

                var destQuery = OverviewDbD6Lab.AllocatePort();
                var destLocator = OverviewDbD6Lab.AllocatePort();
                var destCatalogue = new MySqlOverviewDbPlacementCatalogue(database.Database, 2);
                await destCatalogue.EnsureLocalServerAsync(
                    "127.0.0.1:" + destQuery.ToString(CultureInfo.InvariantCulture),
                    "127.0.0.1:" + destLocator.ToString(CultureInfo.InvariantCulture)).ConfigureAwait(false);
                destHost = await OverviewDbD6Lab.StartProductionHostAsync(
                    Path.Combine(root, "server-2"),
                    database.ConnectionString,
                    2,
                    destQuery,
                    destLocator).ConfigureAwait(false);
                await MeasureMovementAsync(host, destHost, catalogue, results, notes).ConfigureAwait(false);
                await MeasureRemoteOwnerAsync(catalogue, destLocator, groupA, results, notes).ConfigureAwait(false);
            }
            finally
            {
                if (destHost is not null)
                {
                    await destHost.StopAsync().ConfigureAwait(false);
                    destHost.Dispose();
                }

                if (host is not null)
                {
                    await host.StopAsync().ConfigureAwait(false);
                    host.Dispose();
                }

                await OverviewDbD6Lab.RestoreLabTestInventoryAsync(database.Database).ConfigureAwait(false);
                await OverviewDbD6Lab.RestoreLabLocatorShardSeedAsync(database.Database).ConfigureAwait(false);
            }
        }

        private static async Task MeasureOvdlAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            int locatorPort,
            LiveGroup group,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var endpoint = "127.0.0.1:" + locatorPort.ToString(CultureInfo.InvariantCulture);
            var shard = await catalogue.GetLocatorShardAsync(
                await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(OverviewDbD6Lab.MessageId(1))).ConfigureAwait(false))
                .ConfigureAwait(false);
            var connectLatencies = new List<double>();
            var connectWatch = Stopwatch.StartNew();
            for (var i = 0; i < 50; i++)
            {
                var started = Stopwatch.GetTimestamp();
                using var tcp = new TcpClient();
                await tcp.ConnectAsync("127.0.0.1", locatorPort).ConfigureAwait(false);
                connectLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }

            connectWatch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize("ovdl-connect-loopback", connectLatencies, connectWatch.Elapsed, 0, null, 0));

            var upsertIds = new byte[200][];
            var usedIds = new List<byte[]>();
            results.Add(await MeasureAsync(
                "ovdl-upsert-loopback",
                200,
                async i =>
                {
                    upsertIds[i] = FindShardMessage(shard.ShardId, i + 10_000, usedIds);
                    var response = await client.CallAsync(
                        endpoint,
                        OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                        {
                            ShardId = shard.ShardId,
                            ServerId = 1,
                            Generation = shard.Generation,
                            BucketId = LocatorHash.BucketId(upsertIds[i]),
                            MessageId = upsertIds[i],
                            Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                            PartitionId = group.PartitionId,
                            ArticleNumber = OverviewDbD6Lab.ArticleNumber(i),
                        })).ConfigureAwait(false);
                    if (response.Status != (byte)OverviewLocatorRpcStatus.Durable)
                    {
                        throw new InvalidOperationException("OVDL upsert was not Durable.");
                    }
                }).ConfigureAwait(false));

            results.Add(await MeasureAsync(
                "ovdl-identical-retry-loopback",
                200,
                async i =>
                {
                    var response = await client.CallAsync(
                        endpoint,
                        OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                        {
                            ShardId = shard.ShardId,
                            ServerId = 1,
                            Generation = shard.Generation,
                            BucketId = LocatorHash.BucketId(upsertIds[i]),
                            MessageId = upsertIds[i],
                            Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                            PartitionId = group.PartitionId,
                            ArticleNumber = OverviewDbD6Lab.ArticleNumber(i),
                        })).ConfigureAwait(false);
                    if (response.Status != (byte)OverviewLocatorRpcStatus.AlreadyPresent)
                    {
                        throw new InvalidOperationException("OVDL identical retry was not AlreadyPresent.");
                    }
                }).ConfigureAwait(false));

            results.Add(await MeasureAsync(
                "ovdl-lookup-loopback",
                200,
                async i =>
                {
                    var response = await client.CallLookupAsync(
                        endpoint,
                        OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                        {
                            ShardId = shard.ShardId,
                            ServerId = 1,
                            Generation = shard.Generation,
                            BucketId = LocatorHash.BucketId(upsertIds[i]),
                            MessageId = upsertIds[i],
                        })).ConfigureAwait(false);
                    if (response.Status != (byte)OverviewLocatorRpcStatus.Found)
                    {
                        throw new InvalidOperationException("OVDL lookup was not Found.");
                    }
                }).ConfigureAwait(false));

            var concurrentFailures = 0;
            var concurrentLatencies = new List<double>();
            var concurrentWatch = Stopwatch.StartNew();
            var tasks = Enumerable.Range(0, 8).Select(async worker =>
            {
                for (var i = 0; i < 25; i++)
                {
                    var started = Stopwatch.GetTimestamp();
                    try
                    {
                        var messageId = upsertIds[(worker * 25 + i) % upsertIds.Length];
                        var response = await client.CallLookupAsync(
                            endpoint,
                            OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                            {
                                ShardId = shard.ShardId,
                                ServerId = 1,
                                Generation = shard.Generation,
                                BucketId = LocatorHash.BucketId(messageId),
                                MessageId = messageId,
                            })).ConfigureAwait(false);
                        if (response.Status != (byte)OverviewLocatorRpcStatus.Found)
                        {
                            Interlocked.Increment(ref concurrentFailures);
                        }
                    }
                    catch (Exception)
                    {
                        Interlocked.Increment(ref concurrentFailures);
                    }

                    lock (concurrentLatencies)
                    {
                        concurrentLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    }
                }
            });
            await Task.WhenAll(tasks).ConfigureAwait(false);
            concurrentWatch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize(
                "ovdl-lookup-concurrent-8-loopback",
                concurrentLatencies,
                concurrentWatch.Elapsed,
                0,
                null,
                concurrentFailures));

            var otherShardId = shard.ShardId == 1UL ? 2UL : 1UL;
            var other = await catalogue.GetLocatorShardAsync(otherShardId).ConfigureAwait(false);
            var otherId = FindShardMessage(other.ShardId, 80_000, usedIds);
            var otherUpsert = await client.CallAsync(
                endpoint,
                OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                {
                    ShardId = other.ShardId,
                    ServerId = 1,
                    Generation = other.Generation,
                    BucketId = LocatorHash.BucketId(otherId),
                    MessageId = otherId,
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    PartitionId = group.PartitionId,
                    ArticleNumber = 42,
                })).ConfigureAwait(false);
            if (otherUpsert.Status != (byte)OverviewLocatorRpcStatus.Durable)
            {
                throw new InvalidOperationException("Second-shard OVDL upsert was not Durable.");
            }

            results.Add(await MeasureAsync(
                "ovdl-lookup-second-shard-loopback",
                40,
                async _ =>
                {
                    var response = await client.CallLookupAsync(
                        endpoint,
                        OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                        {
                            ShardId = other.ShardId,
                            ServerId = 1,
                            Generation = other.Generation,
                            BucketId = LocatorHash.BucketId(otherId),
                            MessageId = otherId,
                        })).ConfigureAwait(false);
                    if (response.Status != (byte)OverviewLocatorRpcStatus.Found)
                    {
                        throw new InvalidOperationException("Second-shard OVDL lookup was not Found.");
                    }
                }).ConfigureAwait(false));
            notes.Add("ovdl-shards=" + shard.ShardId.ToString(CultureInfo.InvariantCulture) + "," + other.ShardId.ToString(CultureInfo.InvariantCulture));
        }

        private static async Task MeasureExportAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            int locatorPort,
            LiveGroup group,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var endpoint = "127.0.0.1:" + locatorPort.ToString(CultureInfo.InvariantCulture);
            var exportWatch = Stopwatch.StartNew();
            var exportPages = 0;
            var exportMemberships = 0;
            var exportBytes = 0;
            uint continuation = 0;
            byte status;
            do
            {
                var export = await client.CallExportAsync(
                    endpoint,
                    OverviewLocatorRpc.EncodeExport(new OverviewLocatorExportRequest
                    {
                        PartitionId = group.PartitionId,
                        ServerId = 1,
                        Generation = (await catalogue.GetPartitionAsync(group.PartitionId).ConfigureAwait(false)).Generation,
                        ContinuationIndex = continuation,
                    })).ConfigureAwait(false);
                exportPages++;
                exportMemberships += export.Memberships.Length;
                foreach (var membership in export.Memberships)
                {
                    exportBytes += membership.MessageId.Length + membership.Newsgroup.Length + 16;
                }

                continuation = export.NextContinuationIndex;
                status = export.Status;
            }
            while (status == (byte)OverviewLocatorRpcStatus.ExportContinue);
            exportWatch.Stop();
            notes.Add(
                "ovdl-export-pages=" + exportPages.ToString(CultureInfo.InvariantCulture)
                + " memberships=" + exportMemberships.ToString(CultureInfo.InvariantCulture)
                + " duration_ms=" + exportWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                + " status=" + status.ToString(CultureInfo.InvariantCulture));
            notes.Add("ovdl-export-note=ExportMemberships is served by the partition owner locator endpoint, matching Stage 6.");
            if (exportMemberships == 0)
            {
                throw new InvalidOperationException("ExportMemberships returned no memberships after publication.");
            }

            results.Add(OverviewDbD6Measurement.Summarize(
                "ovdl-export-memberships-loopback",
                [exportWatch.Elapsed.TotalMilliseconds],
                exportWatch.Elapsed,
                exportBytes,
                null,
                status == (byte)OverviewLocatorRpcStatus.ExportComplete ? 0 : 1));
        }

        private static async Task MeasurePublicationAsync(
            IHost host,
            MySqlOverviewDbPlacementCatalogue catalogue,
            LiveDatabase database,
            LiveGroup groupA,
            LiveGroup groupB,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
            var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10));
            var journalDirectory = Path.Combine(Path.GetTempPath(), "overviewdb-d6-journal-" + Guid.NewGuid().ToString("N"));
            using var journal = OverviewPublisherJournal.Open(journalDirectory);
            var sink = new OverviewDbD6MembershipSink(catalogue, client);
            var publication = new OverviewMembershipPublication(journal, sink);

            var admissionLatencies = new List<double>();
            var admissionWatch = Stopwatch.StartNew();
            var first = journal.Append(OverviewDbD6Lab.CreateRecord("<d6.pub.admit@news.example.com>", groupA.Name));
            admissionLatencies.Add(admissionWatch.Elapsed.TotalMilliseconds);
            results.Add(OverviewDbD6Measurement.Summarize("journal-queue-admission", admissionLatencies, admissionWatch.Elapsed, first.Payload.Length, null, 0));

            results.Add(await MeasureAsync(
                "membership-ack-single-group",
                80,
                async i =>
                {
                    var record = OverviewDbD6Lab.CreateRecord(
                        "<d6.pub.single." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                        groupA.Name);
                    var entry = journal.Append(record);
                    var completed = await publication.PublishLogicalAsync(entry.ProducerSeq).ConfigureAwait(false);
                    if (!completed)
                    {
                        throw new InvalidOperationException("Logical publication did not complete.");
                    }
                }).ConfigureAwait(false));

            results.Add(await MeasureAsync(
                "membership-ack-two-group-fanout",
                40,
                async i =>
                {
                    var record = OverviewDbD6Lab.CreateRecord(
                        "<d6.pub.fanout." + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                        groupA.Name,
                        groupB.Name);
                    var entry = journal.Append(record);
                    var completed = await publication.PublishLogicalAsync(entry.ProducerSeq).ConfigureAwait(false);
                    if (!completed)
                    {
                        throw new InvalidOperationException("Fan-out publication did not complete.");
                    }

                    var memberships = journal.GetMemberships(entry.ProducerSeq);
                    if (memberships.Any(static membership => !membership.IsComplete))
                    {
                        throw new InvalidOperationException("Journal Committed did not follow every membership ACK.");
                    }
                }).ConfigureAwait(false));

            var retryRecord = OverviewDbD6Lab.CreateRecord("<d6.pub.retry@news.example.com>", groupA.Name);
            var retryEntry = journal.Append(retryRecord);
            var retryArticle = OverviewArticleV1Codec.Decode(retryEntry.Payload);
            if (!await publication.PublishLogicalAsync(retryEntry.ProducerSeq).ConfigureAwait(false))
            {
                throw new InvalidOperationException("Retry prerequisite publication did not complete.");
            }

            var retryMemberships = journal.GetMemberships(retryEntry.ProducerSeq);
            if (retryMemberships.Length != 1 || !retryMemberships[0].IsComplete)
            {
                throw new InvalidOperationException("Retry prerequisite journal membership was not Committed.");
            }

            var retryMembership = retryMemberships[0];
            results.Add(await MeasureAsync(
                "membership-ack-already-present-retry",
                20,
                async _ =>
                {
                    var response = await client.CallAsync(
                        endpoint,
                        OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                        {
                            Article = retryArticle,
                            Newsgroup = retryMembership.Newsgroup,
                            ProducerId = journal.ProducerId,
                            ProducerSeq = retryMembership.ProducerSeq,
                            PartitionId = retryMembership.PartitionId,
                            ServerId = retryMembership.ServerId,
                            Generation = retryMembership.Generation,
                            ArticleNumber = retryMembership.ArticleNumber,
                        })).ConfigureAwait(false);
                    if (response.Status != (byte)OverviewMembershipPublishStatus.AlreadyPresent)
                    {
                        throw new InvalidOperationException("Identical retry was not AlreadyPresent.");
                    }
                }).ConfigureAwait(false));
            _ = database;

            var concurrentFailures = 0;
            var concurrentLatencies = new List<double>();
            var concurrentWatch = Stopwatch.StartNew();
            var producers = Enumerable.Range(0, 4).Select(async producer =>
            {
                var producerDirectory = Path.Combine(Path.GetTempPath(), "overviewdb-d6-journal-" + producer.ToString(CultureInfo.InvariantCulture) + "-" + Guid.NewGuid().ToString("N"));
                using var producerJournal = OverviewPublisherJournal.Open(producerDirectory);
                var producerPublication = new OverviewMembershipPublication(
                    producerJournal,
                    new OverviewDbD6MembershipSink(catalogue, client));
                for (var i = 0; i < 15; i++)
                {
                    var started = Stopwatch.GetTimestamp();
                    try
                    {
                        var record = OverviewDbD6Lab.CreateRecord(
                            "<d6.pub.concurrent." + producer.ToString(CultureInfo.InvariantCulture) + "."
                            + i.ToString(CultureInfo.InvariantCulture) + "@news.example.com>",
                            groupA.Name);
                        var entry = producerJournal.Append(record);
                        if (!await producerPublication.PublishLogicalAsync(entry.ProducerSeq).ConfigureAwait(false)
                            || producerJournal.GetMemberships(entry.ProducerSeq).Any(static membership => !membership.IsComplete))
                        {
                            Interlocked.Increment(ref concurrentFailures);
                        }
                    }
                    catch (Exception)
                    {
                        Interlocked.Increment(ref concurrentFailures);
                    }

                    lock (concurrentLatencies)
                    {
                        concurrentLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    }
                }

                OverviewDbD6Lab.TryDeleteDirectory(producerDirectory);
            });
            await Task.WhenAll(producers).ConfigureAwait(false);
            concurrentWatch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize(
                "membership-ack-concurrent-4-producers",
                concurrentLatencies,
                concurrentWatch.Elapsed,
                0,
                null,
                concurrentFailures));

            notes.Add("publication-path=partition append, locator confirmation, final partition-fence confirmation, then journal Committed.");
            notes.Add("publication-boundary=NNTP 240 / TAKETHIS 239 queue admission is not OverviewDB durable completion.");
            OverviewDbD6Lab.TryDeleteDirectory(journalDirectory);
        }

        private static async Task MeasureGrouplessLookupAsync(
            IHost host,
            MySqlOverviewDbPlacementCatalogue catalogue,
            LiveGroup groupA,
            LiveGroup groupB,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var lookup = host.Services.GetRequiredService<IOverviewMessageIdLookup>();
            var present = Encoding.ASCII.GetBytes("<d6.pub.single.0@news.example.com>");
            var fanout = Encoding.ASCII.GetBytes("<d6.pub.fanout.0@news.example.com>");
            var missing = Encoding.ASCII.GetBytes("<d6.pub.missing@news.example.com>");

            results.Add(await MeasureAsync(
                "groupless-lookup-one",
                80,
                async _ =>
                {
                    var result = await lookup.LookupAsync(present).ConfigureAwait(false);
                    if (result.Status != OverviewMessageIdLookupStatus.Found || result.Memberships.Length != 1)
                    {
                        throw new InvalidOperationException("Group-less lookup did not return one verified membership.");
                    }
                }).ConfigureAwait(false));

            results.Add(await MeasureAsync(
                "groupless-lookup-crosspost",
                80,
                async _ =>
                {
                    var result = await lookup.LookupAsync(fanout).ConfigureAwait(false);
                    if (result.Status != OverviewMessageIdLookupStatus.Found || result.Memberships.Length != 2)
                    {
                        throw new InvalidOperationException("Group-less lookup did not return the verified cross-post.");
                    }
                }).ConfigureAwait(false));

            results.Add(await MeasureAsync(
                "groupless-lookup-missing",
                80,
                async _ =>
                {
                    var result = await lookup.LookupAsync(missing).ConfigureAwait(false);
                    if (result.Status != OverviewMessageIdLookupStatus.NotFound)
                    {
                        throw new InvalidOperationException("Group-less missing lookup was not NotFound.");
                    }
                }).ConfigureAwait(false));

            var concurrentFailures = 0;
            var latencies = new List<double>();
            var watch = Stopwatch.StartNew();
            var workers = Enumerable.Range(0, 8).Select(async _ =>
            {
                for (var i = 0; i < 20; i++)
                {
                    var started = Stopwatch.GetTimestamp();
                    var result = await lookup.LookupAsync(i % 2 == 0 ? present : fanout).ConfigureAwait(false);
                    if (result.Status != OverviewMessageIdLookupStatus.Found)
                    {
                        Interlocked.Increment(ref concurrentFailures);
                    }

                    lock (latencies)
                    {
                        latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    }
                }
            });
            await Task.WhenAll(workers).ConfigureAwait(false);
            watch.Stop();
            results.Add(OverviewDbD6Measurement.Summarize("groupless-lookup-concurrent-8", latencies, watch.Elapsed, 0, null, concurrentFailures));

            var sealedRecord = OverviewDbD6Lab.CreateRecord("<d6.pub.sealed@news.example.com>", groupA.Name);
            var sealedJournalDirectory = Path.Combine(Path.GetTempPath(), "overviewdb-d6-sealed-" + Guid.NewGuid().ToString("N"));
            using (var sealedJournal = OverviewPublisherJournal.Open(sealedJournalDirectory))
            {
                var sealedPublication = new OverviewMembershipPublication(
                    sealedJournal,
                    new OverviewDbD6MembershipSink(catalogue, new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10))));
                var sealedEntry = sealedJournal.Append(sealedRecord);
                if (!await sealedPublication.PublishLogicalAsync(sealedEntry.ProducerSeq).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("Sealed-lookup prerequisite publication did not complete.");
                }
            }

            OverviewDbD6Lab.TryDeleteDirectory(sealedJournalDirectory);
            var livePartition = await catalogue.GetPartitionAsync(groupA.PartitionId).ConfigureAwait(false);
            await catalogue.TransitionOwnershipAsync(
                groupA.PartitionId,
                livePartition.Generation,
                livePartition.ServerId,
                OverviewDbPartitionState.Sealed).ConfigureAwait(false);
            var sealedId = Encoding.ASCII.GetBytes("<d6.pub.sealed@news.example.com>");
            results.Add(await MeasureAsync(
                "groupless-lookup-sealed-predecessor",
                40,
                async _ =>
                {
                    var result = await lookup.LookupAsync(sealedId).ConfigureAwait(false);
                    if (result.Status != OverviewMessageIdLookupStatus.Found || result.Memberships.Length != 1)
                    {
                        throw new InvalidOperationException("Sealed predecessor lookup was not Found.");
                    }
                }).ConfigureAwait(false));
            notes.Add("groupless-path=catalogue bucket map, locator lookup, and live partition verification.");
            notes.Add("groupless-groups=" + groupA.Name + "," + groupB.Name);
            notes.Add("groupless-sealed=group A partition was sealed after publication; historical membership remained authoritative.");
        }

        private static async Task MeasureRebuildAsync(
            IHost host,
            LiveGroup groupA,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var lookup = host.Services.GetRequiredService<IOverviewMessageIdLookup>();
            var messageId = Encoding.ASCII.GetBytes("<d6.pub.single.1@news.example.com>");
            var found = await lookup.LookupAsync(messageId).ConfigureAwait(false);
            if (found.Status != OverviewMessageIdLookupStatus.Found)
            {
                throw new InvalidOperationException("Rebuild prerequisite lookup failed.");
            }

            var shardId = await host.Services.GetRequiredService<IOverviewDbPlacementCatalogue>()
                .GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId)).ConfigureAwait(false);
            var rebuild = host.Services.GetRequiredService<IOverviewLocatorRebuild>();
            var watch = Stopwatch.StartNew();
            var result = await rebuild.RebuildAsync(shardId).ConfigureAwait(false);
            watch.Stop();
            notes.Add(
                "rebuild-shard=" + shardId.ToString(CultureInfo.InvariantCulture)
                + " status=" + result.Status
                + " duration_ms=" + watch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                + " partitions=" + result.PartitionsEnumerated.ToString(CultureInfo.InvariantCulture)
                + " references=" + result.ReferencesReconstructed.ToString(CultureInfo.InvariantCulture));
            if (result.Status != OverviewLocatorRebuildStatus.Completed)
            {
                throw new InvalidOperationException("Rebuild did not complete: " + result.FailureReason);
            }

            var after = await lookup.LookupAsync(messageId).ConfigureAwait(false);
            if (after.Status != OverviewMessageIdLookupStatus.Found)
            {
                throw new InvalidOperationException("Lookup after rebuild was not Found.");
            }

            results.Add(OverviewDbD6Measurement.Summarize(
                "rebuild-one-shard",
                [watch.Elapsed.TotalMilliseconds],
                watch.Elapsed,
                0,
                null,
                0));
            _ = groupA;
        }

        private static async Task MeasureMovementAsync(
            IHost source,
            IHost destination,
            MySqlOverviewDbPlacementCatalogue catalogue,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var messageId = Encoding.ASCII.GetBytes("<d6.pub.single.2@news.example.com>");
            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId)).ConfigureAwait(false);
            var liveBefore = await catalogue.GetLocatorShardAsync(shardId).ConfigureAwait(false);
            var exportClient = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var sourceEndpoint = source.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value;
            var exportWatch = Stopwatch.StartNew();
            var export = await exportClient.CallMoveAsync(
                "127.0.0.1:" + sourceEndpoint.LocatorAdvertisedPort.ToString(CultureInfo.InvariantCulture),
                OverviewLocatorRpc.EncodeMoveRequest(new OverviewLocatorMoveRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationExportShard,
                    MovementId = 1,
                    ShardId = shardId,
                    ServerId = liveBefore.ServerId,
                    Generation = liveBefore.Generation,
                    ContinuationIndex = 0,
                })).ConfigureAwait(false);
            exportWatch.Stop();
            notes.Add(
                "ovdl-export-shard-without-recorded-movement status="
                + export.Status.ToString(CultureInfo.InvariantCulture)
                + " duration_ms=" + exportWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                + " note=ExportShard requires a recorded movement; a rejected outcome is fail-closed, not a copy measurement.");

            var movement = source.Services.GetRequiredService<IOverviewLocatorMovement>();
            var watch = Stopwatch.StartNew();
            var result = await movement.MoveAsync(shardId, 2).ConfigureAwait(false);
            watch.Stop();
            notes.Add(
                "movement-shard=" + shardId.ToString(CultureInfo.InvariantCulture)
                + " status=" + result.Status
                + " duration_ms=" + watch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                + " records=" + result.RecordsCopied.ToString(CultureInfo.InvariantCulture)
                + " dest_opened=" + destination.Services.GetRequiredService<LocatorShardHost>().OpenedCount.ToString(CultureInfo.InvariantCulture));
            if (result.Status != OverviewLocatorMoveStatus.Completed)
            {
                throw new InvalidOperationException("Movement did not complete: " + result.FailureReason);
            }

            var live = await catalogue.GetLocatorShardAsync(shardId).ConfigureAwait(false);
            if (live.ServerId != 2)
            {
                throw new InvalidOperationException("Movement did not switch ownership to the destination.");
            }

            results.Add(OverviewDbD6Measurement.Summarize(
                "movement-one-shard-loopback",
                [watch.Elapsed.TotalMilliseconds],
                watch.Elapsed,
                0,
                null,
                0));
        }

        private static async Task MeasureRemoteOwnerAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            int destLocatorPort,
            LiveGroup group,
            List<OverviewDbD6Result> results,
            List<string> notes)
        {
            var messageId = Encoding.ASCII.GetBytes("<d6.pub.single.2@news.example.com>");
            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId)).ConfigureAwait(false);
            var live = await catalogue.GetLocatorShardAsync(shardId).ConfigureAwait(false);
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var endpoint = "127.0.0.1:" + destLocatorPort.ToString(CultureInfo.InvariantCulture);
            results.Add(await MeasureAsync(
                "ovdl-lookup-remote-owner-loopback",
                40,
                async _ =>
                {
                    var response = await client.CallLookupAsync(
                        endpoint,
                        OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                        {
                            ShardId = shardId,
                            ServerId = live.ServerId,
                            Generation = live.Generation,
                            BucketId = LocatorHash.BucketId(messageId),
                            MessageId = messageId,
                        })).ConfigureAwait(false);
                    if (response.Status != (byte)OverviewLocatorRpcStatus.Found)
                    {
                        throw new InvalidOperationException("Remote-owner lookup was not Found.");
                    }
                }).ConfigureAwait(false));
            notes.Add("remote_owner_path=same-host loopback after shard movement; this is not a remote-network measurement.");
            _ = group;
        }

        private static async Task<LiveGroup> CreateGroupAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            string prefix,
            ulong grantSize)
        {
            var newsgroupId = OverviewDbD6Lab.UniqueId();
            var partitionId = OverviewDbD6Lab.UniqueId();
            var name = prefix + newsgroupId.ToString(CultureInfo.InvariantCulture);
            await catalogue.CreateNewsgroupWithTailAsync(
                newsgroupId,
                Encoding.ASCII.GetBytes(name),
                partitionId,
                grantSize).ConfigureAwait(false);
            return new LiveGroup(newsgroupId, partitionId, name);
        }

        private static async Task<OverviewDbD6Result> MeasureAsync(
            string name,
            int iterations,
            Func<int, Task> operation,
            long bytes = 0)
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
                catch (Exception ex)
                {
                    failures++;
                    if (ex.Message.Contains("writer has failed", StringComparison.Ordinal)
                        || ex.InnerException is UnauthorizedAccessException)
                    {
                        latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                        watch.Stop();
                        var allocatedFailed = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
                        return OverviewDbD6Measurement.Summarize(name, latencies, watch.Elapsed, bytes, allocatedFailed, failures);
                    }
                }

                latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }

            watch.Stop();
            var allocated = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
            return OverviewDbD6Measurement.Summarize(name, latencies, watch.Elapsed, bytes, allocated, failures);
        }

        private static OverviewDbD6Result MeasureLookup(
            string name,
            LocatorShardStore store,
            byte[][] ids,
            int expected,
            int iterations = 5_000)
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
                    var found = store.Lookup(ids[i % ids.Length]);
                    if (found.Count != expected)
                    {
                        failures++;
                    }
                }
                catch (Exception)
                {
                    failures++;
                }

                latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }

            watch.Stop();
            var allocated = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;
            return OverviewDbD6Measurement.Summarize(name, latencies, watch.Elapsed, 0, allocated, failures);
        }

        private static LocatorShardOptions StoreOptions(string directory) =>
            new()
            {
                DataDirectory = directory,
                ShardId = 7,
                MaxSegmentBytes = 256L * 1024 * 1024,
            };

        private static long EstimateStoreBytes(byte[][] ids, byte[][] groups)
        {
            long bytes = 0;
            for (var i = 0; i < ids.Length; i++)
            {
                bytes += ids[i].Length + groups[i].Length + 16;
            }

            return bytes;
        }

        private static byte[] FindShardMessage(ulong shardId, int seed, List<byte[]> used)
        {
            for (var i = seed; i < seed + 100_000; i++)
            {
                var messageId = OverviewDbD6Lab.MessageId(i);
                var bucket = LocatorHash.BucketId(messageId);
                var mapped = (ulong)(bucket / 256) + 1UL;
                if (mapped != shardId)
                {
                    continue;
                }

                var duplicate = false;
                foreach (var existing in used)
                {
                    if (existing.AsSpan().SequenceEqual(messageId))
                    {
                        duplicate = true;
                        break;
                    }
                }

                if (!duplicate)
                {
                    used.Add(messageId);
                    return messageId;
                }
            }

            throw new InvalidOperationException("Unable to find a Message-ID mapped to the target shard.");
        }

        private sealed record LiveGroup(ulong NewsgroupId, ulong PartitionId, string Name);

        private sealed class LiveDatabase : IAsyncDisposable
        {
            private LiveDatabase(NntpDbService database, string connectionString, string version, string hostLabel)
            {
                Database = database;
                ConnectionString = connectionString;
                Version = version;
                HostLabel = hostLabel;
            }

            public NntpDbService Database { get; }

            public string ConnectionString { get; }

            public string Version { get; }

            public string HostLabel { get; }

            public static async Task<LiveDatabase> StartAsync(string connectionString)
            {
                var database = await OverviewDbD6Lab.StartDatabaseAsync(connectionString).ConfigureAwait(false);
                await OverviewDbD6Lab.RestoreLabTestInventoryAsync(database).ConfigureAwait(false);
                var version = await OverviewDbD6Lab.ReadMysqlVersionAsync(database).ConfigureAwait(false);
                var host = await OverviewDbD6Lab.ReadMysqlHostAsync(database).ConfigureAwait(false);
                return new LiveDatabase(database, connectionString, version, host);
            }

            public async ValueTask DisposeAsync() => await Database.DisposeAsync().ConfigureAwait(false);
        }
    }
}
