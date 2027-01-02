using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Process-level D6 soak against the real OverviewDB production host.
    /// </summary>
    /// <remarks>
    /// The soak observes a child production process. It does not substitute in-process unit-test objects
    /// for host resource measurements. Live MySQL is required. UniqueId-range inventory is restored afterwards.
    /// </remarks>
    internal static class OverviewDbD6Soak
    {
        /// <summary>Runs a sustained mixed publication and lookup workload.</summary>
        /// <param name="outputDirectory">Report directory.</param>
        /// <param name="durationSeconds">Requested soak duration. Values below 30 are raised to 30.</param>
        /// <returns>Zero when the soak completed without a false durable or absence result.</returns>
        internal static async Task<int> RunAsync(string outputDirectory, int durationSeconds)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
            Directory.CreateDirectory(outputDirectory);
            var connectionString = OverviewDbD6Lab.TryGetConnectionString();
            if (connectionString is null)
            {
                Console.Error.WriteLine("D6 soak requires VECTORNNTP_NNTPDB_INTEGRATION or ConnectionStrings__NntpDB.");
                return 2;
            }

            durationSeconds = Math.Max(durationSeconds, 30);
            var scratch = Path.Combine(Path.GetTempPath(), "overviewdb-d6-soak-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(scratch);
            var startedUtc = DateTime.UtcNow;
            NntpDatabase? database = null;
            Process? host = null;
            var hostOutput = new List<string>();
            var notes = new List<string>
            {
                "soak_start_utc=" + startedUtc.ToString("O", CultureInfo.InvariantCulture),
                "duration_seconds=" + durationSeconds.ToString(CultureInfo.InvariantCulture),
                "producers=2",
                "publication=PublishPendingAsync window-32",
                "lookup_workers=2",
                "groupless_workers=1",
                "lookup_pacing_ms=200",
                "groupless_pacing_ms=250",
                "groups=2",
                "network=loopback",
            };
            try
            {
                database = await NntpDatabase.StartAsync(connectionString).ConfigureAwait(false);
                await OverviewDbD6Lab.RestoreLabTestInventoryAsync(database.Service).ConfigureAwait(false);
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database.Service, 1);
                await catalogue.VerifySchemaAsync().ConfigureAwait(false);
                var groupA = await CreateGroupAsync(catalogue, "d6.soak.a.").ConfigureAwait(false);
                var groupB = await CreateGroupAsync(catalogue, "d6.soak.b.").ConfigureAwait(false);
                var queryPort = OverviewDbD6Lab.AllocatePort();
                var locatorPort = OverviewDbD6Lab.AllocatePort();
                host = StartProductionProcess(
                    Path.Combine(scratch, "server-1"),
                    connectionString,
                    1,
                    queryPort,
                    locatorPort,
                    hostOutput);
                await WaitForPortAsync(queryPort, host).ConfigureAwait(false);
                await WaitForPortAsync(locatorPort, host).ConfigureAwait(false);

                var locatorEndpoint = "127.0.0.1:" + locatorPort.ToString(CultureInfo.InvariantCulture);
                var queryEndpoint = "127.0.0.1:" + queryPort.ToString(CultureInfo.InvariantCulture);
                var membershipClient = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10));
                var locatorClient = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
                var published = new List<byte[]>();
                var publishCompleted = 0;
                var publishFailed = 0;
                var lookupCompleted = 0;
                var lookupFailed = 0;
                var grouplessCompleted = 0;
                var grouplessFailed = 0;
                var grouplessFailureReasons = new List<string>();
                var lookupFailureReasons = new List<string>();
                var retries = 0;
                var samples = new List<string>
                {
                    "utc,elapsed_s,working_set,handles,cpu_ms,publish_completed,lookup_completed,groupless_completed,publish_failed,lookup_failed,groupless_failed,retries,data_bytes,private_bytes,threads,tcp_connections",
                };
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(durationSeconds));
                var publishLatencies = new List<double>();
                var lookupLatencies = new List<double>();
                var startResources = OverviewDbD6Measurement.Capture(host);
                var sampler = SampleAsync(
                    host,
                    Path.Combine(scratch, "server-1"),
                    samples,
                    () => Volatile.Read(ref publishCompleted),
                    () => Volatile.Read(ref lookupCompleted),
                    () => Volatile.Read(ref grouplessCompleted),
                    () => Volatile.Read(ref publishFailed),
                    () => Volatile.Read(ref lookupFailed),
                    () => Volatile.Read(ref grouplessFailed),
                    () => Volatile.Read(ref retries),
                    cts.Token);

                var producers = Enumerable.Range(0, 2).Select(async producer =>
                {
                    var journalDirectory = Path.Combine(scratch, "journal-" + producer.ToString(CultureInfo.InvariantCulture));
                    using var journal = OverviewPublisherJournal.Open(journalDirectory);
                    var sink = new OverviewDbD6MembershipSink(catalogue, membershipClient);
                    var publication = new OverviewMembershipPublication(journal, sink);
                    var index = 0;
                    const int window = 32;
                    while (!cts.IsCancellationRequested)
                    {
                        var batch = new List<(ulong Seq, string MessageId, byte[] Payload)>(window);
                        for (var w = 0; w < window && !cts.IsCancellationRequested; w++)
                        {
                            index++;
                            var fanout = index % 3 == 0;
                            var messageId = "<d6.soak." + producer.ToString(CultureInfo.InvariantCulture) + "."
                                + index.ToString(CultureInfo.InvariantCulture) + "@news.example.com>";
                            var record = fanout
                                ? OverviewDbD6Lab.CreateRecord(messageId, groupA.Name, groupB.Name)
                                : OverviewDbD6Lab.CreateRecord(messageId, groupA.Name);
                            var entry = journal.Append(record);
                            batch.Add((entry.ProducerSeq, messageId, entry.Payload));
                        }

                        if (batch.Count == 0)
                        {
                            break;
                        }

                        var started = Stopwatch.GetTimestamp();
                        try
                        {
                            await publication.PublishPendingAsync(cts.Token).ConfigureAwait(false);
                            for (var b = 0; b < batch.Count; b++)
                            {
                                var memberships = journal.GetMemberships(batch[b].Seq);
                                if (memberships.Length == 0 || memberships.Any(static membership => !membership.IsComplete))
                                {
                                    Interlocked.Increment(ref publishFailed);
                                    Interlocked.Increment(ref retries);
                                    continue;
                                }

                                lock (published)
                                {
                                    published.Add(Encoding.ASCII.GetBytes(batch[b].MessageId));
                                }

                                Interlocked.Increment(ref publishCompleted);
                            }

                            if (index % 96 == 0)
                            {
                                var retry = journal.GetMemberships(batch[0].Seq);
                                if (retry.Length > 0 && retry[0].ArticleNumber != 0)
                                {
                                    var article = OverviewArticleV1Codec.Decode(batch[0].Payload);
                                    var outcome = await sink.PublishFrozenAsync(
                                            new OverviewMembershipPublishRequest
                                            {
                                                Article = article,
                                                Newsgroup = retry[0].Newsgroup,
                                                ProducerId = article.ProducerId,
                                                ProducerSeq = retry[0].ProducerSeq,
                                                PartitionId = retry[0].PartitionId,
                                                ServerId = retry[0].ServerId,
                                                Generation = retry[0].Generation,
                                                ArticleNumber = retry[0].ArticleNumber,
                                            },
                                            cts.Token)
                                        .ConfigureAwait(false);
                                    Interlocked.Increment(ref retries);
                                    if (outcome.Status is not (OverviewMembershipPublishStatus.Durable
                                        or OverviewMembershipPublishStatus.AlreadyPresent)
                                        || outcome.ArticleNumber != retry[0].ArticleNumber)
                                    {
                                        Interlocked.Increment(ref publishFailed);
                                    }
                                }
                            }
                        }
                        catch (OperationCanceledException) when (cts.IsCancellationRequested)
                        {
                            break;
                        }
                        catch (Exception)
                        {
                            Interlocked.Increment(ref publishFailed);
                        }

                        var elapsed = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
                        lock (publishLatencies)
                        {
                            for (var b = 0; b < batch.Count; b++)
                            {
                                publishLatencies.Add(elapsed);
                            }
                        }
                    }
                });

                var grouplessLatencies = new List<double>();
                var grouplessWorkers = Enumerable.Range(0, 1).Select(async _ =>
                {
                    while (!cts.IsCancellationRequested)
                    {
                        byte[]? messageId = null;
                        lock (published)
                        {
                            if (published.Count > 0)
                            {
                                messageId = published[Random.Shared.Next(published.Count)];
                            }
                        }

                        if (messageId is null)
                        {
                            await Task.Delay(10, cts.Token).ConfigureAwait(false);
                            continue;
                        }

                        var started = Stopwatch.GetTimestamp();
                        try
                        {
                            var verified = await VerifyGrouplessAsync(
                                catalogue,
                                locatorClient,
                                membershipClient,
                                locatorEndpoint,
                                queryEndpoint,
                                messageId,
                                cts.Token).ConfigureAwait(false);
                            if (verified.Ok)
                            {
                                Interlocked.Increment(ref grouplessCompleted);
                            }
                            else
                            {
                                Interlocked.Increment(ref grouplessFailed);
                                lock (grouplessFailureReasons)
                                {
                                    if (grouplessFailureReasons.Count < 8)
                                    {
                                        grouplessFailureReasons.Add(verified.Reason);
                                    }
                                }
                            }
                        }
                        catch (OperationCanceledException) when (cts.IsCancellationRequested)
                        {
                            break;
                        }
                        catch (Exception ex)
                        {
                            Interlocked.Increment(ref grouplessFailed);
                            lock (grouplessFailureReasons)
                            {
                                if (grouplessFailureReasons.Count < 8)
                                {
                                    grouplessFailureReasons.Add(ex.GetType().Name + ": " + ex.Message);
                                }
                            }
                        }

                        lock (grouplessLatencies)
                        {
                            grouplessLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                        }

                        await Task.Delay(250, cts.Token).ConfigureAwait(false);
                    }
                });

                var lookers = Enumerable.Range(0, 2).Select(async _ =>
                {
                    while (!cts.IsCancellationRequested)
                    {
                        byte[]? messageId = null;
                        lock (published)
                        {
                            if (published.Count > 0)
                            {
                                messageId = published[Random.Shared.Next(published.Count)];
                            }
                        }

                        if (messageId is null)
                        {
                            await Task.Delay(10, cts.Token).ConfigureAwait(false);
                            continue;
                        }

                        var started = Stopwatch.GetTimestamp();
                        try
                        {
                            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId), cts.Token)
                                .ConfigureAwait(false);
                            var live = await catalogue.GetLocatorShardAsync(shardId, cts.Token).ConfigureAwait(false);
                            var response = await locatorClient.CallLookupAsync(
                                locatorEndpoint,
                                OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                                {
                                    ShardId = shardId,
                                    ServerId = live.ServerId,
                                    Generation = live.Generation,
                                    BucketId = LocatorHash.BucketId(messageId),
                                    MessageId = messageId,
                                }),
                                cts.Token).ConfigureAwait(false);
                            if (response.Status == (byte)OverviewLocatorRpcStatus.NotFound)
                            {
                                Interlocked.Increment(ref lookupFailed);
                                lock (lookupFailureReasons)
                                {
                                    if (lookupFailureReasons.Count < 8)
                                    {
                                        lookupFailureReasons.Add("locator_status=NotFound");
                                    }
                                }
                            }
                            else if (response.Status != (byte)OverviewLocatorRpcStatus.Found)
                            {
                                Interlocked.Increment(ref lookupFailed);
                                lock (lookupFailureReasons)
                                {
                                    if (lookupFailureReasons.Count < 8)
                                    {
                                        lookupFailureReasons.Add("locator_status=" + response.Status.ToString(CultureInfo.InvariantCulture));
                                    }
                                }
                            }
                            else
                            {
                                Interlocked.Increment(ref lookupCompleted);
                            }
                        }
                        catch (OperationCanceledException) when (cts.IsCancellationRequested)
                        {
                            break;
                        }
                        catch (Exception ex)
                        {
                            Interlocked.Increment(ref lookupFailed);
                            lock (lookupFailureReasons)
                            {
                                if (lookupFailureReasons.Count < 8)
                                {
                                    lookupFailureReasons.Add(ex.GetType().Name + ": " + ex.Message);
                                }
                            }
                        }

                        lock (lookupLatencies)
                        {
                            lookupLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                        }

                        await Task.Delay(200, cts.Token).ConfigureAwait(false);
                    }
                });

                try
                {
                    await Task.WhenAll(producers.Concat(lookers).Concat(grouplessWorkers)).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }

                await sampler.ConfigureAwait(false);
                var endedUtc = DateTime.UtcNow;
                var endResources = OverviewDbD6Measurement.Capture(host);
                var publishElapsed = endedUtc - startedUtc;
                var publishResult = OverviewDbD6Measurement.Summarize(
                    "soak-publish",
                    publishLatencies,
                    publishElapsed,
                    0,
                    null,
                    publishFailed);
                var lookupResult = OverviewDbD6Measurement.Summarize(
                    "soak-lookup",
                    lookupLatencies,
                    publishElapsed,
                    0,
                    null,
                    lookupFailed);
                var grouplessResult = OverviewDbD6Measurement.Summarize(
                    "soak-groupless-lookup",
                    grouplessLatencies,
                    publishElapsed,
                    0,
                    null,
                    grouplessFailed);
                notes.Add("soak_end_utc=" + endedUtc.ToString("O", CultureInfo.InvariantCulture));
                notes.Add("publish_completed=" + publishCompleted.ToString(CultureInfo.InvariantCulture));
                notes.Add("lookup_completed=" + lookupCompleted.ToString(CultureInfo.InvariantCulture));
                notes.Add("groupless_completed=" + grouplessCompleted.ToString(CultureInfo.InvariantCulture));
                notes.Add("publish_failed=" + publishFailed.ToString(CultureInfo.InvariantCulture));
                notes.Add("lookup_failed=" + lookupFailed.ToString(CultureInfo.InvariantCulture));
                notes.Add("groupless_failed=" + grouplessFailed.ToString(CultureInfo.InvariantCulture));
                foreach (var reason in grouplessFailureReasons)
                {
                    notes.Add("groupless_failure_reason=" + reason);
                }
                foreach (var reason in lookupFailureReasons)
                {
                    notes.Add("lookup_failure_reason=" + reason);
                }
                notes.Add("retries=" + retries.ToString(CultureInfo.InvariantCulture));
                notes.Add("start_working_set=" + startResources.WorkingSetBytes.ToString(CultureInfo.InvariantCulture));
                notes.Add("end_working_set=" + endResources.WorkingSetBytes.ToString(CultureInfo.InvariantCulture));
                notes.Add("start_handles=" + startResources.HandleCount.ToString(CultureInfo.InvariantCulture));
                notes.Add("end_handles=" + endResources.HandleCount.ToString(CultureInfo.InvariantCulture));
                notes.Add("mysql_version=" + database.Version);
                OverviewDbD6Measurement.WriteEnvironment(outputDirectory, database.Version, database.HostLabel, notes);
                OverviewDbD6Measurement.WriteResults(outputDirectory, "d6-soak-results", [publishResult, lookupResult, grouplessResult]);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-samples.csv"), samples);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-notes.txt"), notes);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-host.txt"), hostOutput);
                var warmupHandles = samples.Count > 6
                    ? int.Parse(samples[6].Split(',')[3], CultureInfo.InvariantCulture)
                    : startResources.HandleCount;
                var leakedHandles = endResources.HandleCount > warmupHandles + 64;
                notes.Add("warmup_handles=" + warmupHandles.ToString(CultureInfo.InvariantCulture));
                var memoryGrew = endResources.WorkingSetBytes > startResources.WorkingSetBytes * 2
                    && endResources.WorkingSetBytes - startResources.WorkingSetBytes > 256L * 1024 * 1024;
                if (publishFailed > 0 || lookupFailed > 0 || grouplessFailed > 0 || leakedHandles || memoryGrew || host.HasExited)
                {
                    notes.Add("soak_verdict=failed");
                    File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-notes.txt"), notes);
                    File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-host.txt"), hostOutput);
                    return 1;
                }

                notes.Add("soak_verdict=completed");
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-notes.txt"), notes);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-host.txt"), hostOutput);
                Console.WriteLine("output=" + outputDirectory);
                return 0;
            }
            finally
            {
                if (host is not null)
                {
                    try
                    {
                        if (!host.HasExited)
                        {
                            host.Kill(entireProcessTree: true);
                            host.WaitForExit(15_000);
                        }
                    }
                    catch (InvalidOperationException)
                    {
                    }

                    host.Dispose();
                }

                if (database is not null)
                {
                    await OverviewDbD6Lab.RestoreLabTestInventoryAsync(database.Service).ConfigureAwait(false);
                    await OverviewDbD6Lab.RestoreLabLocatorShardSeedAsync(database.Service).ConfigureAwait(false);
                    await database.Service.DisposeAsync().ConfigureAwait(false);
                }

                try
                {
                    File.WriteAllLines(Path.Combine(outputDirectory, "d6-soak-host.txt"), hostOutput);
                    var logDirectory = Path.Combine(scratch, "server-1", "logs");
                    if (Directory.Exists(logDirectory))
                    {
                        var retained = Path.Combine(outputDirectory, "host-logs");
                        Directory.CreateDirectory(retained);
                        foreach (var file in Directory.GetFiles(logDirectory))
                        {
                            File.Copy(file, Path.Combine(retained, Path.GetFileName(file)), overwrite: true);
                        }
                    }
                }
                catch (IOException)
                {
                }

                OverviewDbD6Lab.TryDeleteDirectory(scratch);
            }
        }

        private static Process StartProductionProcess(
            string dataDirectory,
            string connectionString,
            int serverId,
            int queryPort,
            int locatorPort,
            List<string> hostOutput)
        {
            Directory.CreateDirectory(dataDirectory);
            Directory.CreateDirectory(Path.Combine(dataDirectory, "logs"));
            var exe = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.exe");
            var dll = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new ProcessStartInfo
            {
                FileName = File.Exists(exe) ? exe : "dotnet",
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            if (!File.Exists(exe))
            {
                start.ArgumentList.Add(dll);
            }

            start.Environment["OverviewDb__DataDirectory"] = dataDirectory;
            start.Environment["OverviewDb__ServerId"] = serverId.ToString(CultureInfo.InvariantCulture);
            start.Environment["OverviewDb__QueryEndpoint"] = "127.0.0.1:" + queryPort.ToString(CultureInfo.InvariantCulture);
            start.Environment["OverviewDb__LocatorListenAddress"] = "127.0.0.1";
            start.Environment["OverviewDb__LocatorListenPort"] = locatorPort.ToString(CultureInfo.InvariantCulture);
            start.Environment["OverviewDb__LocatorAdvertisedAddress"] = "127.0.0.1";
            start.Environment["OverviewDb__LocatorAdvertisedPort"] = locatorPort.ToString(CultureInfo.InvariantCulture);
            start.Environment["OverviewDb__Logging__File__LogDir"] = Path.Combine(dataDirectory, "logs");
            start.Environment["ConnectionStrings__NntpDB"] = connectionString;
            var process = Process.Start(start) ?? throw new InvalidOperationException("OverviewDB production host failed to start.");
            process.OutputDataReceived += (_, args) =>
            {
                if (args.Data is not null)
                {
                    lock (hostOutput)
                    {
                        hostOutput.Add(args.Data);
                    }
                }
            };
            process.ErrorDataReceived += (_, args) =>
            {
                if (args.Data is not null)
                {
                    lock (hostOutput)
                    {
                        hostOutput.Add(args.Data);
                    }
                }
            };
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            return process;
        }

        private static async Task WaitForPortAsync(int port, Process process)
        {
            var deadline = DateTime.UtcNow.AddSeconds(60);
            while (DateTime.UtcNow < deadline)
            {
                if (process.HasExited)
                {
                    throw new InvalidOperationException("OverviewDB production host exited before becoming ready.");
                }

                try
                {
                    using var client = new TcpClient();
                    await client.ConnectAsync("127.0.0.1", port).ConfigureAwait(false);
                    return;
                }
                catch (SocketException)
                {
                    await Task.Delay(50).ConfigureAwait(false);
                }
            }

            throw new TimeoutException("OverviewDB production host did not bind the expected port.");
        }

        private static async Task SampleAsync(
            Process process,
            string dataDirectory,
            List<string> samples,
            Func<int> publishCompleted,
            Func<int> lookupCompleted,
            Func<int> grouplessCompleted,
            Func<int> publishFailed,
            Func<int> lookupFailed,
            Func<int> grouplessFailed,
            Func<int> retries,
            CancellationToken cancellationToken)
        {
            var started = DateTime.UtcNow;
            while (!cancellationToken.IsCancellationRequested && !process.HasExited)
            {
                try
                {
                    var snapshot = OverviewDbD6Measurement.Capture(process);
                    samples.Add(
                        snapshot.Utc.ToString("O", CultureInfo.InvariantCulture) + ","
                        + (snapshot.Utc - started).TotalSeconds.ToString("0.###", CultureInfo.InvariantCulture) + ","
                        + snapshot.WorkingSetBytes.ToString(CultureInfo.InvariantCulture) + ","
                        + snapshot.HandleCount.ToString(CultureInfo.InvariantCulture) + ","
                        + snapshot.TotalProcessorTime.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture) + ","
                        + publishCompleted().ToString(CultureInfo.InvariantCulture) + ","
                        + lookupCompleted().ToString(CultureInfo.InvariantCulture) + ","
                        + grouplessCompleted().ToString(CultureInfo.InvariantCulture) + ","
                        + publishFailed().ToString(CultureInfo.InvariantCulture) + ","
                        + lookupFailed().ToString(CultureInfo.InvariantCulture) + ","
                        + grouplessFailed().ToString(CultureInfo.InvariantCulture) + ","
                        + retries().ToString(CultureInfo.InvariantCulture) + ","
                        + DirectorySize(dataDirectory).ToString(CultureInfo.InvariantCulture) + ","
                        + process.PrivateMemorySize64.ToString(CultureInfo.InvariantCulture) + ","
                        + process.Threads.Count.ToString(CultureInfo.InvariantCulture) + ","
                        + OverviewDbD6Measurement.CountTcpConnections().ToString(CultureInfo.InvariantCulture));
                    await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        /// <summary>
        /// Resolves one Message-ID through the Stage 5 authority path: catalogue map, OVDL lookup, and OVDM partition verification.
        /// </summary>
        private static async Task<(bool Ok, string Reason)> VerifyGrouplessAsync(
            MySqlOverviewDbPlacementCatalogue catalogue,
            OverviewLocatorRpcClient locatorClient,
            OverviewMembershipRpcClient membershipClient,
            string locatorEndpoint,
            string queryEndpoint,
            byte[] messageId,
            CancellationToken cancellationToken)
        {
            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId), cancellationToken)
                .ConfigureAwait(false);
            var live = await catalogue.GetLocatorShardAsync(shardId, cancellationToken).ConfigureAwait(false);
            var response = await locatorClient.CallLookupAsync(
                locatorEndpoint,
                OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                {
                    ShardId = shardId,
                    ServerId = live.ServerId,
                    Generation = live.Generation,
                    BucketId = LocatorHash.BucketId(messageId),
                    MessageId = messageId,
                }),
                cancellationToken).ConfigureAwait(false);
            if (response.Status != (byte)OverviewLocatorRpcStatus.Found || response.Memberships.Length == 0)
            {
                return (false, "locator_status=" + response.Status.ToString(CultureInfo.InvariantCulture)
                    + " memberships=" + response.Memberships.Length.ToString(CultureInfo.InvariantCulture));
            }

            foreach (var membership in response.Memberships)
            {
                var partition = await catalogue.GetPartitionAsync(membership.PartitionId, cancellationToken).ConfigureAwait(false);
                var verified = await membershipClient.CallAsync(
                    queryEndpoint,
                    OverviewMembershipRpc.EncodeLookup(
                        membership.Newsgroup,
                        messageId,
                        partition.PartitionId,
                        partition.ServerId,
                        partition.Generation),
                    cancellationToken).ConfigureAwait(false);
                if (verified.Status != (byte)OverviewMembershipLookupStatus.Present
                    || verified.ArticleNumber != membership.ArticleNumber)
                {
                    return (false, "partition_status=" + verified.Status.ToString(CultureInfo.InvariantCulture)
                        + " locator_article=" + membership.ArticleNumber.ToString(CultureInfo.InvariantCulture)
                        + " partition_article=" + verified.ArticleNumber.ToString(CultureInfo.InvariantCulture));
                }
            }

            return (true, string.Empty);
        }

        private static long DirectorySize(string path)
        {
            if (!Directory.Exists(path))
            {
                return 0;
            }

            long size = 0;
            foreach (var file in Directory.GetFiles(path, "*", SearchOption.AllDirectories))
            {
                try
                {
                    size += new FileInfo(file).Length;
                }
                catch (IOException)
                {
                }
            }

            return size;
        }

        private static async Task<LiveGroup> CreateGroupAsync(MySqlOverviewDbPlacementCatalogue catalogue, string prefix)
        {
            var newsgroupId = OverviewDbD6Lab.UniqueId();
            var partitionId = OverviewDbD6Lab.UniqueId();
            var name = prefix + newsgroupId.ToString(CultureInfo.InvariantCulture);
            await catalogue.CreateNewsgroupWithTailAsync(
                newsgroupId,
                Encoding.ASCII.GetBytes(name),
                partitionId,
                1_000_000).ConfigureAwait(false);
            return new LiveGroup(partitionId, name);
        }

        private sealed record LiveGroup(ulong PartitionId, string Name);

        private sealed class NntpDatabase
        {
            private NntpDatabase(VectorNNTPD.Common.NntpDb.NntpDbService service, string version, string hostLabel)
            {
                Service = service;
                Version = version;
                HostLabel = hostLabel;
            }

            public VectorNNTPD.Common.NntpDb.NntpDbService Service { get; }

            public string Version { get; }

            public string HostLabel { get; }

            public static async Task<NntpDatabase> StartAsync(string connectionString)
            {
                var service = await OverviewDbD6Lab.StartDatabaseAsync(connectionString).ConfigureAwait(false);
                var version = await OverviewDbD6Lab.ReadMysqlVersionAsync(service).ConfigureAwait(false);
                var host = await OverviewDbD6Lab.ReadMysqlHostAsync(service).ConfigureAwait(false);
                return new NntpDatabase(service, version, host);
            }
        }
    }
}
