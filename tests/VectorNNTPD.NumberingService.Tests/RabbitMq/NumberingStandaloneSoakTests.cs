using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Simulator;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.RabbitMq
{
    /// <summary>
    /// Opt-in standalone NumberingService process soak. Skips unless <c>VECTORNNTP_NUMBERING_SOAK=1</c>.
    /// Serialized with other live numbering tests because they share RabbitMQ topology.
    /// </summary>
    [Collection("NumberingLive")]
    public sealed class NumberingStandaloneSoakTests
    {
        /// <summary>
        /// Runs a sustained allocation and membership workload against the Release NumberingService executable.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task Soak_StandaloneProcess_SustainsAllocationAndMembershipWorkload()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_SOAK"), "1", StringComparison.Ordinal))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_SOAK=1 to run the standalone NumberingService soak.");
            }

            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            Assert.True(await RedisReachableAsync(), "Standalone NumberingService soak requires Redis at the shipped JSON endpoint.");

            var warmupSeconds = ReadPositiveInt("VECTORNNTP_NUMBERING_SOAK_WARMUP_SECONDS", 10);
            var durationSeconds = ReadPositiveInt("VECTORNNTP_NUMBERING_SOAK_SECONDS", 1800);
            var producerInflight = Math.Max(256, ReadPositiveInt("VECTORNNTP_NUMBERING_BENCH_INFLIGHT", 8192));
            var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
            Directory.CreateDirectory(reportDirectory);

            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingRabbitMqIntegrationTests.PurgeNumberingInputAsync(endpoints);
            await PurgeQueueAsync(endpoints, NumberingTopology.CallbackQueue);
            await PurgeQueueAsync(endpoints, NumberingTopology.OverviewDbInputQueue);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);

            var directory = NumberingTestSupport.CreateTempDirectory();
            var logDirectory = Path.Combine(directory, "logs");
            var simulatorDirectory = Path.Combine(directory, "simulator");
            Directory.CreateDirectory(logDirectory);
            Directory.CreateDirectory(simulatorDirectory);

            Process? process = null;
            Process? counters = null;
            NumberingProducerReplyQueue? replyQueue = null;
            RabbitMqServiceHandle? simulatorRabbit = null;
            OverviewDbSimulator? simulator = null;
            SimulatorStore? simulatorStore = null;
            try
            {
                process = await StartNumberingProcessAsync(directory, logDirectory);
                replyQueue = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
                simulatorRabbit = await StartSimulatorRabbitAsync(endpoints);
                simulatorStore = new SimulatorStore(simulatorDirectory);
                var simulatorMetrics = new SimulatorMetrics();
                simulator = new OverviewDbSimulator(
                    Options.Create(NumberingRabbitMqIntegrationTests.CreateSimulatorOptions(simulatorDirectory)),
                    simulatorRabbit.Service,
                    simulatorStore,
                    simulatorMetrics,
                    NullLogger<OverviewDbSimulator>.Instance);
                await simulator.StartAsync(CancellationToken.None);

                var countersPath = Path.Combine(reportDirectory, "standalone-soak-counters.csv");
                counters = StartCounters(process.Id, countersPath);

                var warmup = await RunProducerAsync(
                    endpoints,
                    replyQueue,
                    directory,
                    groupName,
                    warmupSeconds,
                    producerInflight,
                    sequenceBase: 0,
                    collectIntervals: false,
                    intervalPath: null,
                    process);
                var intervalPath = Path.Combine(reportDirectory, "standalone-soak-intervals.csv");
                var measurement = await RunProducerAsync(
                    endpoints,
                    replyQueue,
                    directory,
                    groupName,
                    durationSeconds,
                    producerInflight,
                    sequenceBase: warmup.Published,
                    collectIntervals: true,
                    intervalPath,
                    process);

                process.Refresh();
                Assert.False(process.HasExited, "NumberingService process exited during the soak.");
                var membershipPath = Path.Combine(directory, MembershipIndex.DatabaseFileName);
                var allocatorPath = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
                var walBytes = FileLength(membershipPath + "-wal");
                var membershipWal = ReadWalSnapshot(membershipPath);
                var allocatorWal = ReadWalSnapshot(allocatorPath);
                var autocheckpoint = ReadWalAutocheckpoint(membershipPath);
                var incomplete = ReadIncompleteCount(directory);
                var allocationFailed = CountLogLines(logDirectory, "Numbering allocation failed");
                var rejectedLogs = CountLogLines(logDirectory, "rejected");
                var ops = measurement.Completed / Math.Max(measurement.ElapsedSeconds, 0.001);
                var reportPath = Path.Combine(reportDirectory, "standalone-soak.txt");
                var intervalStats = ReadIntervalStats(intervalPath);
                var dlq = await QueueDepthAsync(endpoints, NumberingTopology.DeadLetterQueue);
                await File.WriteAllTextAsync(
                    reportPath,
                    $"exe={Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.NumberingService.exe")}{Environment.NewLine}" +
                    $"pid={process.Id}{Environment.NewLine}" +
                    $"data_directory={directory}{Environment.NewLine}" +
                    $"group={groupName}{Environment.NewLine}" +
                    $"warmup_s={warmupSeconds}{Environment.NewLine}" +
                    $"measure_s={durationSeconds}{Environment.NewLine}" +
                    $"producer_inflight={producerInflight}{Environment.NewLine}" +
                    $"published={measurement.Published}{Environment.NewLine}" +
                    $"allocated={measurement.Allocated}{Environment.NewLine}" +
                    $"completed={measurement.Completed}{Environment.NewLine}" +
                    $"rejected={measurement.Rejected}{Environment.NewLine}" +
                    $"elapsed_ms={measurement.ElapsedMilliseconds}{Environment.NewLine}" +
                    $"ops_per_sec={ops:F1}{Environment.NewLine}" +
                    $"interval_min_ops_s={intervalStats.MinCompleted:F1}{Environment.NewLine}" +
                    $"interval_max_ops_s={intervalStats.MaxCompleted:F1}{Environment.NewLine}" +
                    $"interval_samples={intervalStats.Samples}{Environment.NewLine}" +
                    $"working_set_start={intervalStats.WorkingSetStart}{Environment.NewLine}" +
                    $"working_set_end={intervalStats.WorkingSetEnd}{Environment.NewLine}" +
                    $"working_set_peak={intervalStats.WorkingSetPeak}{Environment.NewLine}" +
                    $"private_memory_start={intervalStats.PrivateStart}{Environment.NewLine}" +
                    $"private_memory_end={intervalStats.PrivateEnd}{Environment.NewLine}" +
                    $"private_memory_peak={intervalStats.PrivatePeak}{Environment.NewLine}" +
                    $"membership_wal_bytes={walBytes}{Environment.NewLine}" +
                    $"membership_db_bytes={FileLength(Path.Combine(directory, MembershipIndex.DatabaseFileName))}{Environment.NewLine}" +
                    $"allocator_wal_bytes={FileLength(Path.Combine(directory, NumberingCatalogue.DatabaseFileName) + "-wal")}{Environment.NewLine}" +
                    $"incomplete_articles={incomplete}{Environment.NewLine}" +
                    $"allocation_failed_logs={allocationFailed}{Environment.NewLine}" +
                    $"rejected_log_lines={rejectedLogs}{Environment.NewLine}" +
                    $"simulator_consumed_records={simulatorMetrics.ConsumedRecords}{Environment.NewLine}" +
                    $"simulator_callbacks_published={simulatorMetrics.CallbacksPublished}{Environment.NewLine}" +
                    $"input_queue={await QueueDepthAsync(endpoints, NumberingTopology.InputQueue)}{Environment.NewLine}" +
                    $"callback_queue={await QueueDepthAsync(endpoints, NumberingTopology.CallbackQueue)}{Environment.NewLine}" +
                    $"overview_queue={await QueueDepthAsync(endpoints, NumberingTopology.OverviewDbInputQueue)}{Environment.NewLine}" +
                    $"dead_letter_queue={dlq}{Environment.NewLine}" +
                    $"wal_autocheckpoint={autocheckpoint}{Environment.NewLine}" +
                    $"membership_wal_mxframe={membershipWal.MxFrame}{Environment.NewLine}" +
                    $"membership_wal_backfill={membershipWal.BackfilledFrames}{Environment.NewLine}" +
                    $"membership_wal_remaining={membershipWal.RemainingFrames}{Environment.NewLine}" +
                    $"allocator_wal_mxframe={allocatorWal.MxFrame}{Environment.NewLine}" +
                    $"allocator_wal_backfill={allocatorWal.BackfilledFrames}{Environment.NewLine}" +
                    $"allocator_wal_remaining={allocatorWal.RemainingFrames}{Environment.NewLine}" +
                    $"cpu_ms={process.TotalProcessorTime.TotalMilliseconds:F1}{Environment.NewLine}" +
                    $"working_set_final={process.WorkingSet64}{Environment.NewLine}" +
                    $"private_memory_final={process.PrivateMemorySize64}{Environment.NewLine}");

                if (counters is not null)
                {
                    StopCounters(counters);
                    counters.Dispose();
                    counters = null;
                }
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync();
                process.Dispose();
                process = null;
                await Task.Delay(TimeSpan.FromSeconds(6));

                var recovered = NumberingTestSupport.OpenMembershipIndex(directory);
                MembershipWalCheckpointResult recoveryCheckpoint;
                long recoveredCount;
                long recoveredIncomplete;
                try
                {
                    recoveredCount = recovered.Count;
                    recoveredIncomplete = recovered.CountIncompleteArticles();
                    recoveryCheckpoint = recovered.CheckpointPassive();
                }
                finally
                {
                    recovered.Dispose();
                }

                await File.AppendAllTextAsync(
                    reportPath,
                    $"recovery_membership_count={recoveredCount}{Environment.NewLine}" +
                    $"recovery_incomplete_articles={recoveredIncomplete}{Environment.NewLine}" +
                    $"recovery_checkpoint_busy={recoveryCheckpoint.Busy}{Environment.NewLine}" +
                    $"recovery_checkpoint_log_pages={recoveryCheckpoint.LogPages}{Environment.NewLine}" +
                    $"recovery_checkpointed_pages={recoveryCheckpoint.CheckpointedPages}{Environment.NewLine}" +
                    $"recovery_wal_bytes={FileLength(membershipPath + "-wal")}{Environment.NewLine}");

                process = await StartNumberingProcessAsync(directory, logDirectory);
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync();
                process.Dispose();
                process = null;

                Assert.True(recoveredCount >= measurement.Completed, "Recovered membership count was below the measure-window completions.");
                Assert.Equal(0, recoveredIncomplete);
                Assert.Equal(0, recoveryCheckpoint.Busy);
                Assert.Equal(recoveryCheckpoint.LogPages, recoveryCheckpoint.CheckpointedPages);

                Assert.Equal(0, measurement.Rejected);
                Assert.Equal(measurement.Published, measurement.Allocated);
                Assert.Equal(measurement.Published, measurement.Completed);
                Assert.Equal(0, incomplete);
                Assert.Equal(0, allocationFailed);
                Assert.True(ops > 0, "Standalone soak completed no operations. See " + reportPath);
            }
            finally
            {
                if (counters is not null)
                {
                    StopCounters(counters);
                    counters.Dispose();
                }

                if (simulator is not null)
                {
                    await simulator.StopAsync(CancellationToken.None);
                    await simulator.DisposeAsync();
                }

                simulatorStore?.Dispose();
                if (simulatorRabbit is not null)
                {
                    await simulatorRabbit.DisposeAsync();
                }

                if (replyQueue is not null)
                {
                    await replyQueue.DisposeAsync();
                }

                if (process is not null)
                {
                    if (!process.HasExited)
                    {
                        try
                        {
                            process.Kill(entireProcessTree: true);
                        }
                        catch (InvalidOperationException)
                        {
                        }

                        await process.WaitForExitAsync();
                    }

                    process.Dispose();
                }

                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Publishes NMIB batches against the standalone process and drains until completions catch published work.</summary>
        private static async Task<ProducerRun> RunProducerAsync(
            NumberingLiveEndpoints endpoints,
            NumberingProducerReplyQueue replyQueue,
            string directory,
            string groupName,
            int durationSeconds,
            int producerInflight,
            int sequenceBase,
            bool collectIntervals,
            string? intervalPath,
            Process process)
        {
            var started = Stopwatch.StartNew();
            var published = 0;
            var allocated = 0;
            var rejected = 0;
            var completed = 0;
            var nextCompleteSeq = (ulong)sequenceBase + 1;
            var factory = CreateFactory(endpoints);
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            using var sqlite = OpenReadOnly(Path.Combine(directory, MembershipIndex.DatabaseFileName));
            StreamWriter? writer = null;
            var sampler = new VectorNNTPD.NumberingService.Diagnostics.NumberingThroughputSampler();
            var previousCpu = process.TotalProcessorTime;
            var previousTimestamp = Stopwatch.GetTimestamp();
            if (collectIntervals && intervalPath is not null)
            {
                writer = new StreamWriter(intervalPath, append: false);
                await writer.WriteLineAsync(
                    "elapsed_s,interval_s,completed_ops_s,allocated,rejected,completed,published,working_set,private_memory,cpu_ms,membership_wal,allocator_wal,backlog,input_queue,callback_queue,overview_queue,utc,membership_mxframe,membership_backfill,membership_remaining,allocator_mxframe,allocator_backfill,allocator_remaining,dead_letter_queue");
                sampler.Observe(completed, allocated, previousTimestamp, Stopwatch.Frequency);
            }

            var batch = new List<NmibRecord>();
            var batchBytes = NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength;
            const int maxBatchBytes = 524_288;
            try
            {
                while (started.Elapsed < TimeSpan.FromSeconds(durationSeconds) || published > completed || batch.Count > 0)
                {
                    Assert.False(process.HasExited, "NumberingService process exited during producer load.");
                    while (started.Elapsed < TimeSpan.FromSeconds(durationSeconds) && published - completed < producerInflight)
                    {
                        var seq = (ulong)sequenceBase + (ulong)published + 1;
                        var payload = NumberingTestSupport.EncodeOverview($"<soak{published}-{started.ElapsedTicks}@example.test>", seq, groupName);
                        var record = new NmibRecord
                        {
                            ProducerId = 1,
                            ProducerSeq = seq,
                            ReplyKey = Encoding.ASCII.GetBytes(replyQueue.ReplyKey),
                            OverviewPayload = payload,
                        };
                        var recordBytes = 4 + 8 + 8 + 2 + record.ReplyKey.Length + 4 + payload.Length;
                        if (batch.Count > 0 && (batchBytes + recordBytes > maxBatchBytes || batch.Count >= 2048))
                        {
                            break;
                        }

                        batch.Add(record);
                        batchBytes += recordBytes;
                        published++;
                        if (batchBytes >= maxBatchBytes)
                        {
                            break;
                        }
                    }

                    if (batch.Count > 0)
                    {
                        var body = NmibCodec.Encode((ulong)published, batch);
                        var properties = new BasicProperties { DeliveryMode = DeliveryModes.Persistent, Persistent = true };
                        await channel.BasicPublishAsync(NumberingTopology.Exchange, NumberingTopology.InputQueue, false, properties, body);
                        batch.Clear();
                        batchBytes = NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength;
                    }

                    while (true)
                    {
                        var result = await replyQueue.Channel.BasicGetAsync(replyQueue.ReplyKey, autoAck: true);
                        if (result is null)
                        {
                            break;
                        }

                        Assert.True(NmrbCodec.TryDecode(result.Body, 2_097_152, out var decoded, out var error), error);
                        Assert.NotNull(decoded);
                        foreach (var record in decoded.Records)
                        {
                            if (record.Status == NmrbStatus.Rejected)
                            {
                                rejected++;
                            }
                            else
                            {
                                allocated++;
                            }
                        }
                    }

                    completed = AdvanceCompleted(sqlite, nextCompleteSeq, completed, out nextCompleteSeq);

                    if (collectIntervals && writer is not null)
                    {
                        var timestamp = Stopwatch.GetTimestamp();
                        var intervalSeconds = (timestamp - previousTimestamp) / (double)Stopwatch.Frequency;
                        if (intervalSeconds >= 5)
                        {
                            process.Refresh();
                            var cpu = process.TotalProcessorTime;
                            sampler.Observe(completed, allocated, timestamp, Stopwatch.Frequency);
                            var inputQueue = await QueueDepthAsync(endpoints, NumberingTopology.InputQueue);
                            var callbackQueue = await QueueDepthAsync(endpoints, NumberingTopology.CallbackQueue);
                            var overviewQueue = await QueueDepthAsync(endpoints, NumberingTopology.OverviewDbInputQueue);
                            var deadLetterQueue = await QueueDepthAsync(endpoints, NumberingTopology.DeadLetterQueue);
                            var membershipSnapshot = ReadWalSnapshot(Path.Combine(directory, MembershipIndex.DatabaseFileName));
                            var allocatorSnapshot = ReadWalSnapshot(Path.Combine(directory, NumberingCatalogue.DatabaseFileName));
                            await writer.WriteLineAsync(
                                string.Create(
                                    CultureInfo.InvariantCulture,
                                    $"{started.Elapsed.TotalSeconds:F1},{intervalSeconds:F3},{sampler.CompletedPerSecond:F1},{allocated},{rejected},{completed},{published},{process.WorkingSet64},{process.PrivateMemorySize64},{(cpu - previousCpu).TotalMilliseconds:F1},{FileLength(Path.Combine(directory, MembershipIndex.DatabaseFileName) + "-wal")},{FileLength(Path.Combine(directory, NumberingCatalogue.DatabaseFileName) + "-wal")},{published - completed},{inputQueue},{callbackQueue},{overviewQueue},{DateTime.UtcNow:O},{membershipSnapshot.MxFrame},{membershipSnapshot.BackfilledFrames},{membershipSnapshot.RemainingFrames},{allocatorSnapshot.MxFrame},{allocatorSnapshot.BackfilledFrames},{allocatorSnapshot.RemainingFrames},{deadLetterQueue}"));
                            await writer.FlushAsync();
                            previousTimestamp = timestamp;
                            previousCpu = cpu;
                        }
                    }

                    if (started.Elapsed >= TimeSpan.FromSeconds(durationSeconds) && published == completed && batch.Count == 0)
                    {
                        break;
                    }

                    if (started.Elapsed >= TimeSpan.FromSeconds(durationSeconds + 120))
                    {
                        throw new TimeoutException(
                            $"Standalone soak drain exceeded 120 seconds. published={published} allocated={allocated} completed={completed} rejected={rejected}.");
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(1));
                }
            }
            finally
            {
                if (writer is not null)
                {
                    await writer.DisposeAsync();
                }
            }

            started.Stop();
            return new ProducerRun(published, allocated, rejected, completed, started.ElapsedMilliseconds, started.Elapsed.TotalSeconds);
        }

        /// <summary>Advances the completed-sequence cursor using durable article-operation remainders.</summary>
        private static int AdvanceCompleted(SqliteConnection sqlite, ulong nextCompleteSeq, int completed, out ulong updatedNext)
        {
            updatedNext = nextCompleteSeq;
            using var command = sqlite.CreateCommand();
            command.CommandText =
                """
                SELECT completed
                FROM article_operations
                WHERE producer_id = $producer AND producer_seq = $seq;
                """;
            var producer = command.Parameters.Add("$producer", SqliteType.Blob);
            var seq = command.Parameters.Add("$seq", SqliteType.Blob);
            producer.Value = NumberingSqliteBinary.EncodeUInt64(1);
            while (true)
            {
                seq.Value = NumberingSqliteBinary.EncodeUInt64(updatedNext);
                var value = command.ExecuteScalar();
                if (value is null || Convert.ToInt64(value, CultureInfo.InvariantCulture) != 1)
                {
                    return completed;
                }

                completed++;
                updatedNext++;
            }
        }

        /// <summary>Starts VectorNNTPD.NumberingService.exe against an isolated data directory.</summary>
        private static async Task<Process> StartNumberingProcessAsync(string directory, string logDirectory)
        {
            var exe = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.NumberingService.exe");
            Assert.True(File.Exists(exe), "NumberingService executable was not copied to the test output directory.");
            var start = new ProcessStartInfo
            {
                FileName = exe,
                Arguments = "--console",
                WorkingDirectory = AppContext.BaseDirectory,
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                CreateNoWindow = true,
            };
            start.Environment["Numbering__DataDirectory"] = directory;
            start.Environment["Numbering__IdentityRetention"] = "00:00:00";
            start.Environment["Numbering__Logging__File__Enabled"] = "true";
            start.Environment["Numbering__Logging__File__LogDir"] = logDirectory;
            start.Environment["OverviewDbSimulator__DataDirectory"] = Path.Combine(directory, "simulator-unused");
            var process = new Process { StartInfo = start, EnableRaisingEvents = true };
            var output = new StringBuilder();
            process.OutputDataReceived += (_, args) =>
            {
                if (args.Data is not null)
                {
                    lock (output)
                    {
                        output.AppendLine(args.Data);
                    }
                }
            };
            process.ErrorDataReceived += (_, args) =>
            {
                if (args.Data is not null)
                {
                    lock (output)
                    {
                        output.AppendLine(args.Data);
                    }
                }
            };
            Assert.True(process.Start());
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();

            var started = DateTime.UtcNow;
            var deadline = started + TimeSpan.FromSeconds(45);
            while (DateTime.UtcNow < deadline)
            {
                if (process.HasExited)
                {
                    throw new InvalidOperationException(
                        "NumberingService process exited during startup with code " + process.ExitCode + ". " + output);
                }

                if (LogContainsAfter(logDirectory, started, "Numbering runtime started"))
                {
                    return process;
                }

                await Task.Delay(100);
            }

            process.Kill(entireProcessTree: true);
            throw new TimeoutException("NumberingService process did not become ready.");
        }

        /// <summary>Starts <c>dotnet-counters collect</c> against the NumberingService process.</summary>
        private static Process? StartCounters(int processId, string outputPath)
        {
            if (File.Exists(outputPath))
            {
                File.Delete(outputPath);
            }

            var counters = new Process
            {
                StartInfo = new ProcessStartInfo
                {
                    FileName = "dotnet-counters",
                    Arguments =
                        "collect --process-id " + processId.ToString(CultureInfo.InvariantCulture) +
                        " --refresh-interval 5 --format csv --output \"" + outputPath +
                        "\" --counters System.Runtime",
                    UseShellExecute = false,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                    RedirectStandardInput = true,
                    CreateNoWindow = true,
                },
            };
            if (!counters.Start())
            {
                counters.Dispose();
                return null;
            }

            return counters;
        }

        /// <summary>Stops a <c>dotnet-counters collect</c> session so the CSV file is flushed.</summary>
        private static void StopCounters(Process counters)
        {
            if (counters.HasExited)
            {
                return;
            }

            try
            {
                counters.StandardInput.WriteLine("q");
                counters.StandardInput.Close();
            }
            catch (InvalidOperationException)
            {
            }
            catch (IOException)
            {
            }

            if (!counters.WaitForExit(15_000))
            {
                try
                {
                    counters.Kill(entireProcessTree: true);
                }
                catch (InvalidOperationException)
                {
                }
            }
        }

        /// <summary>Reads interval CSV extrema for completed operations/sec and process memory.</summary>
        private static IntervalStats ReadIntervalStats(string path)
        {
            if (!File.Exists(path))
            {
                return default;
            }

            var lines = File.ReadAllLines(path);
            double min = double.MaxValue;
            double max = 0;
            long wsStart = 0;
            long wsEnd = 0;
            long wsPeak = 0;
            long privateStart = 0;
            long privateEnd = 0;
            long privatePeak = 0;
            var samples = 0;
            for (var i = 1; i < lines.Length; i++)
            {
                var parts = lines[i].Split(',');
                if (parts.Length < 9)
                {
                    continue;
                }

                var completedOps = double.Parse(parts[2], CultureInfo.InvariantCulture);
                var workingSet = long.Parse(parts[7], CultureInfo.InvariantCulture);
                var privateMemory = long.Parse(parts[8], CultureInfo.InvariantCulture);
                if (samples == 0)
                {
                    wsStart = workingSet;
                    privateStart = privateMemory;
                    min = completedOps;
                }

                min = Math.Min(min, completedOps);
                max = Math.Max(max, completedOps);
                wsEnd = workingSet;
                privateEnd = privateMemory;
                wsPeak = Math.Max(wsPeak, workingSet);
                privatePeak = Math.Max(privatePeak, privateMemory);
                samples++;
            }

            return new IntervalStats(samples, samples == 0 ? 0 : min, max, wsStart, wsEnd, wsPeak, privateStart, privateEnd, privatePeak);
        }

        /// <summary>Starts a RabbitMQ service for the OverviewDB simulator.</summary>
        private static async Task<RabbitMqServiceHandle> StartSimulatorRabbitAsync(NumberingLiveEndpoints endpoints)
        {
            var service = await NumberingRabbitMqIntegrationTests.StartRabbitMqAsync(endpoints);
            return new RabbitMqServiceHandle(service);
        }

        /// <summary>Opens a read-only SQLite connection to the membership database.</summary>
        private static SqliteConnection OpenReadOnly(string path)
        {
            var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Mode = SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            return connection;
        }

        /// <summary>Reads WAL-index counters, or zeros when the SHM file cannot be sampled.</summary>
        private static SqliteWalIndexSnapshot ReadWalSnapshot(string databasePath) =>
            SqliteWalIndexSnapshot.TryRead(databasePath, out var snapshot) ? snapshot : default;

        /// <summary>Reads <c>PRAGMA wal_autocheckpoint</c> from a read-only connection.</summary>
        private static long ReadWalAutocheckpoint(string databasePath)
        {
            using var connection = OpenReadOnly(databasePath);
            using var command = connection.CreateCommand();
            command.CommandText = "PRAGMA wal_autocheckpoint;";
            return Convert.ToInt64(command.ExecuteScalar() ?? 0L, CultureInfo.InvariantCulture);
        }

        /// <summary>Counts incomplete durable article operations.</summary>
        private static long ReadIncompleteCount(string directory)
        {
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            if (!File.Exists(path))
            {
                return 0;
            }

            using var connection = OpenReadOnly(path);
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM article_operations WHERE completed = 0;";
            return (long)(command.ExecuteScalar() ?? 0L);
        }

        /// <summary>Returns the current queue depth, or -1 when the queue cannot be queried.</summary>
        private static async Task<int> QueueDepthAsync(NumberingLiveEndpoints endpoints, string queue)
        {
            try
            {
                var factory = CreateFactory(endpoints);
                await using var connection = await factory.CreateConnectionAsync();
                await using var channel = await connection.CreateChannelAsync();
                var declare = await channel.QueueDeclarePassiveAsync(queue);
                return (int)declare.MessageCount;
            }
            catch (Exception ex) when (ex is RabbitMQ.Client.Exceptions.OperationInterruptedException or InvalidOperationException)
            {
                return -1;
            }
        }

        /// <summary>Purges leftover deliveries from one numbering queue.</summary>
        private static async Task PurgeQueueAsync(NumberingLiveEndpoints endpoints, string queue)
        {
            var factory = CreateFactory(endpoints);
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            try
            {
                await channel.QueuePurgeAsync(queue);
            }
            catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
            {
            }
        }

        /// <summary>Creates a RabbitMQ connection factory from live endpoints. Password is not logged.</summary>
        private static ConnectionFactory CreateFactory(NumberingLiveEndpoints endpoints) =>
            new()
            {
                HostName = endpoints.RabbitHost,
                Port = endpoints.RabbitPort,
                UserName = endpoints.Username,
                Password = endpoints.Password,
                VirtualHost = endpoints.VirtualHost,
            };

        /// <summary>Returns whether the shipped Redis heartbeat endpoint accepts TCP.</summary>
        private static async Task<bool> RedisReachableAsync()
        {
            try
            {
                using var client = new TcpClient();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await client.ConnectAsync("198.18.0.70", 6379, timeout.Token);
                return client.Connected;
            }
            catch (Exception ex) when (ex is SocketException or OperationCanceledException or IOException)
            {
                return false;
            }
        }

        /// <summary>Returns whether a log line containing <paramref name="text"/> was written at or after <paramref name="started"/>.</summary>
        private static bool LogContainsAfter(string logDirectory, DateTime started, string text)
        {
            if (!Directory.Exists(logDirectory))
            {
                return false;
            }

            foreach (var file in Directory.GetFiles(logDirectory, "*.log"))
            {
                try
                {
                    using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                    using var reader = new StreamReader(stream);
                    while (reader.ReadLine() is { } line)
                    {
                        if (line.Contains(text, StringComparison.Ordinal)
                            && line.Length >= 23
                            && DateTime.TryParse(line.AsSpan(0, 23), out var timestamp)
                            && timestamp >= started.AddSeconds(-1))
                        {
                            return true;
                        }
                    }
                }
                catch (IOException)
                {
                }
            }

            return false;
        }

        /// <summary>Counts log lines containing <paramref name="text"/>.</summary>
        private static int CountLogLines(string logDirectory, string text)
        {
            var count = 0;
            if (!Directory.Exists(logDirectory))
            {
                return 0;
            }

            foreach (var file in Directory.GetFiles(logDirectory, "*.log"))
            {
                try
                {
                    using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                    using var reader = new StreamReader(stream);
                    while (reader.ReadLine() is { } line)
                    {
                        if (line.Contains(text, StringComparison.Ordinal))
                        {
                            count++;
                        }
                    }
                }
                catch (IOException)
                {
                }
            }

            return count;
        }

        /// <summary>Returns a file length, or 0 when the file is absent.</summary>
        private static long FileLength(string path) => File.Exists(path) ? new FileInfo(path).Length : 0;

        /// <summary>Reads a positive integer environment variable or returns <paramref name="fallback"/>.</summary>
        private static int ReadPositiveInt(string name, int fallback) =>
            int.TryParse(Environment.GetEnvironmentVariable(name), out var parsed) && parsed > 0 ? parsed : fallback;

        /// <summary>Walks parents of the test output directory until <c>VectorNNTPD.slnx</c> is found.</summary>
        private static string FindRepositoryRoot()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "VectorNNTPD.slnx")))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }

            throw new InvalidOperationException("VectorNNTPD.slnx was not found above the test output directory.");
        }

        /// <summary>One producer measurement window.</summary>
        private readonly record struct ProducerRun(
            int Published,
            int Allocated,
            int Rejected,
            int Completed,
            long ElapsedMilliseconds,
            double ElapsedSeconds);

        /// <summary>Interval CSV extrema.</summary>
        private readonly record struct IntervalStats(
            int Samples,
            double MinCompleted,
            double MaxCompleted,
            long WorkingSetStart,
            long WorkingSetEnd,
            long WorkingSetPeak,
            long PrivateStart,
            long PrivateEnd,
            long PrivatePeak);

        /// <summary>Owns a simulator RabbitMQ service.</summary>
        private sealed class RabbitMqServiceHandle : IAsyncDisposable
        {
            /// <summary>Captures the started RabbitMQ service.</summary>
            internal RabbitMqServiceHandle(VectorNNTPD.Common.Messaging.RabbitMq.RabbitMqService service) => Service = service;

            /// <summary>Started RabbitMQ service.</summary>
            internal VectorNNTPD.Common.Messaging.RabbitMq.RabbitMqService Service { get; }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                await Service.StopAsync(CancellationToken.None);
                await Service.DisposeAsync();
            }
        }

    }
}
