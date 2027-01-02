using System.Diagnostics;
using System.Reflection;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Callbacks;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Hosting;
using VectorNNTPD.NumberingService.Publication;
using VectorNNTPD.NumberingService.Simulator;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.RabbitMq
{
    /// <summary>
    /// Live MySQL, RabbitMQ, runtime, and OverviewDB simulator path, plus opt-in benchmarks.
    /// Serialized with other live numbering tests because they share the owner row and topology.
    /// </summary>
    [Collection("NumberingLive")]
    public sealed class NumberingRabbitMqIntegrationTests
    {
        /// <summary>
        /// One article is allocated, published, committed by the simulator, and applied as a callback.
        /// <c>count_low</c> remains 0 and <c>count_high</c> advances from availability evidence.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task EndToEnd_AllocatesPublishesSimulatesCommitAndAppliesCallback()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var result = await fixture.PublishAndWaitForResultAsync("<e2e@example.test>", 1);
            Assert.Equal(NmrbStatus.Allocated, result.Status);
            Assert.Single(result.Memberships);
            Assert.True(result.Memberships[0].ArticleNumber >= 1);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            var completedDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            while (DateTime.UtcNow < completedDeadline && fixture.Metrics.OperationsCompleted < 1)
            {
                await Task.Delay(50);
            }

            Assert.Equal(1, fixture.Metrics.OperationsCompleted);
            Assert.Equal(0, fixture.Allocator.Identities.CountIncompleteArticles());
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
            (ulong CountLow, ulong CountHigh) watermarks = (1, 0);
            while (DateTime.UtcNow < deadline)
            {
                watermarks = await NumberingLiveMySql.ReadWatermarksAsync(fixture.Endpoints.ConnectionString, fixture.GroupName);
                if (watermarks.CountLow == 0 && watermarks.CountHigh >= 1)
                {
                    break;
                }

                await Task.Delay(100);
            }

            Assert.Equal(0UL, watermarks.CountLow);
            Assert.True(watermarks.CountHigh >= 1);
        }

        /// <summary>A burst of live articles completes once each after catalogue confirmation.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task EndToEnd_BurstCompletesEveryArticleOnce()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            const int count = 32;
            for (var i = 0; i < count; i++)
            {
                var result = await fixture.PublishAndWaitForResultAsync($"<burst{i}@example.test>", (ulong)i + 1);
                Assert.Equal(NmrbStatus.Allocated, result.Status);
            }

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < deadline && fixture.Metrics.OperationsCompleted < count)
            {
                await Task.Delay(50);
            }

            Assert.Equal(count, fixture.Metrics.OperationsCompleted);
            Assert.Equal(0, fixture.Allocator.Identities.CountIncompleteArticles());
            Assert.Equal(0, fixture.Metrics.CallbackNacks);
        }

        /// <summary>Prefetch 256 and the shipped Bloom budget still complete a live article burst.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task EndToEnd_Prefetch256BurstCompletesEveryArticleOnce()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64, bloomFilterMemoryBytes: 536_870_912);
            const int count = 32;
            for (var i = 0; i < count; i++)
            {
                var result = await fixture.PublishAndWaitForResultAsync($"<burst256{i}@example.test>", (ulong)i + 1);
                Assert.Equal(NmrbStatus.Allocated, result.Status);
            }

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < deadline && fixture.Metrics.OperationsCompleted < count)
            {
                await Task.Delay(50);
            }

            Assert.Equal(count, fixture.Metrics.OperationsCompleted);
            Assert.Equal(0, fixture.Allocator.Identities.CountIncompleteArticles());
        }

        /// <summary>
        /// Runtime startup with the shipped 512 MiB Bloom budget rebuilds a complete filter and allocates.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task RuntimeStart_WithShippedBloomBudget_BecomesReadyAndAllocates()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync(bloomFilterMemoryBytes: 536_870_912);
            Assert.True(fixture.Runtime.IsReady);
            Assert.True(fixture.Allocator.Identities.BloomComplete);
            Assert.Equal(536_870_912, fixture.Allocator.Identities.Bloom.MemoryBytes);
            var result = await fixture.PublishAndWaitForResultAsync("<bloom512@example.test>", 1);
            Assert.Equal(NmrbStatus.Allocated, result.Status);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
        }

        /// <summary>
        /// A duplicate NMIB returns the original article number with <see cref="NmrbStatus.DuplicateReplay"/>
        /// and does not advance allocated high.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task DuplicateNmib_DoesNotAllocateASecondNumber()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var first = await fixture.PublishAndWaitForResultAsync("<dup@example.test>", 1);
            var second = await fixture.PublishAndWaitForResultAsync("<dup@example.test>", 1);
            Assert.Equal(first.Memberships[0].ArticleNumber, second.Memberships[0].ArticleNumber);
            Assert.Equal(NmrbStatus.DuplicateReplay, second.Status);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            var group = fixture.Allocator.SnapshotGroups().Single(state => state.GroupOctets.AsSpan().SequenceEqual(System.Text.Encoding.UTF8.GetBytes(fixture.GroupName)));
            Assert.Equal(first.Memberships[0].ArticleNumber, group.AllocatedHigh);
        }

        /// <summary>
        /// A confirm-publish to a bound queue succeeds. A mandatory publish to an unbound routing key
        /// completes without succeeded status.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task PublisherConfirm_SucceedsForBoundQueue_AndMandatoryReturnFailsUnroutable()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            await using var rabbit = await StartRabbitMqAsync(endpoints);
            var session = new ConfirmPublishSession(rabbit, TimeSpan.FromSeconds(5), 256, 8, TimeProvider.System);
            session.Start();
            try
            {
                if (!rabbit.TryGetCurrent(out var handle) || !handle.IsCurrent)
                {
                    Assert.Fail("RabbitMQ is not ready.");
                }

                await using (var topology = await handle.Connection.CreateTopologyChannelAsync(CancellationToken.None))
                {
                    await topology.ExchangeDeclareAsync(NumberingTopology.Exchange, "direct", true, false, null, CancellationToken.None);
                    await topology.QueueDeclareAsync(NumberingTopology.CallbackQueue, true, false, false, NumberingTopology.QuorumArguments, CancellationToken.None);
                    await topology.QueueBindAsync(NumberingTopology.CallbackQueue, NumberingTopology.Exchange, NumberingTopology.CallbackQueue, null, CancellationToken.None);
                }

                var ok = await session.PublishAsync(
                    NumberingTopology.Exchange,
                    NumberingTopology.CallbackQueue,
                    "confirm-ok",
                    "numbering-tests",
                    "ok"u8.ToArray(),
                    "ok",
                    CancellationToken.None);
                Assert.Equal(PublicationAttemptStatus.Succeeded, (await ok.Completion).Status);

                var returned = await session.PublishAsync(
                    NumberingTopology.Exchange,
                    "numbering.unroutable." + Guid.NewGuid().ToString("N"),
                    "confirm-return",
                    "numbering-tests",
                    "no"u8.ToArray(),
                    "return",
                    CancellationToken.None);
                var outcome = await returned.Completion;
                Assert.NotEqual(PublicationAttemptStatus.Succeeded, outcome.Status);
            }
            finally
            {
                await session.DisposeAsync();
            }
        }

        /// <summary>
        /// NMOB published before the simulator starts still becomes available after the simulator starts.
        /// Restarting the simulator then still completes a second membership.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task SimulatorRestart_RedeliversUnackedNmobAndCompletesCallback()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync(startSimulator: false);
            _ = await fixture.PublishAndWaitForResultAsync("<restart@example.test>", 1);
            Assert.True(fixture.Allocator.SnapshotGroups().Count > 0);
            await fixture.StartSimulatorAsync();
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            await fixture.RestartSimulatorAsync();
            _ = await fixture.PublishAndWaitForResultAsync("<restart2@example.test>", 2);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30), minAvailable: 2));
        }

        /// <summary>
        /// Aborting the numbering broker connection recovers consumers, restores readiness, and completes a second membership.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task Reconnect_RecoversConsumersAndCompletesASecondMembership()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            _ = await fixture.PublishAndWaitForResultAsync("<reconnect1@example.test>", 1);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            Assert.Equal(0, fixture.Metrics.Reconnects);
            await fixture.AbortNumberingBrokerConnectionAsync();
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (fixture.Metrics.Reconnects == 0 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(100);
            }

            Assert.True(
                fixture.Metrics.Reconnects >= 1,
                $"Numbering runtime did not recover consumers after the broker connection was aborted. Ready={fixture.Runtime.IsReady}.");
            Assert.True(fixture.Runtime.IsReady);
            _ = await fixture.PublishAndWaitForResultAsync("<reconnect2@example.test>", 2);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30), minAvailable: 2));
            var completedDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (DateTime.UtcNow < completedDeadline && fixture.Metrics.OperationsCompleted < 2)
            {
                await Task.Delay(50);
            }

            Assert.Equal(2, fixture.Metrics.OperationsCompleted);
            Assert.Equal(0, fixture.Allocator.Identities.CountIncompleteArticles());
        }

        /// <summary>
        /// Durable article remainders survive membership-index reopen, and Bloom rebuild restores a complete filter.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task MembershipReopen_RestoresIncompleteRemainderAndBloom()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync(startSimulator: false);
            _ = await fixture.PublishAndWaitForResultAsync("<reopen-incomplete@example.test>", 1);
            Assert.Equal(1, fixture.Allocator.Identities.CountIncompleteArticles());

            var restored = NumberingTestSupport.OpenMembershipIndex(fixture.DataDirectory);
            try
            {
                Assert.Equal(1, restored.Count);
                Assert.Equal(1, restored.CountIncompleteArticles());
                Assert.True(restored.BloomComplete);
            }
            finally
            {
                restored.Dispose();
            }

            await fixture.StartSimulatorAsync();
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < deadline && fixture.Metrics.OperationsCompleted < 1)
            {
                await Task.Delay(50);
            }

            Assert.Equal(1, fixture.Metrics.OperationsCompleted);
            Assert.Equal(0, fixture.Allocator.Identities.CountIncompleteArticles());
        }

        /// <summary>
        /// Runtime stop leaves the runtime not ready and retains in-memory group state after a completed membership.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task Shutdown_StopsConsumersAndLeavesCheckpointDurable()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            _ = await fixture.PublishAndWaitForResultAsync("<stop@example.test>", 1);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            await fixture.Runtime.StopAsync(CancellationToken.None);
            Assert.False(fixture.Runtime.IsReady);
            Assert.NotEmpty(fixture.Allocator.SnapshotGroups());
        }

        /// <summary>
        /// After a graceful stop, a second runtime on the same SQLite data directory allocates a new article number
        /// and does not reuse the previously exposed number.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task RestartAfterGracefulShutdown_DoesNotReuseArticleNumbers()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
            var directory = NumberingTestSupport.CreateTempDirectory();
            var (catalogue, _, database, _) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints, directory);
            try
            {
                await using var rabbit = await StartRabbitMqAsync(endpoints);
                var options = CreateNumberingOptions(directory);
                catalogue.ExpireOwnershipForTests();
                var firstNumber = await AllocateOneAsync(catalogue, rabbit, options, directory, groupName, "<restart1@example.test>", 1);
                var secondNumber = await AllocateOneAsync(catalogue, rabbit, options, directory, groupName, "<restart2@example.test>", 2);
                Assert.True(secondNumber > firstNumber);
                var checkpoint = await catalogue.TryGetCheckpointAsync(Encoding.UTF8.GetBytes(groupName), CancellationToken.None);
                Assert.NotNull(checkpoint);
                Assert.True(checkpoint.ReservedHigh >= secondNumber);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
            }
        }

        /// <summary>
        /// After the catalogue is disposed without a graceful ownership release, takeover waits for lease expiry
        /// and recovery still resumes above the durable reserved high-water mark.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task RestartAfterAbruptCatalogueDispose_RequiresExpiryAndDoesNotReuseNumbers()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
            var directory = NumberingTestSupport.CreateTempDirectory();
            var database = await NumberingLiveMySql.StartDatabaseAsync(endpoints);
            NumberingCatalogue? catalogue = new NumberingCatalogue(database, directory, TimeProvider.System);
            try
            {
                await catalogue.EnsureSchemaAsync(CancellationToken.None);
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromSeconds(30), CancellationToken.None);
                var groupHash = new byte[NumberingLimits.HashLength];
                NumberingIdentity.HashGroup(Encoding.UTF8.GetBytes(groupName), groupHash);
                var reserved = await catalogue.ReserveRangeAsync(lease, Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None);
                Assert.Equal(100UL, reserved.ReservedHigh);
                catalogue.Dispose();
                catalogue = new NumberingCatalogue(database, directory, TimeProvider.System);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromSeconds(30), CancellationToken.None));
                catalogue.ExpireOwnershipForTests();

                await using var rabbit = await StartRabbitMqAsync(endpoints);
                var options = CreateNumberingOptions(directory);
                var identities = NumberingTestSupport.OpenMembershipIndex(directory, options.IdentityRetention, bloomMemoryBytes: options.BloomFilterMemoryBytes);
                var allocator = new NumberingAllocator(catalogue, options, TimeProvider.System, identities);
                var checkpoints = new NumberingCheckpointStore(directory, options.CheckpointPartitionCount);
                var runtime = new NumberingRuntime(
                    Options.Create(options),
                    rabbit,
                    catalogue,
                    allocator,
                    checkpoints,
                    new NumberingCallbackApplier(allocator, identities),
                    identities,
                    new NumberingMetrics(),
                    NullLogger<NumberingRuntime>.Instance);
                await runtime.StartAsync(CancellationToken.None);
                try
                {
                    var recovered = allocator.SnapshotGroups()
                        .Single(state => state.GroupOctets.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(groupName)));
                    Assert.True(recovered.NextArticle > 100);
                    Assert.True(recovered.ReservedHigh > 100);
                }
                finally
                {
                    await runtime.StopAsync(CancellationToken.None);
                }
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
            }
        }

        /// <summary>
        /// With a durable reservation and no local checkpoint files, recovery reserves forward of the previous
        /// reserved high-water and resumes allocation above that mark.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task CheckpointLoss_ReservesForwardFromDurableReservedHigh()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
            var directory = NumberingTestSupport.CreateTempDirectory();
            var (catalogue, lease, database, _) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints, directory);
            try
            {
                var groupHash = new byte[NumberingLimits.HashLength];
                NumberingIdentity.HashGroup(Encoding.UTF8.GetBytes(groupName), groupHash);
                var reserved = await catalogue.ReserveRangeAsync(lease, Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None);
                Assert.Equal(100UL, reserved.ReservedHigh);
                catalogue.ExpireOwnershipForTests();

                await using var rabbit = await StartRabbitMqAsync(endpoints);
                var options = CreateNumberingOptions(directory);
                var identities = NumberingTestSupport.OpenMembershipIndex(directory, options.IdentityRetention, bloomMemoryBytes: options.BloomFilterMemoryBytes);
                var allocator = new NumberingAllocator(catalogue, options, TimeProvider.System, identities);
                var checkpoints = new NumberingCheckpointStore(directory, options.CheckpointPartitionCount);
                var runtime = new NumberingRuntime(
                    Options.Create(options),
                    rabbit,
                    catalogue,
                    allocator,
                    checkpoints,
                    new NumberingCallbackApplier(allocator, identities),
                    identities,
                    new NumberingMetrics(),
                    NullLogger<NumberingRuntime>.Instance);
                await runtime.StartAsync(CancellationToken.None);
                try
                {
                    var recovered = allocator.SnapshotGroups()
                        .Single(state => state.GroupOctets.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(groupName)));
                    Assert.True(recovered.ReservedHigh > 100);
                    Assert.True(recovered.NextArticle > 100);
                    var checkpoint = await catalogue.TryGetCheckpointAsync(Encoding.UTF8.GetBytes(groupName), CancellationToken.None);
                    Assert.NotNull(checkpoint);
                    Assert.True(checkpoint.ReservedHigh > 100);
                }
                finally
                {
                    await runtime.StopAsync(CancellationToken.None);
                }
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
            }
        }

        /// <summary>
        /// Opt-in sustained end-to-end benchmark. Skips unless <c>VECTORNNTP_NUMBERING_BENCH=1</c>.
        /// Writes a local report under <c>.artifacts/numbering-bench</c> and asserts at least 8,000 completed operations/sec.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task Benchmark_MeasuresEndToEndNumberingPath()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH"), "1", StringComparison.Ordinal))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_BENCH=1 to run the sustained numbering benchmark.");
            }

            var warmupSeconds = int.TryParse(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_WARMUP_SECONDS"), out var parsedWarmup)
                ? parsedWarmup
                : 10;
            var durationSeconds = int.TryParse(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_SECONDS"), out var parsedSeconds)
                ? parsedSeconds
                : 30;
            var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
            Directory.CreateDirectory(reportDirectory);
            ProducerRun measurement;
            double ops;
            string reportPath;
            var bloomBytes = long.TryParse(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_BLOOM_BYTES"), out var parsedBloom)
                ? parsedBloom
                : 8L * 1024 * 1024;
            await using (var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64, bloomFilterMemoryBytes: bloomBytes))
            {
                var warmup = await RunProducerAsync(fixture, warmupSeconds, 524_288, collectLatencies: false);
                var process = Process.GetCurrentProcess();
                process.Refresh();
                var cpuBefore = process.TotalProcessorTime;
                var memoryBefore = process.WorkingSet64;
                var intervalPath = Path.Combine(reportDirectory, "end-to-end-intervals.csv");
                using var intervalCts = new CancellationTokenSource();
                var intervalTask = RecordBenchIntervalsAsync(fixture, intervalPath, intervalCts.Token);
                try
                {
                    measurement = await RunProducerAsync(fixture, durationSeconds, 524_288, collectLatencies: true, sequenceBase: warmup.Published);
                }
                finally
                {
                    await intervalCts.CancelAsync();
                    try
                    {
                        await intervalTask.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }
                process.Refresh();
                measurement.Latencies.Sort();
                var checkpointStart = Stopwatch.GetTimestamp();
                var checkpoint = fixture.Allocator.Identities.CheckpointPassive();
                var checkpointMs = Stopwatch.GetElapsedTime(checkpointStart).TotalMilliseconds;
                ops = measurement.Completed / Math.Max(measurement.ElapsedSeconds, 0.001);
                reportPath = Path.Combine(reportDirectory, "end-to-end.txt");
                await File.WriteAllTextAsync(
                    reportPath,
                    $"warmup_s={warmupSeconds}{Environment.NewLine}" +
                    $"measure_s={durationSeconds}{Environment.NewLine}" +
                    $"published={measurement.Published}{Environment.NewLine}" +
                    $"completed={measurement.Completed}{Environment.NewLine}" +
                    $"elapsed_ms={measurement.ElapsedMilliseconds}{Environment.NewLine}" +
                    $"ops_per_sec={ops:F1}{Environment.NewLine}" +
                    $"p50_ms={Percentile(measurement.Latencies, 0.50):F2}{Environment.NewLine}" +
                    $"p95_ms={Percentile(measurement.Latencies, 0.95):F2}{Environment.NewLine}" +
                    $"p99_ms={Percentile(measurement.Latencies, 0.99):F2}{Environment.NewLine}" +
                    $"input_acks={fixture.Metrics.InputAcks}{Environment.NewLine}" +
                    $"callbacks_applied={fixture.Metrics.CallbacksApplied}{Environment.NewLine}" +
                    $"callback_batches={fixture.Metrics.CallbackBatches}{Environment.NewLine}" +
                    $"avg_callback_batch_records={(fixture.Metrics.CallbackBatches <= 0 ? 0 : (double)fixture.Metrics.CallbacksApplied / fixture.Metrics.CallbackBatches):F1}{Environment.NewLine}" +
                    $"simulator_callbacks_published={fixture.SimulatorMetrics.CallbacksPublished}{Environment.NewLine}" +
                    $"operations_received={fixture.Metrics.OperationsReceived}{Environment.NewLine}" +
                    $"operations_completed={fixture.Metrics.OperationsCompleted}{Environment.NewLine}" +
                    $"operations_failed={fixture.Metrics.OperationsFailed}{Environment.NewLine}" +
                    $"operations_rejected={fixture.Metrics.OperationsRejected}{Environment.NewLine}" +
                    $"callbacks_confirmed={fixture.Metrics.CallbacksConfirmed}{Environment.NewLine}" +
                    $"publication_success={fixture.Metrics.PublicationSuccess}{Environment.NewLine}" +

                    $"input_nacks={fixture.Metrics.InputNacks}{Environment.NewLine}" +
                    $"checkpoints={fixture.Metrics.Checkpoints}{Environment.NewLine}" +
                    $"reservations={fixture.Metrics.Reservations}{Environment.NewLine}" +
                    $"simulator_commits={fixture.SimulatorMetrics.Commits}{Environment.NewLine}" +
                    $"simulator_dispatch={fixture.SimulatorMetrics.CallbackDispatchSuccess}{Environment.NewLine}" +
                    $"simulator_consumed_batches={fixture.SimulatorMetrics.Consumed}{Environment.NewLine}" +
                    $"simulator_consumed_records={fixture.SimulatorMetrics.ConsumedRecords}{Environment.NewLine}" +
                    $"simulator_persist_batches={fixture.SimulatorMetrics.PersistBatches}{Environment.NewLine}" +
                    $"simulator_persist_records={fixture.SimulatorMetrics.PersistRecords}{Environment.NewLine}" +
                    $"outbound_result_flushes={fixture.Metrics.OutboundResultFlushes}{Environment.NewLine}" +
                    $"outbound_result_records={fixture.Metrics.OutboundResultRecords}{Environment.NewLine}" +
                    $"outbound_membership_flushes={fixture.Metrics.OutboundMembershipFlushes}{Environment.NewLine}" +
                    $"outbound_membership_records={fixture.Metrics.OutboundMembershipRecords}{Environment.NewLine}" +
                    $"producer_inflight={Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_INFLIGHT") ?? "8192"}{Environment.NewLine}" +
                    $"bloom_bytes={bloomBytes}{Environment.NewLine}" +
                    $"bloom_false_positives={fixture.Metrics.BloomFalsePositives}{Environment.NewLine}" +
                    $"cpu_ms={(process.TotalProcessorTime - cpuBefore).TotalMilliseconds:F1}{Environment.NewLine}" +
                $"working_set={process.WorkingSet64}{Environment.NewLine}" +
                $"working_set_delta={process.WorkingSet64 - memoryBefore}{Environment.NewLine}" +
                $"gc_heap={GC.GetTotalMemory(false)}{Environment.NewLine}" +
                $"gc_committed={GC.GetGCMemoryInfo().TotalCommittedBytes}{Environment.NewLine}" +
                $"gc_pause_ms={GC.GetTotalPauseDuration().TotalMilliseconds:F1}{Environment.NewLine}" +
                $"gc_gen0={GC.CollectionCount(0)}{Environment.NewLine}" +
                $"gc_gen1={GC.CollectionCount(1)}{Environment.NewLine}" +
                $"gc_gen2={GC.CollectionCount(2)}{Environment.NewLine}" +
                $"identity_count={fixture.Allocator.Identities.Count}{Environment.NewLine}" +
                $"identity_estimated_bytes={fixture.Allocator.Identities.EstimatedBytes}{Environment.NewLine}" +
                $"membership_database_bytes={fixture.Allocator.Identities.DatabaseBytes}{Environment.NewLine}" +
                    $"bloom_complete={fixture.Allocator.Identities.BloomComplete}{Environment.NewLine}" +
                    $"bloom_bytes={fixture.Allocator.Identities.Bloom.MemoryBytes}{Environment.NewLine}" +
                    $"bloom_positives={fixture.Metrics.BloomPositives}{Environment.NewLine}" +
                    $"bloom_negatives={fixture.Metrics.BloomNegatives}{Environment.NewLine}" +
                    $"bloom_false_positives={fixture.Metrics.BloomFalsePositives}{Environment.NewLine}" +
                    $"sqlite_lookups={fixture.Metrics.SqliteLookups}{Environment.NewLine}" +
                    $"duplicate_hits={fixture.Metrics.DuplicateHits}{Environment.NewLine}" +
                    $"fresh_allocations={fixture.Metrics.FreshAllocations}{Environment.NewLine}" +
                    $"membership_cleanup_rows={fixture.Metrics.MembershipCleanupRows}{Environment.NewLine}" +
                    $"bloom_rebuild_success={fixture.Metrics.BloomRebuildSuccess}{Environment.NewLine}" +
                    $"simulator_memberships={fixture.SimulatorStore.MembershipCount}{Environment.NewLine}" +
                $"avg_input_queue_ms={AverageMs(fixture.Metrics.InputQueueWaitTicks, fixture.Metrics.InputQueueSamples):F3}{Environment.NewLine}" +
                $"avg_allocate_ms={AverageMs(fixture.Metrics.AllocateTicks, fixture.Metrics.StageSamples):F3}{Environment.NewLine}" +
                $"avg_publish_wait_ms={AverageMs(fixture.Metrics.PublishWaitTicks, fixture.Metrics.PublishWaitSamples):F3}{Environment.NewLine}" +
                $"avg_callback_queue_ms={AverageMs(fixture.Metrics.CallbackQueueWaitTicks, fixture.Metrics.CallbackQueueSamples):F3}{Environment.NewLine}" +
                $"avg_callback_apply_ms={AverageMs(fixture.Metrics.CallbackApplyTicks, fixture.Metrics.CallbacksApplied):F3}{Environment.NewLine}" +
                $"avg_reservation_ms={AverageMs(fixture.Metrics.ReservationTicks, fixture.Metrics.Reservations):F3}{Environment.NewLine}" +
                $"avg_simulator_commit_wait_ms={AverageMs(fixture.SimulatorMetrics.CommitWaitTicks, fixture.SimulatorMetrics.CommitWaitSamples):F3}{Environment.NewLine}" +
                $"avg_simulator_persist_ms={AverageMs(fixture.SimulatorMetrics.PersistTicks, fixture.SimulatorMetrics.PersistBatches):F3}{Environment.NewLine}" +
                $"avg_checkpoint_ms={AverageMs(fixture.Metrics.CheckpointTicks, fixture.Metrics.CheckpointDurationSamples):F3}{Environment.NewLine}" +
                $"avg_linger_wait_ms={AverageMs(fixture.Metrics.LingerWaitTicks, fixture.Metrics.LingerWaitSamples):F3}{Environment.NewLine}" +
                $"avg_membership_insert_ms={HistogramMeanMs(fixture.Metrics.MembershipInsertDuration.Snapshot()):F3}{Environment.NewLine}" +
                $"avg_membership_lookup_ms={HistogramMeanMs(fixture.Metrics.MembershipLookupDuration.Snapshot()):F3}{Environment.NewLine}" +
                $"avg_membership_confirm_ms={HistogramMeanMs(fixture.Metrics.MembershipConfirmDuration.Snapshot()):F3}{Environment.NewLine}" +
                $"membership_insert_commits={fixture.Allocator.Identities.InsertCommits}{Environment.NewLine}" +
                $"membership_insert_commit_requests={fixture.Allocator.Identities.InsertCommitRequests}{Environment.NewLine}" +
                $"avg_membership_insert_commit_requests={(fixture.Allocator.Identities.InsertCommits <= 0 ? 0 : (double)fixture.Allocator.Identities.InsertCommitRequests / fixture.Allocator.Identities.InsertCommits):F2}{Environment.NewLine}" +
                $"membership_confirm_commits={fixture.Allocator.Identities.ConfirmCommits}{Environment.NewLine}" +
                $"membership_confirm_commit_marks={fixture.Allocator.Identities.ConfirmCommitMarks}{Environment.NewLine}" +
                $"avg_membership_confirm_commit_marks={(fixture.Allocator.Identities.ConfirmCommits <= 0 ? 0 : (double)fixture.Allocator.Identities.ConfirmCommitMarks / fixture.Allocator.Identities.ConfirmCommits):F1}{Environment.NewLine}" +
                $"wal_checkpoint_busy={checkpoint.Busy}{Environment.NewLine}" +
                $"wal_checkpoint_log_pages={checkpoint.LogPages}{Environment.NewLine}" +
                $"wal_checkpointed_pages={checkpoint.CheckpointedPages}{Environment.NewLine}" +
                $"wal_checkpoint_ms={checkpointMs:F3}{Environment.NewLine}" +
                $"membership_wal_bytes={FileLength(fixture.Allocator.Identities.DatabasePath + "-wal")}{Environment.NewLine}" +
                $"membership_main_bytes={FileLength(fixture.Allocator.Identities.DatabasePath)}{Environment.NewLine}" +
                $"reused_allocations={fixture.Metrics.ReusedAllocations}{Environment.NewLine}" +
                $"outstanding_confirms={fixture.Runtime.OutstandingConfirms}{Environment.NewLine}" +
                $"gc_loh_bytes={GC.GetGCMemoryInfo().GenerationInfo[3].SizeAfterBytes}{Environment.NewLine}" +
                $"allocated_bytes={GC.GetTotalAllocatedBytes(false)}{Environment.NewLine}" +
                $"gc_heap_forced={GC.GetTotalMemory(true)}{Environment.NewLine}" +
                $"working_set_after_forced_gc={Process.GetCurrentProcess().WorkingSet64}{Environment.NewLine}" +
                $"gc_committed_after_forced={GC.GetGCMemoryInfo().TotalCommittedBytes}{Environment.NewLine}" +
                $"gc_loh_after_forced={GC.GetGCMemoryInfo().GenerationInfo[3].SizeAfterBytes}{Environment.NewLine}");
            }

            Assert.True(ops >= 8000, $"Completed operations/sec {ops:F1} is below 8000. See {reportPath}.");
        }

        /// <summary>
        /// Opt-in sweep of inflight, batch bytes, linger, partition count, checkpoint interval, and ordinary range size.
        /// Skips unless <c>VECTORNNTP_NUMBERING_BENCH=1</c>. Writes a local report; it does not assert a throughput floor.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task Benchmark_ExploresIndependentCompletePathSweeps()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH"), "1", StringComparison.Ordinal))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_BENCH=1 to run the sustained numbering benchmark.");
            }

            var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
            Directory.CreateDirectory(reportDirectory);
            var lines = new List<string>();
            foreach (var inflight in new[] { 2048, 4096, 8192 })
            {
                Environment.SetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_INFLIGHT", inflight.ToString());
                await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64);
                var run = await RunProducerAsync(fixture, 3, 524_288, collectLatencies: false);
                var runOps = run.Completed / Math.Max(run.ElapsedSeconds, 0.001);
                lines.Add($"sweep_inflight={inflight} ops_per_sec={runOps:F1} completed={run.Completed}");
            }

            Environment.SetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_INFLIGHT", "2048");
            foreach (var maxBytes in new[] { 131_072, 262_144, 524_288, 1_048_576 })
            {
                await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64);
                var run = await RunProducerAsync(fixture, 3, maxBytes, collectLatencies: false);
                var runOps = run.Completed / Math.Max(run.ElapsedSeconds, 0.001);
                lines.Add($"sweep_bytes={maxBytes} ops_per_sec={runOps:F1} completed={run.Completed}");
            }

            foreach (var lingerMs in new[] { 0, 1, 2, 5, 10 })
            {
                await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64, batchLingerMs: lingerMs);
                var run = await RunProducerAsync(fixture, 3, 524_288, collectLatencies: false);
                var runOps = run.Completed / Math.Max(run.ElapsedSeconds, 0.001);
                lines.Add($"linger_ms={lingerMs} ops_per_sec={runOps:F1} completed={run.Completed}");
            }

            foreach (var partitions in new[] { 64, 256 })
            {
                await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64, allocatorPartitionCount: partitions);
                var run = await RunProducerAsync(fixture, 3, 524_288, collectLatencies: false);
                var runOps = run.Completed / Math.Max(run.ElapsedSeconds, 0.001);
                lines.Add($"partitions={partitions} ops_per_sec={runOps:F1} completed={run.Completed}");
            }

            foreach (var checkpointMs in new[] { 250, 1000, 5000 })
            {
                await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64, checkpointIntervalMs: checkpointMs);
                var run = await RunProducerAsync(fixture, 3, 524_288, collectLatencies: false);
                var runOps = run.Completed / Math.Max(run.ElapsedSeconds, 0.001);
                lines.Add($"checkpoint_ms={checkpointMs} ops_per_sec={runOps:F1} completed={run.Completed} checkpoints={fixture.Metrics.Checkpoints}");
            }

            foreach (var rangeSize in new ulong[] { 10_000, 50_000 })
            {
                await using var fixture = await LiveNumberingFixture.StartAsync(prefetch: 256, confirmWindow: 64, rangeSizeOrdinary: rangeSize);
                var run = await RunProducerAsync(fixture, 3, 524_288, collectLatencies: false);
                var runOps = run.Completed / Math.Max(run.ElapsedSeconds, 0.001);
                lines.Add($"range_ordinary={rangeSize} ops_per_sec={runOps:F1} completed={run.Completed} reservations={fixture.Metrics.Reservations}");
            }

            Environment.SetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_INFLIGHT", "2048");
            await File.WriteAllLinesAsync(Path.Combine(reportDirectory, "end-to-end-sweeps.txt"), lines);
        }

        /// <summary>Publishes NMIB batches and drains until callbacks catch published work or a 60-second drain timeout.</summary>
        /// <param name="fixture">Live numbering fixture.</param>
        /// <param name="durationSeconds">Publish window in seconds.</param>
        /// <param name="maxBatchBytes">Maximum NMIB body bytes per publish.</param>
        /// <param name="collectLatencies"><see langword="true"/> to record per-article completion latency.</param>
        /// <param name="sequenceBase">Producer sequence already used on this fixture. Measurement continues after warmup.</param>
        /// <returns>Publish counts, elapsed time, and optional latencies.</returns>
        private static async Task<ProducerRun> RunProducerAsync(
            LiveNumberingFixture fixture,
            int durationSeconds,
            int maxBatchBytes,
            bool collectLatencies,
            int sequenceBase = 0)
        {
            var latencies = collectLatencies ? new List<double>(65_536) : [];
            var started = Stopwatch.StartNew();
            var published = 0;
            var completedAtStart = fixture.Metrics.OperationsCompleted;
            var publisher = fixture.CreatePublisher();
            await using (publisher.Connection)
            await using (publisher.Channel)
            {
                var inflight = new Queue<(int Id, long Stamp)>();
                var producerInflight = int.TryParse(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH_INFLIGHT"), out var parsedInflight)
                    ? Math.Max(256, parsedInflight)
                    : 8_192;
                var batch = new List<NmibRecord>();
                var batchBytes = NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength;
                while (started.Elapsed < TimeSpan.FromSeconds(durationSeconds) || inflight.Count > 0 || batch.Count > 0)
                {
                    while (started.Elapsed < TimeSpan.FromSeconds(durationSeconds) && inflight.Count < producerInflight)
                    {
                        var seq = (ulong)sequenceBase + (ulong)published + 1;
                        var payload = NumberingTestSupport.EncodeOverview($"<bench{published}-{started.ElapsedTicks}@example.test>", seq, fixture.GroupName);
                        var record = new NmibRecord
                        {
                            ProducerId = 1,
                            ProducerSeq = seq,
                            ReplyKey = Encoding.ASCII.GetBytes(fixture.ReplyKey),
                            OverviewPayload = payload,
                        };
                        var recordBytes = 4 + 8 + 8 + 2 + record.ReplyKey.Length + 4 + payload.Length;
                        if (batch.Count > 0 && (batchBytes + recordBytes > maxBatchBytes || batch.Count >= 2048))
                        {
                            break;
                        }

                        batch.Add(record);
                        batchBytes += recordBytes;
                        inflight.Enqueue((published, Stopwatch.GetTimestamp()));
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
                        await publisher.Channel.BasicPublishAsync(NumberingTopology.Exchange, NumberingTopology.InputQueue, false, properties, body);
                        batch.Clear();
                        batchBytes = NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength;
                    }

                    var completed = (int)(fixture.Metrics.OperationsCompleted - completedAtStart);
                    while (inflight.Count > 0 && inflight.Peek().Id < completed)
                    {
                        var item = inflight.Dequeue();
                        if (collectLatencies)
                        {
                            latencies.Add(Stopwatch.GetElapsedTime(item.Stamp).TotalMilliseconds);
                        }
                    }

                    if (started.Elapsed >= TimeSpan.FromSeconds(durationSeconds)
                        && fixture.Metrics.OperationsCompleted >= completedAtStart + published
                        && batch.Count == 0)
                    {
                        break;
                    }

                    if (started.Elapsed >= TimeSpan.FromSeconds(durationSeconds + 60))
                    {
                        throw new TimeoutException(
                            "Numbering benchmark drain exceeded 60 seconds." +
                            $" published={published}" +
                            $" completed={fixture.Metrics.OperationsCompleted - completedAtStart}" +
                            $" callbacks_confirmed={fixture.Metrics.CallbacksConfirmed}" +
                            $" callbacks_applied={fixture.Metrics.CallbacksApplied}" +
                            $" callback_nacks={fixture.Metrics.CallbackNacks}" +
                            $" input_nacks={fixture.Metrics.InputNacks}" +
                            $" incomplete={fixture.Allocator.Identities.CountIncompleteArticles()}" +
                            $" unsettled={fixture.Metrics.OperationsUnsettled}" +
                            $" inflight={fixture.Metrics.OperationsInflight}" +
                            $" callback_backlog={fixture.Metrics.CallbackBacklog}.");
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(1));
                }
            }

            started.Stop();
            return new ProducerRun(
                published,
                fixture.Metrics.OperationsCompleted - completedAtStart,
                started.ElapsedMilliseconds,
                started.Elapsed.TotalSeconds,
                latencies);
        }

        /// <summary>Writes five-second workload samples for sustained-load review.</summary>
        /// <param name="fixture">Live numbering fixture under measurement.</param>
        /// <param name="path">CSV destination under <c>.artifacts/numbering-bench</c>.</param>
        /// <param name="cancellationToken">Cancelled when the measurement window ends.</param>
        private static async Task RecordBenchIntervalsAsync(
            LiveNumberingFixture fixture,
            string path,
            CancellationToken cancellationToken)
        {
            var started = Stopwatch.StartNew();
            var process = Process.GetCurrentProcess();
            var previousCpu = process.TotalProcessorTime;
            var previousCompleted = fixture.Metrics.OperationsCompleted;
            var previousReceived = fixture.Metrics.OperationsReceived;
            var previousAllocated = fixture.Metrics.AllocationRequests;
            var previousInserts = fixture.Metrics.MembershipInserts;
            var previousPublished = fixture.Metrics.PublicationSuccess;
            var previousConfirmed = fixture.Metrics.CallbacksConfirmed;
            var previousFailed = fixture.Metrics.OperationsFailed;
            var previousRejected = fixture.Metrics.OperationsRejected;
            await using var writer = new StreamWriter(path, append: false);
            var previousBloomPositives = fixture.Metrics.BloomPositives;
            var previousBloomNegatives = fixture.Metrics.BloomNegatives;
            var previousBloomFalsePositives = fixture.Metrics.BloomFalsePositives;
            var previousSqliteLookups = fixture.Metrics.SqliteLookups;
            var previousBloomRebuilds = fixture.Metrics.BloomRebuildSuccess;
            var previousAllocate = fixture.Metrics.AllocateDuration.Snapshot();
            var previousInsertDuration = fixture.Metrics.MembershipInsertDuration.Snapshot();
            var previousLookupDuration = fixture.Metrics.MembershipLookupDuration.Snapshot();
            var previousCallbackDuration = fixture.Metrics.CallbackApplyDuration.Snapshot();
            var previousConfirmDuration = fixture.Metrics.MembershipConfirmDuration.Snapshot();
            var previousPause = GC.GetTotalPauseDuration();
            var previousGen0 = GC.CollectionCount(0);
            var previousGen1 = GC.CollectionCount(1);
            var previousGen2 = GC.CollectionCount(2);
            var previousTimestamp = Stopwatch.GetTimestamp();
            await writer.WriteLineAsync(
                "elapsed_s,interval_s,completed_ops_s,received_ops_s,allocation_ops_s,membership_inserts_s,publication_ops_s,callback_confirm_s,failed_ops_s,rejected_ops_s,input_queue,callback_backlog,outstanding_confirms,inflight,unsettled,working_set,gc_heap,cpu_ms,membership_db,membership_wal,allocator_db,allocator_wal,disk_free,op_p50_s,op_p95_s,op_p99_s,identity_count,bloom_bytes,bloom_positives,bloom_negatives,bloom_false_positives,sqlite_lookups,bloom_rebuild_success,bloom_complete,allocate_mean_ms,insert_mean_ms,lookup_mean_ms,callback_mean_ms,confirm_mean_ms,gc_pause_ms,gc_gen0,gc_gen1,gc_gen2,threadpool_threads,threadpool_pending,membership_main,wal_checkpoint_busy,wal_checkpoint_log_pages,wal_checkpointed_pages,wal_checkpoint_ms");
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(5));
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                process.Refresh();
                var timestamp = Stopwatch.GetTimestamp();
                var intervalSeconds = (timestamp - previousTimestamp) / (double)Stopwatch.Frequency;
                if (intervalSeconds <= 0)
                {
                    intervalSeconds = 0.001;
                }

                var cpu = process.TotalProcessorTime;
                var completed = fixture.Metrics.OperationsCompleted;
                var received = fixture.Metrics.OperationsReceived;
                var allocated = fixture.Metrics.AllocationRequests;
                var inserts = fixture.Metrics.MembershipInserts;
                var published = fixture.Metrics.PublicationSuccess;
                var confirmed = fixture.Metrics.CallbacksConfirmed;
                var failed = fixture.Metrics.OperationsFailed;
                var rejected = fixture.Metrics.OperationsRejected;
                var membershipPath = fixture.Allocator.Identities.DatabasePath;
                var directory = Path.GetDirectoryName(membershipPath) ?? string.Empty;
                var allocatorPath = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
                var root = Path.GetPathRoot(Path.GetFullPath(directory));
                var diskFree = string.IsNullOrEmpty(root) ? 0 : new DriveInfo(root).AvailableFreeSpace;
                var duration = fixture.Metrics.OperationDuration.Snapshot();
                var allocate = fixture.Metrics.AllocateDuration.Snapshot();
                var insertDuration = fixture.Metrics.MembershipInsertDuration.Snapshot();
                var lookupDuration = fixture.Metrics.MembershipLookupDuration.Snapshot();
                var callbackDuration = fixture.Metrics.CallbackApplyDuration.Snapshot();
                var confirmDuration = fixture.Metrics.MembershipConfirmDuration.Snapshot();
                var pause = GC.GetTotalPauseDuration();
                var gen0 = GC.CollectionCount(0);
                var gen1 = GC.CollectionCount(1);
                var gen2 = GC.CollectionCount(2);
                var checkpointStart = Stopwatch.GetTimestamp();
                var checkpoint = fixture.Allocator.Identities.CheckpointPassive();
                var checkpointMs = Stopwatch.GetElapsedTime(checkpointStart).TotalMilliseconds;
                await writer.WriteLineAsync(
                    string.Create(
                        System.Globalization.CultureInfo.InvariantCulture,
                        $"{started.Elapsed.TotalSeconds:F1},{intervalSeconds:F3},{(completed - previousCompleted) / intervalSeconds:F1},{(received - previousReceived) / intervalSeconds:F1},{(allocated - previousAllocated) / intervalSeconds:F1},{(inserts - previousInserts) / intervalSeconds:F1},{(published - previousPublished) / intervalSeconds:F1},{(confirmed - previousConfirmed) / intervalSeconds:F1},{(failed - previousFailed) / intervalSeconds:F1},{(rejected - previousRejected) / intervalSeconds:F1},{fixture.Runtime.InputQueueDepth},{fixture.Metrics.CallbackBacklog},{fixture.Runtime.OutstandingConfirms},{fixture.Metrics.OperationsInflight},{fixture.Metrics.OperationsUnsettled},{process.WorkingSet64},{GC.GetTotalMemory(false)},{(cpu - previousCpu).TotalMilliseconds:F1},{FileLength(membershipPath) + FileLength(membershipPath + "-wal") + FileLength(membershipPath + "-shm")},{FileLength(membershipPath + "-wal")},{FileLength(allocatorPath) + FileLength(allocatorPath + "-wal") + FileLength(allocatorPath + "-shm")},{FileLength(allocatorPath + "-wal")},{diskFree},{duration.EstimateQuantile(0.50):F4},{duration.EstimateQuantile(0.95):F4},{duration.EstimateQuantile(0.99):F4},{fixture.Allocator.Identities.Count},{fixture.Allocator.Identities.Bloom.MemoryBytes},{fixture.Metrics.BloomPositives - previousBloomPositives},{fixture.Metrics.BloomNegatives - previousBloomNegatives},{fixture.Metrics.BloomFalsePositives - previousBloomFalsePositives},{fixture.Metrics.SqliteLookups - previousSqliteLookups},{fixture.Metrics.BloomRebuildSuccess - previousBloomRebuilds},{(fixture.Allocator.Identities.BloomComplete ? 1 : 0)},{IntervalMeanMs(allocate, previousAllocate):F3},{IntervalMeanMs(insertDuration, previousInsertDuration):F3},{IntervalMeanMs(lookupDuration, previousLookupDuration):F3},{IntervalMeanMs(callbackDuration, previousCallbackDuration):F3},{IntervalMeanMs(confirmDuration, previousConfirmDuration):F3},{(pause - previousPause).TotalMilliseconds:F1},{gen0 - previousGen0},{gen1 - previousGen1},{gen2 - previousGen2},{ThreadPool.ThreadCount},{ThreadPool.PendingWorkItemCount},{FileLength(membershipPath)},{checkpoint.Busy},{checkpoint.LogPages},{checkpoint.CheckpointedPages},{checkpointMs:F3}"));
                await writer.FlushAsync(cancellationToken).ConfigureAwait(false);
                previousTimestamp = timestamp;
                previousCpu = cpu;
                previousCompleted = completed;
                previousReceived = received;
                previousAllocated = allocated;
                previousInserts = inserts;
                previousPublished = published;
                previousConfirmed = confirmed;
                previousFailed = failed;
                previousRejected = rejected;
                previousBloomPositives = fixture.Metrics.BloomPositives;
                previousBloomNegatives = fixture.Metrics.BloomNegatives;
                previousBloomFalsePositives = fixture.Metrics.BloomFalsePositives;
                previousSqliteLookups = fixture.Metrics.SqliteLookups;
                previousBloomRebuilds = fixture.Metrics.BloomRebuildSuccess;
                previousAllocate = allocate;
                previousInsertDuration = insertDuration;
                previousLookupDuration = lookupDuration;
                previousCallbackDuration = callbackDuration;
                previousConfirmDuration = confirmDuration;
                previousPause = pause;
                previousGen0 = gen0;
                previousGen1 = gen1;
                previousGen2 = gen2;
            }
        }

        /// <summary>Computes the mean duration of observations added since <paramref name="previous"/>.</summary>
        /// <param name="current">Histogram snapshot at the end of the interval.</param>
        /// <param name="previous">Histogram snapshot at the start of the interval.</param>
        /// <returns>Mean duration in milliseconds, or 0 when the interval recorded no observations.</returns>
        private static double IntervalMeanMs(
            NumberingDurationHistogramSnapshot current,
            NumberingDurationHistogramSnapshot previous)
        {
            var count = current.Count - previous.Count;
            return count <= 0 ? 0 : (current.SumSeconds - previous.SumSeconds) * 1000.0 / count;
        }

        /// <summary>Computes the mean duration of every observation in <paramref name="snapshot"/>.</summary>
        /// <param name="snapshot">Histogram snapshot.</param>
        /// <returns>Mean duration in milliseconds, or 0 when the histogram is empty.</returns>
        private static double HistogramMeanMs(NumberingDurationHistogramSnapshot snapshot) =>
            snapshot.Count <= 0 ? 0 : snapshot.SumSeconds * 1000.0 / snapshot.Count;

        /// <summary>Returns a file length, or 0 when the file is absent.</summary>
        private static long FileLength(string path) => File.Exists(path) ? new FileInfo(path).Length : 0;

        /// <summary>One producer measurement window.</summary>
        /// <param name="Published">NMIB records published.</param>
        /// <param name="Completed">Article operations completed during the window.</param>
        /// <param name="ElapsedMilliseconds">Elapsed milliseconds including drain.</param>
        /// <param name="ElapsedSeconds">Elapsed seconds used for ops/sec.</param>
        /// <param name="Latencies">Optional per-completion latencies in milliseconds.</param>
        private readonly record struct ProducerRun(
            int Published,
            long Completed,
            long ElapsedMilliseconds,
            double ElapsedSeconds,
            List<double> Latencies);

        /// <summary>Walks parents of the test output directory until <c>VectorNNTPD.slnx</c> is found.</summary>
        /// <returns>The repository root path.</returns>
        /// <exception cref="InvalidOperationException">The solution file was not found above the test output directory.</exception>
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

        /// <summary>Converts accumulated stopwatch ticks and sample count to average milliseconds.</summary>
        /// <param name="ticks">Accumulated stopwatch ticks.</param>
        /// <param name="samples">Sample count. Zero or negative returns 0.</param>
        /// <returns>Average milliseconds, or 0 when there are no samples.</returns>
        private static double AverageMs(long ticks, long samples) =>
            samples <= 0 ? 0 : ticks * 1000d / samples / Stopwatch.Frequency;

        /// <summary>Returns a nearest-rank percentile from a sorted latency list.</summary>
        /// <param name="values">Sorted latencies. An empty list returns 0.</param>
        /// <param name="percentile">Percentile in (0, 1].</param>
        /// <returns>The selected latency, or 0 when <paramref name="values"/> is empty.</returns>
        private static double Percentile(List<double> values, double percentile)
        {
            if (values.Count == 0)
            {
                return 0;
            }

            var index = Math.Clamp((int)Math.Ceiling(percentile * values.Count) - 1, 0, values.Count - 1);
            return values[index];
        }

        /// <summary>Starts a runtime, allocates one overview through the allocator, then stops the runtime.</summary>
        /// <param name="catalogue">Open catalogue that already holds the data directory lock.</param>
        /// <param name="rabbit">Started RabbitMQ service.</param>
        /// <param name="options">Numbering options for this data directory.</param>
        /// <param name="directory">Data directory containing SQLite and checkpoints.</param>
        /// <param name="groupName">Test group name.</param>
        /// <param name="messageId">ASCII Message-ID to allocate.</param>
        /// <param name="producerSeq">Producer sequence for this article. Distinct articles need distinct sequences while the previous remainder is incomplete.</param>
        /// <returns>The allocated article number.</returns>
        private static async Task<ulong> AllocateOneAsync(
            NumberingCatalogue catalogue,
            RabbitMqService rabbit,
            NumberingOptions options,
            string directory,
            string groupName,
            string messageId,
            ulong producerSeq)
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, options.IdentityRetention, bloomMemoryBytes: options.BloomFilterMemoryBytes);
            var allocator = new NumberingAllocator(catalogue, options, TimeProvider.System, identities);
            var checkpoints = new NumberingCheckpointStore(directory, options.CheckpointPartitionCount);
            var runtime = new NumberingRuntime(
                Options.Create(options),
                rabbit,
                catalogue,
                allocator,
                checkpoints,
                new NumberingCallbackApplier(allocator, identities),
                identities,
                new NumberingMetrics(),
                NullLogger<NumberingRuntime>.Instance);
            await runtime.StartAsync(CancellationToken.None);
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, messageId, producerSeq, groupName);
                Assert.False(batch.Rejected);
                Assert.False(batch.Unsettled);
                Assert.NotEmpty(batch.Allocations);
                return batch.Allocations[0].ArticleNumber;
            }
            finally
            {
                await runtime.StopAsync(CancellationToken.None);
            }
        }

        /// <summary>
        /// Builds numbering options with the operational 5,000 ms confirm timeout and tombstone limit 256.
        /// </summary>
        /// <param name="directory">Checkpoint data directory.</param>
        /// <param name="prefetch">Consumer prefetch.</param>
        /// <param name="confirmWindow">Publisher confirm window.</param>
        /// <param name="batchLingerMs">Outbound linger in milliseconds.</param>
        /// <param name="allocatorPartitionCount">Allocator and checkpoint partition count.</param>
        /// <param name="rangeSizeOrdinary">Ordinary reservation size.</param>
        /// <param name="checkpointIntervalMs">Checkpoint interval in milliseconds.</param>
        /// <param name="identityRetention">Optional identity retention. Defaults to 24 hours.</param>
        /// <param name="bloomFilterMemoryBytes">Bloom memory budget. Live fixtures default to 8 MiB.</param>
        /// <returns>Numbering options for the live fixture.</returns>
        internal static NumberingOptions CreateNumberingOptions(
            string directory,
            ushort prefetch = 64,
            int confirmWindow = 64,
            int batchLingerMs = 2,
            int allocatorPartitionCount = 256,
            ulong rangeSizeOrdinary = 10_000,
            int checkpointIntervalMs = 1000,
            TimeSpan? identityRetention = null,
            long bloomFilterMemoryBytes = 8L * 1024 * 1024) =>
            new()
            {
                DataDirectory = directory,
                PublishConfirmTimeout = TimeSpan.FromMilliseconds(5000),
                PublicationTombstoneLimit = 256,
                MaxNmibBodyBytes = 2_097_152,
                MaxNmobBodyBytes = 2_097_152,
                MaxNmcbBodyBytes = 2_097_152,
                LeaseSeconds = 30,
                Prefetch = prefetch,
                PublishConfirmWindow = confirmWindow,
                MaxInFlight = Math.Max(1024, (int)prefetch),
                CheckpointIntervalMs = checkpointIntervalMs,
                AllocatorPartitionCount = allocatorPartitionCount,
                CheckpointPartitionCount = allocatorPartitionCount,
                IdentityRetention = identityRetention ?? TimeSpan.Zero,
                BloomFilterMemoryBytes = bloomFilterMemoryBytes,
                BloomFilterFalsePositiveRate = 0.01,
                MembershipCleanupBatchSize = 10_000,
                RangeSizeOrdinary = rangeSizeOrdinary,
                RangeSizeModerate = 25_000,
                RangeSizeBusy = 50_000,
                RangeSizeVeryBusy = 100_000,
                BatchLingerMs = batchLingerMs,
            };

        /// <summary>
        /// Builds simulator options with the operational 5,000 ms confirm timeout and tombstone limit 256.
        /// </summary>
        /// <param name="directory">Simulator data directory.</param>
        /// <param name="batchLingerMs">Callback linger in milliseconds.</param>
        /// <returns>Simulator options for the live fixture.</returns>
        internal static SimulatorOptions CreateSimulatorOptions(string directory, int batchLingerMs = 2) =>
            new()
            {
                DataDirectory = directory,
                PublishConfirmTimeout = TimeSpan.FromMilliseconds(5000),
                PublicationTombstoneLimit = 256,
                MaxNmobBodyBytes = 2_097_152,
                MaxNmcbBodyBytes = 2_097_152,
                Prefetch = 256,
                MaxConcurrentProcessing = 64,
                BatchLingerMs = batchLingerMs,
                MaxBatchRecords = 2048,
            };

        /// <summary>Starts a RabbitMQ service against the resolved live endpoints.</summary>
        /// <param name="endpoints">Live broker endpoints. Password is not logged.</param>
        /// <returns>The started service. The caller owns stop and dispose.</returns>
        internal static async Task<RabbitMqService> StartRabbitMqAsync(NumberingLiveEndpoints endpoints)
        {
            var service = new RabbitMqService(
                new RabbitMqClientConnectionFactory(NullLogger<RabbitMqClientConnectionFactory>.Instance),
                Options.Create(endpoints.CreateRabbitMqOptions()),
                new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.NumberingService.Tests"),
                NullLogger<RabbitMqService>.Instance);
            await service.StartAsync(CancellationToken.None);
            return service;
        }

        /// <summary>
        /// Purges leftover <c>numbering.input</c> deliveries so a live fixture does not inherit
        /// NMIB batches whose producer reply queues have already been removed.
        /// </summary>
        /// <param name="endpoints">Live broker endpoints. Password is not logged.</param>
        internal static async Task PurgeNumberingInputAsync(NumberingLiveEndpoints endpoints)
        {
            var factory = new ConnectionFactory
            {
                HostName = endpoints.RabbitHost,
                Port = endpoints.RabbitPort,
                UserName = endpoints.Username,
                Password = endpoints.Password,
                VirtualHost = endpoints.VirtualHost,
            };
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            try
            {
                await channel.QueuePurgeAsync(NumberingTopology.InputQueue);
            }
            catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
            {
                // Topology may not exist yet on a fresh broker. NumberingService declares it at startup.
            }
        }

        /// <summary>Purges one queue when it already exists. Missing topology is ignored.</summary>
        /// <param name="endpoints">Live broker endpoints. Password is not logged.</param>
        /// <param name="queue">Queue name to purge.</param>
        internal static async Task PurgeQueueIfPresentAsync(NumberingLiveEndpoints endpoints, string queue)
        {
            var factory = new ConnectionFactory
            {
                HostName = endpoints.RabbitHost,
                Port = endpoints.RabbitPort,
                UserName = endpoints.Username,
                Password = endpoints.Password,
                VirtualHost = endpoints.VirtualHost,
            };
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

    }

    /// <summary>
    /// Live MySQL, RabbitMQ, allocator runtime, and optional OverviewDB simulator for one generated test group.
    /// Dispose stops services, deletes the test group, and expires the numbering owner lease.
    /// </summary>
    internal sealed class LiveNumberingFixture : IAsyncDisposable
    {
        /// <summary>Temporary checkpoint and simulator directory owned by this fixture.</summary>
        private readonly string _directory;

        /// <summary>Started NntpDB service used by the numbering runtime.</summary>
        private readonly NntpDbService _database;

        /// <summary>Numbering-runtime RabbitMQ service.</summary>
        private readonly RabbitMqService _rabbit;

        /// <summary>Simulator RabbitMQ service. Null until the simulator starts.</summary>
        private RabbitMqService? _simulatorRabbit;

        /// <summary>Producer-owned exclusive reply queue and its declaring connection.</summary>
        private readonly NumberingProducerReplyQueue _replyQueue;

        /// <summary>Producer connection used to publish NMIB batches.</summary>
        private IConnection? _publishConnection;

        /// <summary>Producer channel used to publish NMIB batches.</summary>
        private IChannel? _publishChannel;

        /// <summary>Captures started services for one live group. Callers use <see cref="StartAsync"/>.</summary>
        /// <param name="endpoints">Resolved live endpoints.</param>
        /// <param name="groupName">Generated test group name.</param>
        /// <param name="replyQueue">Producer-owned exclusive reply queue.</param>
        /// <param name="directory">Temporary fixture data directory.</param>
        /// <param name="database">Started NntpDB service.</param>
        /// <param name="rabbit">Started numbering RabbitMQ service.</param>
        /// <param name="simulatorRabbit">Started simulator RabbitMQ service, or <see langword="null"/>.</param>
        /// <param name="catalogue">Hybrid catalogue owned by this fixture.</param>
        /// <param name="allocator">Numbering allocator.</param>
        /// <param name="simulatorStore">Simulator durable store.</param>
        /// <param name="runtime">Started numbering runtime.</param>
        /// <param name="simulator">Started simulator, or <see langword="null"/>.</param>
        /// <param name="metrics">Numbering metrics.</param>
        /// <param name="simulatorMetrics">Simulator metrics.</param>
        private LiveNumberingFixture(
            NumberingLiveEndpoints endpoints,
            string groupName,
            NumberingProducerReplyQueue replyQueue,
            string directory,
            NntpDbService database,
            RabbitMqService rabbit,
            RabbitMqService? simulatorRabbit,
            NumberingCatalogue catalogue,
            NumberingAllocator allocator,
            SimulatorStore simulatorStore,
            NumberingRuntime runtime,
            OverviewDbSimulator? simulator,
            NumberingMetrics metrics,
            SimulatorMetrics simulatorMetrics)
        {
            Endpoints = endpoints;
            GroupName = groupName;
            _replyQueue = replyQueue;
            ReplyKey = replyQueue.ReplyKey;
            _directory = directory;
            _database = database;
            _rabbit = rabbit;
            _simulatorRabbit = simulatorRabbit;
            _catalogue = catalogue;
            Allocator = allocator;
            SimulatorStore = simulatorStore;
            Runtime = runtime;
            Simulator = simulator;
            Metrics = metrics;
            SimulatorMetrics = simulatorMetrics;
        }

        /// <summary>Resolved MySQL and RabbitMQ endpoints. Password is not logged.</summary>
        internal NumberingLiveEndpoints Endpoints { get; }

        /// <summary>Generated <c>vector.numbering.live.*</c> group inserted for this fixture.</summary>
        internal string GroupName { get; }

        /// <summary>Dedicated NMRB reply routing key and queue name.</summary>
        internal string ReplyKey { get; }

        /// <summary>Allocator used by the numbering runtime.</summary>
        internal NumberingAllocator Allocator { get; }

        /// <summary>Simulator durable store. Present even when the simulator is not started.</summary>
        internal SimulatorStore SimulatorStore { get; }

        /// <summary>Isolated temporary numbering data directory used by this fixture.</summary>
        internal string DataDirectory => _directory;

        /// <summary>Started numbering runtime.</summary>
        internal NumberingRuntime Runtime { get; }

        /// <summary>Hybrid catalogue owned by this fixture. Disposed with the fixture.</summary>
        private readonly NumberingCatalogue _catalogue;

        /// <summary>Started simulator, or <see langword="null"/> when started with <c>startSimulator: false</c>.</summary>
        internal OverviewDbSimulator? Simulator { get; private set; }

        /// <summary>Numbering metrics observed by the runtime.</summary>
        internal NumberingMetrics Metrics { get; }

        /// <summary>Simulator metrics observed by the optional simulator.</summary>
        internal SimulatorMetrics SimulatorMetrics { get; }

        /// <summary>
        /// Seeds MySQL, starts numbering, optionally starts the simulator, and binds a reply queue.
        /// </summary>
        /// <param name="startSimulator"><see langword="false"/> to delay simulator start until <see cref="StartSimulatorAsync"/>.</param>
        /// <param name="prefetch">Numbering consumer prefetch.</param>
        /// <param name="confirmWindow">Publisher confirm window.</param>
        /// <param name="batchLingerMs">Outbound linger in milliseconds.</param>
        /// <param name="allocatorPartitionCount">Allocator and checkpoint partition count.</param>
        /// <param name="rangeSizeOrdinary">Ordinary reservation size.</param>
        /// <param name="checkpointIntervalMs">Checkpoint interval in milliseconds.</param>
        /// <param name="identityRetention">Optional identity retention. Defaults to 24 hours.</param>
        /// <param name="bloomFilterMemoryBytes">Bloom memory budget. Defaults to the live-fixture 8 MiB filter.</param>
        /// <returns>A started fixture. The caller owns disposal.</returns>
        internal static async Task<LiveNumberingFixture> StartAsync(
            bool startSimulator = true,
            ushort prefetch = 64,
            int confirmWindow = 64,
            int batchLingerMs = 2,
            int allocatorPartitionCount = 256,
            ulong rangeSizeOrdinary = 10_000,
            int checkpointIntervalMs = 1000,
            TimeSpan? identityRetention = null,
            long bloomFilterMemoryBytes = 8L * 1024 * 1024)
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints() ?? throw new InvalidOperationException(NumberingLiveEnvironment.SkipReason);
            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingRabbitMqIntegrationTests.PurgeNumberingInputAsync(endpoints);
            await NumberingRabbitMqIntegrationTests.PurgeQueueIfPresentAsync(endpoints, NumberingTopology.DeadLetterQueue);
            await NumberingRabbitMqIntegrationTests.PurgeQueueIfPresentAsync(endpoints, NumberingTopology.CallbackQueue);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
            var directory = NumberingTestSupport.CreateTempDirectory();
            var database = await NumberingLiveMySql.StartDatabaseAsync(endpoints);
            var catalogue = new NumberingCatalogue(database, directory, TimeProvider.System);
            var rabbit = await NumberingRabbitMqIntegrationTests.StartRabbitMqAsync(endpoints);
            RabbitMqService? simulatorRabbit = null;
            var simulatorDirectory = Path.Combine(directory, "simulator");
            Directory.CreateDirectory(simulatorDirectory);
            var simulatorStore = new SimulatorStore(simulatorDirectory);
            var options = NumberingRabbitMqIntegrationTests.CreateNumberingOptions(
                directory,
                prefetch,
                confirmWindow,
                batchLingerMs,
                allocatorPartitionCount,
                rangeSizeOrdinary,
                checkpointIntervalMs,
                identityRetention,
                bloomFilterMemoryBytes);
            var metrics = new NumberingMetrics();
            var simulatorMetrics = new SimulatorMetrics();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, options.IdentityRetention, bloomMemoryBytes: options.BloomFilterMemoryBytes, metrics: metrics);
            var allocator = new NumberingAllocator(catalogue, options, TimeProvider.System, identities, metrics);
            var checkpoints = new NumberingCheckpointStore(directory, options.CheckpointPartitionCount);
            var runtime = new NumberingRuntime(
                Options.Create(options),
                rabbit,
                catalogue,
                allocator,
                checkpoints,
                new NumberingCallbackApplier(allocator, identities),
                identities,
                metrics,
                NullLogger<NumberingRuntime>.Instance);
            OverviewDbSimulator? simulator = null;
            if (startSimulator)
            {
                simulatorRabbit = await NumberingRabbitMqIntegrationTests.StartRabbitMqAsync(endpoints);
                simulator = new OverviewDbSimulator(
                    Options.Create(NumberingRabbitMqIntegrationTests.CreateSimulatorOptions(simulatorDirectory, batchLingerMs)),
                    simulatorRabbit,
                    simulatorStore,
                    simulatorMetrics,
                    NullLogger<OverviewDbSimulator>.Instance);
                await simulator.StartAsync(CancellationToken.None);
            }

            NumberingProducerReplyQueue? replyQueue = null;
            LiveNumberingFixture? fixture = null;
            try
            {
                await runtime.StartAsync(CancellationToken.None);
                replyQueue = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
                fixture = new LiveNumberingFixture(
                    endpoints,
                    groupName,
                    replyQueue,
                    directory,
                    database,
                    rabbit,
                    simulatorRabbit,
                    catalogue,
                    allocator,
                    simulatorStore,
                    runtime,
                    simulator,
                    metrics,
                    simulatorMetrics);
                return fixture;
            }
            catch
            {
                if (fixture is not null)
                {
                    await fixture.DisposeAsync();
                }
                else
                {
                    if (replyQueue is not null)
                    {
                        await replyQueue.DisposeAsync();
                    }

                    await runtime.StopAsync(CancellationToken.None);
                    if (simulator is not null)
                    {
                        await simulator.StopAsync(CancellationToken.None);
                        await simulator.DisposeAsync();
                    }

                    await rabbit.StopAsync(CancellationToken.None);
                    await rabbit.DisposeAsync();
                    if (simulatorRabbit is not null)
                    {
                        await simulatorRabbit.StopAsync(CancellationToken.None);
                        await simulatorRabbit.DisposeAsync();
                    }

                    simulatorStore.Dispose();
                    catalogue.Dispose();
                    await database.StopAsync(CancellationToken.None);
                    await database.DisposeAsync();
                    await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
                    try
                    {
                        Directory.Delete(directory, recursive: true);
                    }
                    catch (IOException)
                    {
                    }
                    catch (UnauthorizedAccessException)
                    {
                    }
                }

                throw;
            }
        }

        /// <summary>Starts the OverviewDB simulator against the existing store. Reuses the simulator broker session when present.</summary>
        internal async Task StartSimulatorAsync()
        {
            _simulatorRabbit ??= await NumberingRabbitMqIntegrationTests.StartRabbitMqAsync(Endpoints);
            Simulator = new OverviewDbSimulator(
                Options.Create(NumberingRabbitMqIntegrationTests.CreateSimulatorOptions(Path.Combine(_directory, "simulator"))),
                _simulatorRabbit,
                SimulatorStore,
                SimulatorMetrics,
                NullLogger<OverviewDbSimulator>.Instance);
            await Simulator.StartAsync(CancellationToken.None);
        }

        /// <summary>Stops and disposes the current simulator, then starts a new instance on the same store.</summary>
        internal async Task RestartSimulatorAsync()
        {
            if (Simulator is not null)
            {
                await Simulator.StopAsync(CancellationToken.None);
                await Simulator.DisposeAsync();
            }

            await StartSimulatorAsync();
        }

        /// <summary>Expires the SQLite owner lease so the next renewal fails closed.</summary>
        internal void ExpireOwnershipForTests() => _catalogue.ExpireOwnershipForTests();

        /// <summary>Aborts the numbering service broker connection so recovery can be observed.</summary>
        internal async Task AbortNumberingBrokerConnectionAsync()
        {
            Assert.True(_rabbit.TryGetCurrent(out var handle) && handle.IsCurrent, "Numbering RabbitMQ is not ready.");
            var wrapper = Assert.IsType<RabbitMqClientConnection>(handle.Connection);
            var field = typeof(RabbitMqClientConnection).GetField("_connection", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            var connection = Assert.IsAssignableFrom<IConnection>(field.GetValue(wrapper));
            await connection.AbortAsync();
        }

        /// <summary>Publishes one persistent NMIB and returns without waiting for NMRB.</summary>
        /// <param name="messageId">Article Message-ID.</param>
        /// <param name="producerSeq">Producer sequence used to match the NMRB reply.</param>
        internal async Task PublishWithoutWaitingAsync(string messageId, ulong producerSeq)
        {
            var publisher = CreatePublisher();
            await using (publisher.Connection)
            await using (publisher.Channel)
            {
                var body = NumberingTestSupport.EncodeNmib(ReplyKey, messageId, producerSeq, GroupName);
                var properties = new BasicProperties { DeliveryMode = DeliveryModes.Persistent, Persistent = true };
                await publisher.Channel.BasicPublishAsync(NumberingTopology.Exchange, NumberingTopology.InputQueue, false, properties, body);
            }
        }

        /// <summary>Publishes one NMIB and waits up to 20 seconds for the matching NMRB record.</summary>
        /// <param name="messageId">Article Message-ID.</param>
        /// <param name="producerSeq">Producer sequence used to match the NMRB reply.</param>
        /// <returns>The matching NMRB record.</returns>
        /// <exception cref="TimeoutException">No matching NMRB record arrived within 20 seconds.</exception>
        internal async Task<NmrbRecord> PublishAndWaitForResultAsync(string messageId, ulong producerSeq)
        {
            await PublishWithoutWaitingAsync(messageId, producerSeq);

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            while (DateTime.UtcNow < deadline)
            {
                var result = await _replyQueue.Channel.BasicGetAsync(ReplyKey, autoAck: true);
                if (result is not null)
                {
                    Assert.True(NmrbCodec.TryDecode(result.Body, 2_097_152, out var batch, out var error), error);
                    Assert.NotNull(batch);
                    var match = batch.Records.FirstOrDefault(record => record.ProducerSeq == producerSeq);
                    if (match is not null)
                    {
                        return match;
                    }
                }

                await Task.Delay(20);
            }

            throw new TimeoutException("NMRB result was not received.");
        }

        /// <summary>
        /// Opens a dedicated publisher connection. Blocks on connect. The fixture retains the last pair for disposal.
        /// </summary>
        /// <returns>The connection and channel. The caller may dispose them; <see cref="DisposeAsync"/> also disposes the retained pair.</returns>
        internal (IConnection Connection, IChannel Channel) CreatePublisher()
        {
            var factory = new ConnectionFactory
            {
                HostName = Endpoints.RabbitHost,
                Port = Endpoints.RabbitPort,
                UserName = Endpoints.Username,
                Password = Endpoints.Password,
                VirtualHost = Endpoints.VirtualHost,
            };
            var connection = factory.CreateConnectionAsync().GetAwaiter().GetResult();
            var channel = connection.CreateChannelAsync().GetAwaiter().GetResult();
            _publishConnection = connection;
            _publishChannel = channel;
            return (connection, channel);
        }

        /// <summary>
        /// Waits until the group has availability evidence and <c>AvailableHigh</c> at least <paramref name="minAvailable"/>.
        /// </summary>
        /// <param name="timeout">Maximum wait.</param>
        /// <param name="minAvailable">Minimum available high-water. Defaults to 1.</param>
        /// <returns><see langword="true"/> when the condition is met before <paramref name="timeout"/>; otherwise <see langword="false"/>.</returns>
        internal async Task<bool> WaitForConfirmedAsync(TimeSpan timeout, ulong minAvailable = 1)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                var group = Allocator.SnapshotGroups()
                    .FirstOrDefault(state => state.GroupOctets.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(GroupName)));
                if (group is not null && group.AvailabilityVersion > 0 && group.AvailableHigh >= minAvailable)
                {
                    return true;
                }

                await Task.Delay(50);
            }

            return false;
        }

        /// <summary>
        /// Stops runtime, simulator, and broker sessions, deletes the test group, expires the owner lease, and deletes the temp directory.
        /// Directory deletion failures are ignored.
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            await _replyQueue.DisposeAsync();

            if (_publishChannel is not null)
            {
                await _publishChannel.DisposeAsync();
            }

            if (_publishConnection is not null)
            {
                await _publishConnection.DisposeAsync();
            }

            await Runtime.StopAsync(CancellationToken.None);
            if (Simulator is not null)
            {
                await Simulator.StopAsync(CancellationToken.None);
                await Simulator.DisposeAsync();
            }

            await _rabbit.StopAsync(CancellationToken.None);
            await _rabbit.DisposeAsync();
            if (_simulatorRabbit is not null)
            {
                await _simulatorRabbit.StopAsync(CancellationToken.None);
                await _simulatorRabbit.DisposeAsync();
            }

            SimulatorStore.Dispose();
            _catalogue.Dispose();
            await _database.StopAsync(CancellationToken.None);
            await _database.DisposeAsync();
            await NumberingLiveMySql.DeleteTestGroupAsync(Endpoints.ConnectionString, GroupName);
            try
            {
                Directory.Delete(_directory, recursive: true);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }
}
