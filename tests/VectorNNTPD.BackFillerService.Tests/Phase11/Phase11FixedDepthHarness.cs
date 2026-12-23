using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using RabbitMQ.Client.Exceptions;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase11
{
    /// <summary>
    /// Fixed-depth Article Work overload controller: maintains a constant target of broker-outstanding
    /// RPC requests without inspecting BackFiller MaxSessions, consumer count, or prefetch.
    /// Measurement stops at the Article Work response (no CacheListener retrieval).
    /// </summary>
    public sealed class Phase11FixedDepthHarness
    {
        private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

        private readonly StressHarnessOptions _options;

        /// <summary>Captures harness options; connects only when <see cref="RunAsync"/> executes.</summary>
        public Phase11FixedDepthHarness(StressHarnessOptions options)
        {
            _options = options ?? throw new ArgumentNullException(nameof(options));
        }

        /// <summary>
        /// Runs a fixed-depth overload: fill to <paramref name="targetOutstanding"/>, refill on broker
        /// settlement only, then stop publishing and drain.
        /// </summary>
        public async Task<Phase11RunResult> RunAsync(
            string runName,
            string backbone,
            string messageIdFile,
            int targetOutstanding,
            TimeSpan sustainedDuration,
            TimeSpan drainTimeout,
            CancellationToken cancellationToken)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(runName);
            ArgumentException.ThrowIfNullOrWhiteSpace(backbone);
            ArgumentException.ThrowIfNullOrWhiteSpace(messageIdFile);
            ArgumentOutOfRangeException.ThrowIfLessThan(targetOutstanding, 1);

            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(_options, cancellationToken)
                .ConfigureAwait(false);

            var ids = await LoadAndShuffleAsync(messageIdFile, _options.Seed, cancellationToken)
                .ConfigureAwait(false);
            if (ids.Count == 0)
            {
                throw new InvalidOperationException($"Workload file '{messageIdFile}' contained no Message-IDs.");
            }

            var runId = Guid.NewGuid().ToString("D");
            Directory.CreateDirectory(_options.ReportDirectory);
            var seriesPath = Path.Join(_options.ReportDirectory, $"timeseries-{runName}-{runId}.csv");
            var accountingPath = Path.Join(_options.ReportDirectory, $"accounting-{runName}-{runId}.json");

            // Observation timeout is independent of capacity; long enough that most in-flight work
            // settles before the waiter times out, but timeouts still do not free slots.
            var workOptions = new StressHarnessOptions
            {
                RabbitMqHost = _options.RabbitMqHost,
                RabbitMqPort = _options.RabbitMqPort,
                RabbitMqVirtualHost = _options.RabbitMqVirtualHost,
                RabbitMqUsername = _options.RabbitMqUsername,
                RabbitMqPassword = _options.RabbitMqPassword,
                WorkReplyTimeout = TimeSpan.FromSeconds(120),
                ReplyQueueDisposeDrainTimeout = drainTimeout,
                ArticleTimeout = _options.ArticleTimeout,
                NewsLogDirectory = _options.NewsLogDirectory,
                WorkloadDirectory = _options.WorkloadDirectory,
                ReportDirectory = _options.ReportDirectory,
                ListenerHostOverride = _options.ListenerHostOverride,
                ListenerPortOverride = _options.ListenerPortOverride,
                Seed = _options.Seed,
                ArticlePreflightCount = 0,
                AbortOnTimeoutRate = 1.0,
                AbortOnFailureRate = 1.0,
                AbortAfterRequests = int.MaxValue,
            };

            var workClient = await ArticleWorkStressClient.ConnectAsync(workOptions, cancellationToken)
                .ConfigureAwait(false);
            workClient.StressRunId = runId;

            var queueName = ArticleWorkStressClient.ComposeProviderEntity(backbone);
            var counters = new Phase11Counters();
            var seenIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
            var replyLatenciesMs = new ConcurrentBag<long>();
            using var emergencyStop = new CancellationTokenSource();
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                emergencyStop.Token);

            var series = new ConcurrentQueue<Phase11Sample>();
            var bfPid = ResolveBackFillerPid();
            var cpuBaseline = SampleProcessCpu(bfPid);

            await File.WriteAllTextAsync(
                    seriesPath,
                    "utc,elapsedSec,phase,published,completed,success,notFound,other,observationTimeouts,lateReplies,"
                    + "brokerOutstanding,callerWaiting,timedOutUnresolved,targetOutstanding,"
                    + "ready,unacked,consumers,deliverRate,ackRate,"
                    + "bfWorkingSetMb,bfPrivateMb,bfCpuDeltaMs,bfThreads,uniqueMessageIds"
                    + Environment.NewLine,
                    cancellationToken)
                .ConfigureAwait(false);

            var disposeClient = true;
            try
            {
                using var feedCts = CancellationTokenSource.CreateLinkedTokenSource(linked.Token);
                feedCts.CancelAfter(sustainedDuration);

                var idIndex = 0L;
                using var fillGate = new SemaphoreSlim(targetOutstanding, targetOutstanding);
                var workers = new Task[targetOutstanding];
                var steadyStarted = Stopwatch.GetTimestamp();
                var phaseName = "fill";

                var sampler = Task.Run(
                    async () =>
                    {
                        var lastCpu = cpuBaseline;
                        while (!linked.IsCancellationRequested)
                        {
                            try
                            {
                                var snap = await StressQueuePreflight.FetchAsync(
                                        _options,
                                        queueName,
                                        CancellationToken.None)
                                    .ConfigureAwait(false);
                                var proc = SampleBackFiller(bfPid);
                                var cpuNow = SampleProcessCpu(bfPid);
                                var cpuDelta = cpuNow.HasValue && lastCpu.HasValue
                                    ? Math.Max(0, cpuNow.Value - lastCpu.Value)
                                    : 0;
                                if (cpuNow.HasValue)
                                {
                                    lastCpu = cpuNow;
                                }

                                var timedOutUnresolved = Math.Max(
                                    0,
                                    workClient.BrokerOutstandingCount - workClient.WaitingCount);
                                var sample = new Phase11Sample(
                                    DateTimeOffset.UtcNow,
                                    Stopwatch.GetElapsedTime(steadyStarted).TotalSeconds,
                                    Volatile.Read(ref phaseName),
                                    Interlocked.Read(ref counters.Published),
                                    Interlocked.Read(ref counters.Completed),
                                    Interlocked.Read(ref counters.Success),
                                    Interlocked.Read(ref counters.NotFound),
                                    Interlocked.Read(ref counters.Other),
                                    Interlocked.Read(ref counters.ObservationTimeouts),
                                    workClient.LateRepliesAfterTimeout,
                                    workClient.BrokerOutstandingCount,
                                    workClient.WaitingCount,
                                    timedOutUnresolved,
                                    targetOutstanding,
                                    snap.Ready,
                                    snap.Unacked,
                                    snap.Consumers,
                                    snap.DeliverRate,
                                    snap.AckRate,
                                    proc.WorkingSetMb,
                                    proc.PrivateMb,
                                    cpuDelta,
                                    proc.Threads,
                                    seenIds.Count);
                                series.Enqueue(sample);
                                await AppendSampleAsync(seriesPath, sample).ConfigureAwait(false);

                                if (bfPid is { } pid && !IsProcessAlive(pid))
                                {
                                    Console.WriteLine("EMERGENCY STOP: BackFiller process exited.");
                                    emergencyStop.Cancel();
                                    break;
                                }

                                if (proc.WorkingSetMb > 12_000)
                                {
                                    Console.WriteLine(
                                        $"EMERGENCY STOP: BackFiller working set {proc.WorkingSetMb:F0} MiB.");
                                    emergencyStop.Cancel();
                                    break;
                                }

                                await Task.Delay(1000, linked.Token).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException)
                            {
                                break;
                            }
                            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                            {
                                Console.WriteLine("sampler fault: " + ex.GetType().Name + ": " + ex.Message);
                                await Task.Delay(1000, CancellationToken.None).ConfigureAwait(false);
                            }
                        }
                    },
                    CancellationToken.None);

                for (var w = 0; w < workers.Length; w++)
                {
                    workers[w] = Task.Run(
                        async () =>
                        {
                            while (!linked.IsCancellationRequested)
                            {
                                await fillGate.WaitAsync(linked.Token).ConfigureAwait(false);
                                if (!feedCts.IsCancellationRequested)
                                {
                                    Volatile.Write(ref phaseName, "sustained");
                                }
                                else
                                {
                                    // Sustained window ended: do not publish replacements; release the slot.
                                    fillGate.Release();
                                    break;
                                }

                                var idx = (int)(Interlocked.Increment(ref idIndex) - 1);
                                var messageId = ids[idx % ids.Count];
                                seenIds.TryAdd(messageId, 0);

                                Interlocked.Increment(ref counters.Published);
                                ArticleWorkReply reply;
                                try
                                {
                                    reply = await workClient.RequestAsync(backbone, messageId, linked.Token)
                                        .ConfigureAwait(false);
                                }
                                catch (OperationCanceledException) when (linked.IsCancellationRequested)
                                {
                                    fillGate.Release();
                                    break;
                                }
                                catch (AlreadyClosedException)
                                {
                                    Interlocked.Increment(ref counters.Other);
                                    fillGate.Release();
                                    MaybeEmergencyOnBrokerDeath(emergencyStop);
                                    continue;
                                }
                                catch (IOException)
                                {
                                    Interlocked.Increment(ref counters.Other);
                                    fillGate.Release();
                                    continue;
                                }
                                catch (ObjectDisposedException)
                                {
                                    fillGate.Release();
                                    break;
                                }

                                // Observation timeout must not free the fixed-depth slot until broker settlement.
                                if (reply.Outcome == ArticleWorkStressOutcome.NoResponse
                                    && !string.IsNullOrEmpty(reply.CorrelationId))
                                {
                                    Interlocked.Increment(ref counters.ObservationTimeouts);
                                    try
                                    {
                                        await workClient.WaitForBrokerSettlementAsync(
                                                reply.CorrelationId,
                                                linked.Token)
                                            .ConfigureAwait(false);
                                    }
                                    catch (OperationCanceledException)
                                    {
                                        fillGate.Release();
                                        break;
                                    }

                                    Interlocked.Increment(ref counters.Completed);
                                }
                                else
                                {
                                    RecordOutcome(counters, reply.Outcome);
                                    replyLatenciesMs.Add(reply.LatencyMilliseconds);
                                    Interlocked.Increment(ref counters.Completed);
                                }

                                // Slot frees only after broker settlement (including post-timeout late reply).
                                fillGate.Release();
                            }
                        },
                        CancellationToken.None);
                }

                // Wait for sustained duration (feed window), then stop new publishes.
                try
                {
                    await Task.Delay(sustainedDuration, feedCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // duration elapsed or emergency
                }

                Volatile.Write(ref phaseName, "stopping");
                feedCts.Cancel();

                // Allow workers to exit their publish loop; then drain remaining broker outstanding.
                await Task.WhenAll(workers).ConfigureAwait(false);
                Volatile.Write(ref phaseName, "drain");

                var drainStarted = Stopwatch.GetTimestamp();
                var drainDeadline = DateTimeOffset.UtcNow + drainTimeout;
                StressQueuePreflight.QueueSnapshot finalQueue;
                while (true)
                {
                    finalQueue = await StressQueuePreflight.FetchAsync(_options, queueName, CancellationToken.None)
                        .ConfigureAwait(false);
                    if (workClient.BrokerOutstandingCount == 0
                        && finalQueue.Ready == 0
                        && finalQueue.Unacked == 0)
                    {
                        break;
                    }

                    if (DateTimeOffset.UtcNow >= drainDeadline)
                    {
                        break;
                    }

                    await Task.Delay(500, CancellationToken.None).ConfigureAwait(false);
                }

                var drainElapsed = Stopwatch.GetElapsedTime(drainStarted);
                finalQueue = await StressQueuePreflight.FetchAsync(_options, queueName, CancellationToken.None)
                    .ConfigureAwait(false);

                linked.Cancel();
                try
                {
                    await sampler.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // expected
                }

                var late = workClient.LateRepliesAfterTimeout;

                var latency = StageLatencyStats.From(
                    "publish_to_reply",
                    "Article Work publish-complete to correlated reply (includes queue wait under overload).",
                    replyLatenciesMs);
                var result = new Phase11RunResult
                {
                    RunName = runName,
                    RunId = runId,
                    Backbone = backbone,
                    TargetOutstanding = targetOutstanding,
                    SustainedDurationSeconds = sustainedDuration.TotalSeconds,
                    DrainElapsedSeconds = drainElapsed.TotalSeconds,
                    MessageIdFile = messageIdFile,
                    WorkloadIds = ids.Count,
                    UniqueMessageIds = seenIds.Count,
                    Published = Interlocked.Read(ref counters.Published),
                    Completed = Interlocked.Read(ref counters.Completed),
                    Success = Interlocked.Read(ref counters.Success),
                    NotFound = Interlocked.Read(ref counters.NotFound),
                    Other = Interlocked.Read(ref counters.Other),
                    ObservationTimeouts = Interlocked.Read(ref counters.ObservationTimeouts),
                    LateRepliesAfterTimeout = late,
                    UnknownCorrelationReplies = workClient.UnknownCorrelationReplies,
                    BrokerOutstandingAtEnd = workClient.BrokerOutstandingCount,
                    FinalReady = finalQueue.Ready,
                    FinalUnacked = finalQueue.Unacked,
                    FinalConsumers = finalQueue.Consumers,
                    ReplyLatency = latency,
                    SeriesPath = seriesPath,
                    SampleCount = series.Count,
                    BackFillerPid = bfPid,
                    EmergencyStopped = emergencyStop.IsCancellationRequested,
                    CapacityAwareSettingsInspected = false,
                };

                await File.WriteAllTextAsync(
                        accountingPath,
                        JsonSerializer.Serialize(result, JsonOptions),
                        CancellationToken.None)
                    .ConfigureAwait(false);

                disposeClient = true;
                return result;
            }
            finally
            {
                if (disposeClient)
                {
                    await workClient.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        private static void RecordOutcome(Phase11Counters counters, ArticleWorkStressOutcome outcome)
        {
            switch (outcome)
            {
                case ArticleWorkStressOutcome.Success:
                    Interlocked.Increment(ref counters.Success);
                    break;
                case ArticleWorkStressOutcome.ArticleNotFound:
                    Interlocked.Increment(ref counters.NotFound);
                    break;
                case ArticleWorkStressOutcome.NoResponse:
                    Interlocked.Increment(ref counters.ObservationTimeouts);
                    break;
                default:
                    Interlocked.Increment(ref counters.Other);
                    break;
            }
        }

        private static void MaybeEmergencyOnBrokerDeath(CancellationTokenSource emergencyStop)
        {
            Console.WriteLine("EMERGENCY STOP: RabbitMQ publish channel closed.");
            emergencyStop.Cancel();
        }

        private static async Task<IReadOnlyList<string>> LoadAndShuffleAsync(
            string path,
            int seed,
            CancellationToken cancellationToken)
        {
            var lines = await File.ReadAllLinesAsync(path, cancellationToken).ConfigureAwait(false);
            var ids = new List<string>(lines.Length);
            for (var lineIndex = 0; lineIndex < lines.Length; lineIndex++)
            {
                var line = lines[lineIndex];
                var trimmed = line.Trim();
                if (trimmed.Length == 0)
                {
                    continue;
                }

                if (!NewsLogMessageIdDiscovery.IsCanonicalMessageId(trimmed))
                {
                    throw new InvalidOperationException(
                        "Workload contains a Message-ID that fails canonical validation: " + trimmed);
                }

                ids.Add(trimmed);
            }

            var rng = new Random(seed ^ 0x50483131); // "PH11"
            for (var i = ids.Count - 1; i > 0; i--)
            {
                var j = rng.Next(i + 1);
                (ids[i], ids[j]) = (ids[j], ids[i]);
            }

            return ids;
        }

        private static async Task AppendSampleAsync(string path, Phase11Sample s)
        {
            var line = string.Join(
                ',',
                s.Utc.ToString("o", CultureInfo.InvariantCulture),
                s.ElapsedSec.ToString("F3", CultureInfo.InvariantCulture),
                s.Phase,
                s.Published,
                s.Completed,
                s.Success,
                s.NotFound,
                s.Other,
                s.ObservationTimeouts,
                s.LateReplies,
                s.BrokerOutstanding,
                s.CallerWaiting,
                s.TimedOutUnresolved,
                s.TargetOutstanding,
                s.Ready,
                s.Unacked,
                s.Consumers,
                s.DeliverRate.ToString("F3", CultureInfo.InvariantCulture),
                s.AckRate.ToString("F3", CultureInfo.InvariantCulture),
                s.BfWorkingSetMb.ToString("F1", CultureInfo.InvariantCulture),
                s.BfPrivateMb.ToString("F1", CultureInfo.InvariantCulture),
                s.BfCpuDeltaMs.ToString("F1", CultureInfo.InvariantCulture),
                s.BfThreads,
                s.UniqueMessageIds);
            await File.AppendAllTextAsync(path, line + Environment.NewLine, CancellationToken.None)
                .ConfigureAwait(false);
        }

        private static int? ResolveBackFillerPid()
        {
            var procs = Process.GetProcessesByName("VectorNNTPD.BackFillerService");
            return procs.Length == 0 ? null : procs[0].Id;
        }

        private static bool IsProcessAlive(int pid)
        {
            try
            {
                using var p = Process.GetProcessById(pid);
                return !p.HasExited;
            }
            catch (ArgumentException)
            {
                return false;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }

        private static double? SampleProcessCpu(int? pid)
        {
            if (pid is not { } id)
            {
                return null;
            }

            try
            {
                using var p = Process.GetProcessById(id);
                return p.TotalProcessorTime.TotalMilliseconds;
            }
            catch (ArgumentException)
            {
                return null;
            }
            catch (InvalidOperationException)
            {
                return null;
            }
        }

        private static (double WorkingSetMb, double PrivateMb, int Threads) SampleBackFiller(int? pid)
        {
            if (pid is not { } id)
            {
                return (0, 0, 0);
            }

            try
            {
                using var p = Process.GetProcessById(id);
                p.Refresh();
                return (
                    p.WorkingSet64 / (1024.0 * 1024.0),
                    p.PrivateMemorySize64 / (1024.0 * 1024.0),
                    p.Threads.Count);
            }
            catch (ArgumentException)
            {
                return (0, 0, 0);
            }
            catch (InvalidOperationException)
            {
                return (0, 0, 0);
            }
        }

        private sealed class Phase11Counters
        {
            public long Published;
            public long Completed;
            public long Success;
            public long NotFound;
            public long Other;
            public long ObservationTimeouts;
        }
    }

    /// <summary>One-second telemetry sample for Phase 11 overload.</summary>
    public sealed record Phase11Sample(
        DateTimeOffset Utc,
        double ElapsedSec,
        string Phase,
        long Published,
        long Completed,
        long Success,
        long NotFound,
        long Other,
        long ObservationTimeouts,
        long LateReplies,
        int BrokerOutstanding,
        int CallerWaiting,
        int TimedOutUnresolved,
        int TargetOutstanding,
        long Ready,
        long Unacked,
        long Consumers,
        double DeliverRate,
        double AckRate,
        double BfWorkingSetMb,
        double BfPrivateMb,
        double BfCpuDeltaMs,
        int BfThreads,
        int UniqueMessageIds);

    /// <summary>Aggregate Phase 11 run accounting and paths to raw evidence.</summary>
    public sealed class Phase11RunResult
    {
        public required string RunName { get; init; }
        public required string RunId { get; init; }
        public required string Backbone { get; init; }
        public int TargetOutstanding { get; init; }
        public double SustainedDurationSeconds { get; init; }
        public double DrainElapsedSeconds { get; init; }
        public required string MessageIdFile { get; init; }
        public int WorkloadIds { get; init; }
        public int UniqueMessageIds { get; init; }
        public long Published { get; init; }
        public long Completed { get; init; }
        public long Success { get; init; }
        public long NotFound { get; init; }
        public long Other { get; init; }
        public long ObservationTimeouts { get; init; }
        public long LateRepliesAfterTimeout { get; init; }
        public int UnknownCorrelationReplies { get; init; }
        public int BrokerOutstandingAtEnd { get; init; }
        public long FinalReady { get; init; }
        public long FinalUnacked { get; init; }
        public long FinalConsumers { get; init; }
        public required StageLatencyStats ReplyLatency { get; init; }
        public required string SeriesPath { get; init; }
        public int SampleCount { get; init; }
        public int? BackFillerPid { get; init; }
        public bool EmergencyStopped { get; init; }

        /// <summary>
        /// Explicit contract: the fixed-depth generator does not read MaxSessions, consumers, or prefetch
        /// to size or adapt the offered workload.
        /// </summary>
        public bool CapacityAwareSettingsInspected { get; init; }
    }
}
