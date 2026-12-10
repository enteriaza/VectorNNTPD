using System.Diagnostics;
using System.Text.Json;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase10
{
    /// <summary>
    /// Phase 10: direct Article Work capacity against the user-managed BackFiller (no Reader).
    /// Publishes to real <c>backfiller.{backbone}</c> fanout topology via <see cref="ArticleWorkStressClient"/>.
    /// Gated by <c>VECTORNNTPD_PHASE10_DIRECT=1</c> and <c>VECTORNNTPD_BACKFILLER_E2E_STRESS=1</c>.
    /// </summary>
    /// <remarks>
    /// Refuses local-upstream isolation. Does not start BackFiller or LocalArticleNntpPeer.
    /// </remarks>
    public sealed class Phase10DirectCapacityBench
    {
        public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE10_DIRECT";
        public const string ScenarioEnvironmentVariable = "VECTORNNTPD_PHASE10_SCENARIO";

        private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

        [Fact]
        public async Task Phase10_direct_backfiller_capacity_when_enabled()
        {
            if (!string.Equals(
                    Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                    "1",
                    StringComparison.Ordinal))
            {
                return;
            }

            if (!StressHarnessOptions.IsEnabled())
            {
                Assert.Fail("Set VECTORNNTPD_BACKFILLER_E2E_STRESS=1 for Phase 10.");
            }

            if (StressHarnessOptions.RequiresLocalUpstream())
            {
                Assert.Fail(
                    "Phase 10 refuses VECTORNNTPD_BACKFILLER_E2E_STRESS_REQUIRE_LOCAL_UPSTREAM=1; "
                    + "live remote providers only.");
            }

            var bf = Process.GetProcessesByName("VectorNNTPD.BackFillerService");
            Assert.True(bf.Length >= 1, "User-managed BackFiller process required; do not start one from this test.");
            Console.WriteLine("Phase10 BackFiller PIDs=" + string.Join(',', bf.Select(static p => p.Id)));

            var options = StressHarnessOptions.FromEnvironment();
            var scenario = (Environment.GetEnvironmentVariable(ScenarioEnvironmentVariable) ?? "RAMP")
                .ToUpperInvariant();
            Directory.CreateDirectory(options.ReportDirectory);
            Directory.CreateDirectory(options.WorkloadDirectory);

            var harness = new BackFillerE2EStressHarness(options);
            object result = scenario switch
            {
                "DISCOVER" => await RunDiscoverAsync(harness),
                "RAMP" => await RunRampAsync(harness, options),
                "REPEAT" => await RunRepeatAsync(harness, options),
                "SATURATION" => await RunSaturationAsync(harness, options),
                "RECOVERY" => await RunRecoveryAsync(harness, options),
                "EWEKA" => await RunRampAsync(harness, options, backbone: "Eweka", levels: [1, 5, 10, 20, 40]),
                _ => throw new InvalidOperationException("Unknown VECTORNNTPD_PHASE10_SCENARIO: " + scenario),
            };

            var path = Path.Join(
                options.ReportDirectory,
                $"phase10-{scenario.ToLowerInvariant()}-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
            await File.WriteAllTextAsync(
                path,
                JsonSerializer.Serialize(
                    new
                    {
                        Scenario = scenario,
                        Mode = "phase10-direct-article-work",
                        CapturedUtc = DateTimeOffset.UtcNow,
                        BackFillerPids = bf.Select(static p => p.Id).ToArray(),
                        Options = options.ToRedactedReportObject(),
                        Result = result,
                    },
                    JsonOptions));
            Console.WriteLine("Wrote " + path);
        }

        private static async Task<object> RunDiscoverAsync(BackFillerE2EStressHarness harness)
        {
            var sw = Stopwatch.StartNew();
            var stats = await harness.DiscoverAndWriteWorkloadAsync(CancellationToken.None);
            sw.Stop();
            Console.WriteLine(
                $"discovery files={stats.FileCount} entries={stats.TotalLogEntries} valid={stats.ValidIds} "
                + $"unique={stats.UniqueIds} malformed={stats.MalformedEntries} "
                + $"giganews={stats.ProviderGiganews} eweka={stats.ProviderEweka} elapsedSec={sw.Elapsed.TotalSeconds:F1}");
            Assert.True(stats.UniqueIds >= 1000, "Expected at least 1000 unique Message-IDs from news-logs.");
            return new
            {
                stats.FileCount,
                stats.TotalLogEntries,
                stats.ValidIds,
                stats.UniqueIds,
                stats.MalformedEntries,
                stats.RejectedInvalidMessageIds,
                stats.ProviderGiganews,
                stats.ProviderEweka,
                ElapsedSec = sw.Elapsed.TotalSeconds,
            };
        }

        private static async Task<object> RunRampAsync(
            BackFillerE2EStressHarness harness,
            StressHarnessOptions options,
            string? backbone = null,
            int[]? levels = null)
        {
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);
            backbone ??= StressHarnessOptions.GetBackboneOrDefault("Giganews");
            levels ??= ParseLevels(backbone);
            var durationSeconds = StressHarnessOptions.GetDurationSecondsOrDefault(20);
            var file = Path.Join(options.WorkloadDirectory, StressCorpusPaths.MainIdsAuditFileName);
            var stages = new List<object>();

            await StressQueuePreflight.RequireCleanAsync(
                options,
                backbone,
                label: "phase10-ramp-start",
                CancellationToken.None);

            foreach (var concurrency in levels)
            {
                var maxConfigured = backbone.Equals("Eweka", StringComparison.OrdinalIgnoreCase) ? 50 : 99;
                if (concurrency > maxConfigured)
                {
                    Console.WriteLine($"Skipping c={concurrency} above configured MaxSessions={maxConfigured}");
                    break;
                }

                var maxInFlight = Math.Min(concurrency * 2, maxConfigured);
                Console.WriteLine(
                    $"Phase10 RAMP backbone={backbone} c={concurrency} maxInFlight={maxInFlight} durationSec={durationSeconds}");

                var procBefore = SampleBackFillerProcess();
                var summary = await harness.RunAsync(
                    $"phase10-ramp-{backbone.ToLowerInvariant()}-c{concurrency}",
                    backbone,
                    file,
                    concurrency,
                    maxInFlight,
                    TimeSpan.FromSeconds(durationSeconds),
                    maxRequests: null,
                    CancellationToken.None);
                var procAfter = SampleBackFillerProcess();

                Console.WriteLine(summary.FormatTableRow());
                stages.Add(new
                {
                    Backbone = backbone,
                    Concurrency = concurrency,
                    MaxInFlight = maxInFlight,
                    DurationSeconds = durationSeconds,
                    Summary = summary,
                    ProcessBefore = procBefore,
                    ProcessAfter = procAfter,
                });

                if (summary.Timeouts > summary.RequestsStarted * 0.25
                    || summary.OutstandingAtEnd > 0
                    || summary.ArticlesPerSecond <= 0 && summary.RequestsStarted > 20)
                {
                    Console.WriteLine($"Phase10 RAMP stopping after c={concurrency}");
                    break;
                }

                // Brief settle; do not purge.
                await Task.Delay(TimeSpan.FromSeconds(3), CancellationToken.None);
            }

            return new { Backbone = backbone, Levels = levels, Stages = stages };
        }

        private static async Task<object> RunRepeatAsync(
            BackFillerE2EStressHarness harness,
            StressHarnessOptions options)
        {
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);
            var backbone = StressHarnessOptions.GetBackboneOrDefault("Giganews");
            var file = Path.Join(options.WorkloadDirectory, StressCorpusPaths.MainIdsAuditFileName);
            var concurrency = Math.Min(StressHarnessOptions.GetConcurrencyOrDefault(32), 64);
            var passes = 3;
            var passResults = new List<object>();

            await StressQueuePreflight.RequireCleanAsync(
                options,
                backbone,
                label: "phase10-repeat-start",
                CancellationToken.None);

            for (var pass = 1; pass <= passes; pass++)
            {
                Console.WriteLine($"Phase10 REPEAT pass={pass}/{passes} c={concurrency}");
                var summary = await harness.RunAsync(
                    $"phase10-repeat-p{pass}-c{concurrency}",
                    backbone,
                    file,
                    concurrency,
                    maxInFlight: concurrency * 2,
                    duration: TimeSpan.FromSeconds(15),
                    maxRequests: null,
                    CancellationToken.None);
                passResults.Add(new { Pass = pass, Summary = summary });
                Console.WriteLine(summary.FormatTableRow());
                await Task.Delay(TimeSpan.FromSeconds(2), CancellationToken.None);
            }

            return new { Backbone = backbone, Concurrency = concurrency, Passes = passResults };
        }

        private static async Task<object> RunSaturationAsync(
            BackFillerE2EStressHarness harness,
            StressHarnessOptions options)
        {
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);
            var backbone = StressHarnessOptions.GetBackboneOrDefault("Giganews");
            var file = Path.Join(options.WorkloadDirectory, StressCorpusPaths.MainIdsAuditFileName);
            // Approach MaxSessions then briefly exceed offered concurrency vs sessions (still ≤99 to respect provider).
            var levels = new[] { 64, 80, 99 };
            var stages = new List<object>();

            await StressQueuePreflight.RequireCleanAsync(
                options,
                backbone,
                label: "phase10-sat-start",
                CancellationToken.None);

            foreach (var concurrency in levels)
            {
                var maxInFlight = Math.Min(concurrency * 2, 120);
                Console.WriteLine($"Phase10 SATURATION c={concurrency} maxInFlight={maxInFlight}");
                var summary = await harness.RunAsync(
                    $"phase10-sat-c{concurrency}",
                    backbone,
                    file,
                    concurrency,
                    maxInFlight,
                    TimeSpan.FromSeconds(25),
                    maxRequests: null,
                    CancellationToken.None);
                stages.Add(new { Concurrency = concurrency, MaxInFlight = maxInFlight, Summary = summary });
                Console.WriteLine(summary.FormatTableRow());
            }

            return new { Backbone = backbone, Stages = stages };
        }

        private static async Task<object> RunRecoveryAsync(
            BackFillerE2EStressHarness harness,
            StressHarnessOptions options)
        {
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);
            var backbone = StressHarnessOptions.GetBackboneOrDefault("Giganews");
            var file = Path.Join(options.WorkloadDirectory, StressCorpusPaths.MainIdsAuditFileName);

            // Wait for natural drain after prior scenarios; never purge.
            var queueName = ArticleWorkStressClient.ComposeProviderEntity(backbone);
            for (var i = 0; i < 60; i++)
            {
                var snap = await StressQueuePreflight.FetchAsync(options, queueName, CancellationToken.None);
                if (StressQueuePreflight.IsClean(snap.Ready, snap.Unacked))
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromSeconds(2), CancellationToken.None);
            }

            await StressQueuePreflight.RequireCleanAsync(
                options,
                backbone,
                label: "phase10-recovery-start",
                CancellationToken.None);

            var high = await harness.RunAsync(
                "phase10-recovery-high-c80",
                backbone,
                file,
                concurrency: 80,
                maxInFlight: 100,
                duration: TimeSpan.FromSeconds(20),
                maxRequests: null,
                CancellationToken.None);
            Console.WriteLine("high: " + high.FormatTableRow());

            await Task.Delay(TimeSpan.FromSeconds(5), CancellationToken.None);
            var queueAfterHigh = await StressQueuePreflight.FetchAsync(
                options,
                ArticleWorkStressClient.ComposeProviderEntity(backbone),
                CancellationToken.None);

            var low = await harness.RunAsync(
                "phase10-recovery-low-c8",
                backbone,
                file,
                concurrency: 8,
                maxInFlight: 16,
                duration: TimeSpan.FromSeconds(15),
                maxRequests: null,
                CancellationToken.None);
            Console.WriteLine("low: " + low.FormatTableRow());

            var queueAfterLow = await StressQueuePreflight.FetchAsync(
                options,
                ArticleWorkStressClient.ComposeProviderEntity(backbone),
                CancellationToken.None);

            return new
            {
                HighLoad = high,
                QueueAfterHigh = queueAfterHigh,
                ReducedLoad = low,
                QueueAfterLow = queueAfterLow,
                Process = SampleBackFillerProcess(),
            };
        }

        private static int[] ParseLevels(string backbone)
        {
            var raw = Environment.GetEnvironmentVariable("VECTORNNTPD_PHASE10_LEVELS");
            if (!string.IsNullOrWhiteSpace(raw))
            {
                return raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                    .Select(static s => int.Parse(s, System.Globalization.CultureInfo.InvariantCulture))
                    .Where(static c => c > 0)
                    .Distinct()
                    .OrderBy(static c => c)
                    .ToArray();
            }

            return backbone.Equals("Eweka", StringComparison.OrdinalIgnoreCase)
                ? [1, 5, 10, 20, 40]
                : [1, 5, 10, 20, 40, 64, 80];
        }

        private static object SampleBackFillerProcess()
        {
            var procs = Process.GetProcessesByName("VectorNNTPD.BackFillerService");
            return procs.Select(static p =>
            {
                p.Refresh();
                return new
                {
                    p.Id,
                    WorkingSetMb = p.WorkingSet64 / (1024.0 * 1024.0),
                    PrivateMemoryMb = p.PrivateMemorySize64 / (1024.0 * 1024.0),
                    CpuTimeMs = p.TotalProcessorTime.TotalMilliseconds,
                };
            }).ToArray();
        }
    }
}
