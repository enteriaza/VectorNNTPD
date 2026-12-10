using VectorNNTPD.BackFillerService.Tests.Lab.LocalArticlePeer;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase4
{
    /// <summary>
    /// Opt-in Phase 4 scaled Article Work stages including concurrency above the LocalPeerRamp lab-peer
    /// filter of 128. Does not change production MaxPendingPerEndpoint / MaxConnectionsPerEndpoint.
    /// Gated by <c>VECTORNNTPD_PHASE4_SCALED_AW=1</c>.
    /// </summary>
    public sealed class Phase4ScaledArticleWorkBench
    {
        public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE4_SCALED_AW";

        [Fact]
        public async Task Scaled_article_work_levels_when_enabled()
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
                Assert.Fail("Set VECTORNNTPD_BACKFILLER_E2E_STRESS=1 for scaled Article Work.");
            }

            _ = LocalUpstreamIsolationGate.EnsureReadyOrThrow(LocalUpstreamIsolationGate.FromEnvironment());
            var options = StressHarnessOptions.FromEnvironment();
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);

            var harness = new BackFillerE2EStressHarness(options);
            var backbone = StressHarnessOptions.GetBackboneOrDefault("Giganews");
            var file = Path.Join(options.WorkloadDirectory, StressCorpusPaths.MainIdsAuditFileName);
            var durationSeconds = StressHarnessOptions.GetDurationSecondsOrDefault(20);
            var levels = ParseLevels();

            await StressQueuePreflight.RequireCleanAsync(
                options,
                backbone,
                label: "phase4-scaled-aw-start",
                CancellationToken.None);

            foreach (var concurrency in levels)
            {
                var maxInFlight = concurrency * 2;
                Console.WriteLine(
                    $"Phase4ScaledAW c={concurrency} maxInFlight={maxInFlight} durationSec={durationSeconds}");
                var summary = await harness.RunAsync(
                    $"phase4-scaled-aw-c{concurrency}",
                    backbone,
                    file,
                    concurrency,
                    maxInFlight,
                    TimeSpan.FromSeconds(durationSeconds),
                    maxRequests: null,
                    CancellationToken.None);
                Console.WriteLine(summary.FormatTableRow());
                Console.WriteLine(
                    $"Phase4ScaledAW done c={concurrency} peakOut={summary.PeakOutstanding} "
                    + $"art/s={summary.ArticlesPerSecond:F1} timeouts={summary.Timeouts} "
                    + $"replyMaxMs={summary.WorkReplyLatencyMs.Max}");

                if (summary.Timeouts > summary.RequestsStarted * 0.25
                    || summary.OutstandingAtEnd > 0)
                {
                    Console.WriteLine($"Phase4ScaledAW stopping after c={concurrency}");
                    break;
                }
            }
        }

        private static int[] ParseLevels()
        {
            var raw = Environment.GetEnvironmentVariable("VECTORNNTPD_PHASE4_SCALED_AW_LEVELS")
                ?? Environment.GetEnvironmentVariable(StressHarnessOptions.ConcurrencyEnvironmentVariable)
                ?? "1,10,32,64,100,250";
            return raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Select(static s => int.Parse(s, System.Globalization.CultureInfo.InvariantCulture))
                .Where(static c => c > 0)
                .Distinct()
                .OrderBy(static c => c)
                .ToArray();
        }
    }
}
