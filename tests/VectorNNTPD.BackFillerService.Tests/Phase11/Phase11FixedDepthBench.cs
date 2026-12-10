using System.Diagnostics;
using System.Text.Json;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase11
{
    /// <summary>
    /// Phase 11: fixed-depth 1,000-outstanding Article Work overload against user-managed BackFiller.
    /// Direct RabbitMQ ingress only — no Reader, no CacheListener body retrieval.
    /// Gated by <c>VECTORNNTPD_PHASE11_FIXED_DEPTH=1</c> and <c>VECTORNNTPD_BACKFILLER_E2E_STRESS=1</c>.
    /// </summary>
    /// <remarks>
    /// The generator's only capacity-related setting is <c>TargetOutstandingRequests</c> (default 1000).
    /// It does not inspect MaxSessions, consumers, prefetch, or adapt to BackFiller throughput.
    /// </remarks>
    public sealed class Phase11FixedDepthBench
    {
        public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE11_FIXED_DEPTH";

        public const string TargetOutstandingEnvironmentVariable =
            "VECTORNNTPD_PHASE11_TARGET_OUTSTANDING";

        private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

        [Fact]
        public async Task Phase11_fixed_depth_1000_outstanding_when_enabled()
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
                Assert.Fail("Set VECTORNNTPD_BACKFILLER_E2E_STRESS=1 for Phase 11.");
            }

            if (StressHarnessOptions.RequiresLocalUpstream())
            {
                Assert.Fail(
                    "Phase 11 refuses VECTORNNTPD_BACKFILLER_E2E_STRESS_REQUIRE_LOCAL_UPSTREAM=1; "
                    + "live remote providers only.");
            }

            var bf = Process.GetProcessesByName("VectorNNTPD.BackFillerService");
            Assert.True(bf.Length >= 1, "User-managed BackFiller process required; do not start one from this test.");
            Console.WriteLine("Phase11 BackFiller PIDs=" + string.Join(',', bf.Select(static p => p.Id)));

            var targetOutstanding = 1000;
            if (int.TryParse(
                    Environment.GetEnvironmentVariable(TargetOutstandingEnvironmentVariable),
                    out var configured)
                && configured > 0)
            {
                targetOutstanding = configured;
            }

            var durationSeconds = StressHarnessOptions.GetDurationSecondsOrDefault(600);
            var backbone = StressHarnessOptions.GetBackboneOrDefault("Giganews");

            var options = StressHarnessOptions.FromEnvironment();
            Directory.CreateDirectory(options.ReportDirectory);

            // Prefer Phase 10 provenanced workload when present; otherwise harness default workload dir.
            var messageIdFile = Path.Join(options.WorkloadDirectory, StressCorpusPaths.MainIdsAuditFileName);
            Assert.True(
                File.Exists(messageIdFile),
                "Missing provenanced main-message-ids.txt at " + messageIdFile);

            await StressQueuePreflight.WaitUntilCleanAsync(
                options,
                backbone,
                label: "phase11-start",
                timeout: TimeSpan.FromMinutes(5),
                CancellationToken.None);

            Console.WriteLine(
                $"Phase11 FIXED-DEPTH targetOutstanding={targetOutstanding} durationSec={durationSeconds} "
                + $"backbone={backbone} (generator does not inspect MaxSessions/consumers/prefetch)");

            var harness = new Phase11FixedDepthHarness(options);
            var result = await harness.RunAsync(
                runName: "phase11-fixed-depth",
                backbone,
                messageIdFile,
                targetOutstanding,
                sustainedDuration: TimeSpan.FromSeconds(durationSeconds),
                drainTimeout: TimeSpan.FromMinutes(30),
                CancellationToken.None);

            var path = Path.Join(
                options.ReportDirectory,
                $"phase11-fixed-depth-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
            await File.WriteAllTextAsync(
                path,
                JsonSerializer.Serialize(
                    new
                    {
                        Scenario = "FIXED_DEPTH_1000",
                        Mode = "phase11-direct-article-work-fixed-depth",
                        CapturedUtc = DateTimeOffset.UtcNow,
                        BackFillerPids = bf.Select(static p => p.Id).ToArray(),
                        TargetOutstandingRequests = targetOutstanding,
                        CapacityContract =
                            "Generator target is TargetOutstandingRequests only; "
                            + "no MaxSessions/consumer/prefetch inspection or adaptive throttling.",
                        Options = options.ToRedactedReportObject(),
                        Result = result,
                    },
                    JsonOptions));
            Console.WriteLine("Wrote " + path);
            Console.WriteLine(
                $"published={result.Published} completed={result.Completed} success={result.Success} "
                + $"notFound={result.NotFound} timeouts={result.ObservationTimeouts} late={result.LateRepliesAfterTimeout} "
                + $"finalReady={result.FinalReady} finalUnacked={result.FinalUnacked} "
                + $"brokerOutstandingEnd={result.BrokerOutstandingAtEnd} series={result.SeriesPath}");

            Assert.False(result.CapacityAwareSettingsInspected);
            Assert.True(result.Published >= targetOutstanding, "Must initially fill to target outstanding.");
            Assert.True(
                result.SampleCount > 0,
                "Expected one-second time-series samples.");
        }
    }
}
