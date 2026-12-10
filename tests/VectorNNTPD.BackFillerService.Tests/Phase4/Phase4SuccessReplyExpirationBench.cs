using System.Diagnostics;
using System.Text.Json;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Tests.Lab.LocalArticlePeer;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase4
{
    /// <summary>
    /// Opt-in Phase 4 measurement: production BackFiller Success reply publish → Reader-style
    /// exclusive ReplyTo consume under real Article Work traffic (not BasicPublish-only).
    /// Gated by <c>VECTORNNTPD_PHASE4_SUCCESS_REPLY=1</c>. Requires a running lab BackFiller
    /// consuming <c>backfiller.*</c> and the local ARTICLE peer isolation gate.
    /// </summary>
    public sealed class Phase4SuccessReplyExpirationBench
    {
        public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE4_SUCCESS_REPLY";
        public const string OutputEnvironmentVariable = "VECTORNNTPD_PHASE4_OUTPUT";

        private readonly ITestOutputHelper _output;

        public Phase4SuccessReplyExpirationBench(ITestOutputHelper output) => _output = output;

        [Fact]
        public async Task Success_reply_publish_to_consume_under_live_backfiller_when_enabled()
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
                Assert.Fail("Set VECTORNNTPD_BACKFILLER_E2E_STRESS=1 for live Success-reply measurement.");
            }

            _ = LocalUpstreamIsolationGate.EnsureReadyOrThrow(LocalUpstreamIsolationGate.FromEnvironment());

            var options = StressHarnessOptions.FromEnvironment();
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);

            var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable)
                ?? Path.Combine(Path.GetTempPath(), "phase4-success-reply");
            Directory.CreateDirectory(outDir);

            // Wire Expiration is the AMQP string "1000"; compare numeric milliseconds.
            const int replyExpirationMs = 1000;
            Assert.Equal(
                ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                replyExpirationMs.ToString(System.Globalization.CultureInfo.InvariantCulture));

            var harness = new BackFillerE2EStressHarness(options);
            var backbone = StressHarnessOptions.GetBackboneOrDefault("Giganews");
            var file = Path.Join(options.WorkloadDirectory, "warmup-message-ids.txt");
            var levels = new[] { 1, 10, 32, 64, 100 };
            var results = new List<object>();

            foreach (var concurrency in levels)
            {
                var summary = await harness.RunAsync(
                    $"phase4-success-reply-c{concurrency}",
                    backbone,
                    file,
                    concurrency,
                    maxInFlight: Math.Max(2, concurrency * 2),
                    duration: TimeSpan.FromSeconds(15),
                    maxRequests: Math.Max(20, concurrency * 4),
                    CancellationToken.None);

                var reply = summary.WorkReplyLatencyMs;
                results.Add(new
                {
                    concurrency,
                    summary.RequestsStarted,
                    summary.WorkSuccess,
                    summary.WorkNotFound,
                    summary.WorkOtherFailure,
                    summary.ArticlesDelivered,
                    summary.Timeouts,
                    summary.LateRepliesAfterTimeout,
                    summary.UnresolvedAtDispose,
                    replyExpirationMs,
                    replyLatencyMs = new
                    {
                        reply.Count,
                        reply.Mean,
                        reply.P50,
                        reply.P90,
                        reply.P95,
                        reply.P99,
                        reply.Max,
                    },
                    repliesExceedingExpiration = reply.Max >= replyExpirationMs,
                    customerFacingExpiredReplies = summary.Timeouts + summary.LateRepliesAfterTimeout,
                });

                _output.WriteLine(summary.FormatTableRow());
                Assert.True(summary.WorkSuccess > 0, $"c={concurrency}: expected Success replies");
                Assert.True(
                    reply.Max < replyExpirationMs,
                    $"c={concurrency}: reply p100={reply.Max}ms must stay under Expiration={replyExpirationMs}ms");
            }

            var path = Path.Combine(outDir, $"phase4-success-reply-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
            await File.WriteAllTextAsync(
                path,
                JsonSerializer.Serialize(
                    new
                    {
                        fidelity =
                            "production BackFiller Success publisher + stress harness exclusive ReplyTo consumer "
                            + "(ArticleWorkStressClient); not BasicPublish-only Phase 3A",
                        measuredUtc = DateTimeOffset.UtcNow,
                        results,
                    },
                    new JsonSerializerOptions { WriteIndented = true }),
                TestContext.Current.CancellationToken);
            _output.WriteLine("Wrote " + path);
            Console.WriteLine("Wrote " + path);
        }
    }
}

