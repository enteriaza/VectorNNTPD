using System.Text.Json;
using VectorNNTPD.BackFillerService.Tests.Lab.LocalArticlePeer;
using VectorNNTPD.BackFillerService.Tests.Stress;

namespace VectorNNTPD.BackFillerService.Tests.Phase4
{
    /// <summary>
    /// Publishes one Article Work request, awaits Success, and writes a retain ticket for the production Reader
    /// <c>BackFillerNntpArticleClient</c> bench without consuming the retained article over NNTP.
    /// </summary>
    /// <remarks>
    /// Retention TTL remains 10 seconds on the live BackFiller. The Reader client bench must claim within that window.
    /// </remarks>
    public sealed class Phase4RetainTicketBench
    {
        public const string EnableEnvironmentVariable = "PHASE4_RETAIN_TICKET_ENABLED";

        private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

        [Fact]
        public async Task Write_success_retain_ticket_without_nntp_consume()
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
                Assert.Fail("Set VECTORNNTPD_BACKFILLER_E2E_STRESS=1 for retain-ticket publish.");
            }

            _ = LocalUpstreamIsolationGate.EnsureReadyOrThrow(LocalUpstreamIsolationGate.FromEnvironment());

            var options = StressHarnessOptions.FromEnvironment();
            await StressWorkloadGuard.RequireProvenancedWorkloadAsync(options, CancellationToken.None);

            var ticketPath = Environment.GetEnvironmentVariable("PHASE4_RETAIN_TICKET_PATH")
                ?? throw new InvalidOperationException("PHASE4_RETAIN_TICKET_PATH is required.");
            var messageId = Environment.GetEnvironmentVariable("PHASE4_RETAIN_MESSAGE_ID");
            if (string.IsNullOrWhiteSpace(messageId))
            {
                var warmup = Path.Join(options.WorkloadDirectory, "warmup-message-ids.txt");
                messageId = (await File.ReadAllLinesAsync(warmup))
                    .FirstOrDefault(static line => !string.IsNullOrWhiteSpace(line))
                    ?? throw new InvalidOperationException("No Message-ID available for retain ticket.");
            }

            var backbone = Environment.GetEnvironmentVariable("PHASE4_RETAIN_BACKBONE")
                ?? StressHarnessOptions.GetBackboneOrDefault("Giganews");
            var expectedBytes = 0;
            if (int.TryParse(
                    Environment.GetEnvironmentVariable("PHASE4_RETAIN_EXPECTED_BYTES"),
                    out var parsed)
                && parsed > 0)
            {
                expectedBytes = parsed;
            }

            Directory.CreateDirectory(Path.GetDirectoryName(ticketPath)!);

            await using var client = await ArticleWorkStressClient.ConnectAsync(options, CancellationToken.None);
            var reply = await client.RequestAsync(backbone, messageId, CancellationToken.None);

            Assert.Equal(ArticleWorkStressOutcome.Success, reply.Outcome);
            Assert.False(string.IsNullOrWhiteSpace(reply.Fqdn));
            Assert.True(reply.ListenerPort is > 0 and <= 65535);
            Assert.False(string.IsNullOrWhiteSpace(reply.ArticleIdHex));
            Assert.True(reply.RequestId.HasValue);

            var ticket = new RetainTicket(
                Utc: DateTimeOffset.UtcNow,
                Backbone: backbone,
                MessageId: messageId,
                RequestId: reply.RequestId!.Value.ToString("D"),
                CorrelationId: reply.CorrelationId,
                Fqdn: reply.Fqdn!,
                Port: reply.ListenerPort!.Value,
                ArticleIdHex: reply.ArticleIdHex!,
                ExpectedBytes: expectedBytes,
                WorkReplyLatencyMs: reply.LatencyMilliseconds,
                Note: "Success retain only — NNTP ARTICLE not consumed by this harness.");

            await File.WriteAllTextAsync(ticketPath, JsonSerializer.Serialize(ticket, JsonOptions));
        }

        private sealed record RetainTicket(
            DateTimeOffset Utc,
            string Backbone,
            string MessageId,
            string RequestId,
            string? CorrelationId,
            string Fqdn,
            int Port,
            string ArticleIdHex,
            int ExpectedBytes,
            long WorkReplyLatencyMs,
            string Note);
    }
}
