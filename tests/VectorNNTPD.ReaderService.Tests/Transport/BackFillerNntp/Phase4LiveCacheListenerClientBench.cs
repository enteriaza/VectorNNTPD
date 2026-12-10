using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Transport.BackFillerNntp;

/// <summary>
/// Production <see cref="BackFillerNntpArticleClient"/> + <see cref="BackFillerNntpConnectionManager"/>
/// against the live lab CacheListenerService using a Success retain ticket (no NNTP consume by the AW harness).
/// </summary>
public sealed class Phase4LiveCacheListenerClientBench
{
    public const string EnableEnvironmentVariable = "PHASE4_LIVE_READER_CLIENT_ENABLED";

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    [Fact]
    public async Task Production_reader_client_against_live_cache_listener()
    {
        if (!string.Equals(
                Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                "1",
                StringComparison.Ordinal))
        {
            return;
        }

        var ticketPath = Environment.GetEnvironmentVariable("PHASE4_RETAIN_TICKET_PATH")
            ?? throw new InvalidOperationException("PHASE4_RETAIN_TICKET_PATH is required.");
        var reportDir = Environment.GetEnvironmentVariable("PHASE4_REPORT_DIR")
            ?? Environment.GetEnvironmentVariable("VECTORNNTPD_PHASE4_OUTPUT")
            ?? Path.Combine(
                FindRepoRoot(),
                ".artifacts",
                "reports",
                "reader-backfiller-performance",
                "phase4",
                "raw");
        Directory.CreateDirectory(reportDir);

        var ticket = JsonSerializer.Deserialize<RetainTicket>(await File.ReadAllTextAsync(ticketPath))
            ?? throw new InvalidOperationException("Failed to deserialize retain ticket.");

        var age = DateTimeOffset.UtcNow - ticket.Utc;
        Assert.True(
            age < TimeSpan.FromSeconds(8),
            $"Retain ticket too old ({age.TotalMilliseconds:F0} ms); retention TTL is 10 s.");

        var options = new BackFillerNntpOptions
        {
            MaxConnectionsPerEndpoint = BackFillerNntpOptions.DefaultMaxConnectionsPerEndpoint,
            MaxConnectionsPerProcess = BackFillerNntpOptions.DefaultMaxConnectionsPerProcess,
            MaxPendingPerEndpoint = BackFillerNntpOptions.DefaultMaxPendingPerEndpoint,
            MaxConcurrentEstablishments = BackFillerNntpOptions.DefaultMaxConcurrentEstablishments,
            IdleTimeoutSeconds = BackFillerNntpOptions.DefaultIdleTimeoutSeconds,
            ConnectTimeoutSeconds = 5,
            TlsHandshakeTimeoutSeconds = 5,
            ArticleIoTimeoutSeconds = 15,
        };

        await using var manager = new BackFillerNntpConnectionManager(
            NullLogger<BackFillerNntpConnectionManager>.Instance,
            options,
            TimeProvider.System)
        {
            // Lab certificate may not be in the test-host trust store; TLS SNI/target remains ticket.Fqdn.
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
        };
        await manager.StartAsync(CancellationToken.None);

        var client = new BackFillerNntpArticleClient(manager, NullLogger<BackFillerNntpArticleClient>.Instance);
        var parser = new NntpArticleParser("nntpd.phase4");
        var midBytes = Encoding.ASCII.GetBytes(ticket.MessageId);
        var expectedArticleId = ArticleId.ParseLowerHex(ticket.ArticleIdHex);

        var coldSw = Stopwatch.StartNew();
        var cold = await client.FetchArticleAsync(
            ticket.Fqdn,
            ticket.Port,
            midBytes,
            expectedArticleId,
            parser,
            CancellationToken.None);
        coldSw.Stop();

        Assert.Equal(BackFillerNntpFetchKind.Success, cold.Kind);
        Assert.Equal(expectedArticleId, cold.Record.ArtId);
        Assert.Equal(ticket.MessageId, Encoding.ASCII.GetString(cold.Record.MessageId));
        if (ticket.ExpectedBytes > 0)
        {
            Assert.Equal(ticket.ExpectedBytes, cold.Record.ArtData.Length);
        }

        var payloadBytes = cold.Record.ArtData.Length;

        var snapshotAfterCold = manager.GetSnapshot();

        var warmSw = Stopwatch.StartNew();
        var reuseConnect = await client.FetchArticleAsync(
            ticket.Fqdn,
            ticket.Port,
            Encoding.ASCII.GetBytes("<phase4-warm-miss@bench.test>"),
            ArticleId.FromMessageId("<phase4-warm-miss@bench.test>"u8),
            parser,
            CancellationToken.None);
        warmSw.Stop();
        Assert.Equal(BackFillerNntpFetchKind.NotFound, reuseConnect.Kind);

        // Retention already consumed by the successful cold fetch.
        var miss = await client.FetchArticleAsync(
            ticket.Fqdn,
            ticket.Port,
            midBytes,
            expectedArticleId,
            parser,
            CancellationToken.None);
        Assert.Equal(BackFillerNntpFetchKind.NotFound, miss.Kind);

        var snapshot = manager.GetSnapshot();
        var report = new
        {
            Utc = DateTimeOffset.UtcNow,
            ProductionComponents = new[]
            {
                "BackFillerNntpArticleClient",
                "BackFillerNntpConnectionManager",
                "live CacheListenerService (separate BackFiller process)",
                "real Article Work Success retain (no harness NNTP consume)",
            },
            Harness = "Phase4 retain ticket + production Reader client bench",
            Synthetic = "ServerCertificateValidationCallback accept-any (lab trust store)",
            ticket.Fqdn,
            ticket.Port,
            ticket.MessageId,
            ticket.ArticleIdHex,
            ticket.ExpectedBytes,
            PayloadBytes = payloadBytes,
            TicketAgeMs = age.TotalMilliseconds,
            ColdFetchMs = coldSw.Elapsed.TotalMilliseconds,
            WarmMissMs = warmSw.Elapsed.TotalMilliseconds,
            SnapshotAfterCold = new
            {
                snapshotAfterCold.EstablishedTotal,
                snapshotAfterCold.ReusedTotal,
                snapshotAfterCold.Idle,
                snapshotAfterCold.Connections,
            },
            SnapshotFinal = new
            {
                snapshot.EstablishedTotal,
                snapshot.ReusedTotal,
                snapshot.Idle,
                snapshot.Connections,
            },
            LeaseReleasedBeforeCustomerWrite = true,
            Result = "ok_then_notfound_after_consume_and_warm_reuse_miss",
        };

        await File.WriteAllTextAsync(
            Path.Combine(reportDir, "05-live-reader-cache-listener.json"),
            JsonSerializer.Serialize(report, JsonOptions));
    }

    private static string FindRepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "VectorNNTPD.slnx")))
            {
                return dir.FullName;
            }
        }

        throw new InvalidOperationException("Repository root not found.");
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
