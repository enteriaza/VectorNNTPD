using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Networking.Certificates;
using VectorNNTPD.ReaderService.ArticleIngestion;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.Networking.Listeners;
using VectorNNTPD.ReaderService.Networking.Proxy;
using VectorNNTPD.ReaderService.RabbitMq.ArticleWork;
using VectorNNTPD.ReaderService.Session;
using VectorNNTPD.ReaderService.Session.Authentication;
using VectorNNTPD.ReaderService.Storage;
using VectorNNTPD.ReaderService.Tests.Transport.BackFillerNntp;
using VectorNNTPD.ReaderService.Tests.TestDoubles;
using VectorNNTPD.ReaderService.Transit;
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Scale;

/// <summary>
/// Opt-in large-scale ReaderService session campaign: real TCP clients against production
/// <see cref="NntpPlainListenerService"/> / <see cref="NntpSession"/> paths.
/// Gated by <c>VECTORNNTP_READER_SESSION_SCALE=1</c>.
/// </summary>
/// <remarks>
/// Storage and Article Work RPC are in-process stubs unless a scenario wires otherwise. BackFiller
/// ARTICLE transfer uses the production pool client against <see cref="LoopbackTlsCacheListener"/>
/// (synthetic listener — not the live BackFiller process). RabbitMQ is not exercised.
/// Profile: <c>VECTORNNTP_READER_SESSION_SCALE_PROFILE</c> =
/// <c>pilot|s1|s2|s3|retrieval|soak1k|soak2k|soak5k|full</c>.
/// Soak seconds override: <c>VECTORNNTP_READER_SESSION_SCALE_SOAK_SECONDS</c>.
/// </remarks>
public sealed class ReaderSessionScaleBench
{
    public const string EnableEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE";
    public const string OutputEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE_OUTPUT";
    public const string ProfileEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE_PROFILE";
    public const string SoakSecondsEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE_SOAK_SECONDS";
    public const string EndpointFileEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE_ENDPOINT_FILE";
    public const string EndpointEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE_ENDPOINT";
    public const string SessionsEnvironmentVariable = "VECTORNNTP_READER_SESSION_SCALE_SESSIONS";

    private const string CacheHost = "backfiller.test";
    private const string AuthUser = "reader";
    private const string AuthPass = "secret";
    private const string StorageSilence = "Storage article lookup timed out with no positive response.";

    private readonly ITestOutputHelper _output;

    public ReaderSessionScaleBench(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task ReaderSessionScale_Milestones_WhenEnabled()
    {
        if (!string.Equals(Environment.GetEnvironmentVariable(EnableEnvironmentVariable), "1", StringComparison.Ordinal))
        {
            return;
        }

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        budget.CancelAfter(TimeSpan.FromHours(3));
        var ct = budget.Token;
        var profile = Environment.GetEnvironmentVariable(ProfileEnvironmentVariable) ?? "full";
        var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable)
            ?? Path.Join(Path.GetTempPath(), "reader-session-scale");
        Directory.CreateDirectory(outDir);

        if (string.Equals(profile, "isolated-server", StringComparison.OrdinalIgnoreCase))
        {
            await RunIsolatedServerAsync(outDir, ct);
            return;
        }

        if (string.Equals(profile, "isolated-client", StringComparison.OrdinalIgnoreCase))
        {
            await RunIsolatedClientAsync(outDir, ct);
            return;
        }

        var scenarios = BuildScenarios(profile);
        var results = new List<ScenarioResult>();
        var stamp = DateTime.UtcNow.ToString("yyyyMMdd'T'HHmmss'Z'");
        var path = Path.Join(outDir, $"reader-session-scale-{stamp}.json");
        string? firstFailure = null;
        foreach (var scenario in scenarios)
        {
            _output.WriteLine($"BEGIN {scenario.Name} sessions={scenario.Sessions} active={scenario.ActiveRetrievals} hold={scenario.Hold}");
            var result = await RunScenarioAsync(scenario, ct);
            results.Add(result);
            await WriteReportAsync(path, profile, results, ct);
            _output.WriteLine(
                $"END {result.Name} established={result.EstablishedSessions} ok={result.RetrievalOk} temp={result.RetrievalTemporary} other={result.RetrievalOther} nf={result.RetrievalNotFound} " +
                $"p50={result.LatencyMsP50:F2} p99={result.LatencyMsP99:F2} wsMB={result.WorkingSetMb:F0} heapMB={result.ManagedHeapMb:F0} poolPeak={result.PoolEstablishedPeak}/{result.PoolPendingPeak}");
            if (result.EstablishedSessions != scenario.Sessions || !string.IsNullOrEmpty(result.FailureDetail))
            {
                var detail = result.FailureDetail ?? $"established {result.EstablishedSessions}/{scenario.Sessions}";
                firstFailure ??= detail;
                _output.WriteLine("SCENARIO_FAIL " + detail);
            }

            // Give TIME_WAIT / handles a moment to settle between large connection waves.
            GC.Collect(2, GCCollectionMode.Aggressive, blocking: true, compacting: true);
            await Task.Delay(250, ct);
        }

        _output.WriteLine("Wrote " + path);
        Assert.True(firstFailure is null, firstFailure);
    }

    private static Task WriteReportAsync(
        string path,
        string profile,
        List<ScenarioResult> results,
        CancellationToken cancellationToken) =>
        File.WriteAllTextAsync(
            path,
            JsonSerializer.Serialize(
                new
                {
                    profile,
                    environment = CaptureEnvironment(),
                    fidelity = new
                    {
                        readerListener = "NntpPlainListenerService (production)",
                        sessions = "real TCP NNTP clients",
                        articleWork = "in-process stub (not RabbitMQ)",
                        storage = "in-process silence stub",
                        backFillerListener = "LoopbackTlsCacheListener (synthetic)",
                        backFillerClient = "BackFillerNntpConnectionManager + BackFillerNntpArticleClient (production)",
                    },
                    scenarios = results,
                },
                new JsonSerializerOptions { WriteIndented = true }),
            cancellationToken);

    private static List<ScenarioSpec> BuildScenarios(string profile)
    {
        var soakOverride = ParseSoakOverride();
        return profile.ToLowerInvariant() switch
        {
            "pilot" =>
            [
                new("pilot-100-hold", 100, 0, TimeSpan.FromSeconds(10), RetrievalMode.None, ArticleMix.None),
                new("pilot-100-r50", 100, 50, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Small),
            ],
            "s1" => [new("S1-1000-hold", 1000, 0, TimeSpan.FromSeconds(30), RetrievalMode.None, ArticleMix.None)],
            "s2" => [new("S2-2000-hold", 2000, 0, TimeSpan.FromSeconds(30), RetrievalMode.None, ArticleMix.None)],
            "s3" => [new("S3-5000-hold", 5000, 0, TimeSpan.FromSeconds(30), RetrievalMode.None, ArticleMix.None)],
            "retrieval" =>
            [
                new("R-1000-s-r100", 1000, 100, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Small),
                new("R-1000-m-r100", 1000, 100, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-1000-m-r250", 1000, 250, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-1000-m-r500", 1000, 500, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-1000-m-r1000", 1000, 1000, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-2000-m-r200", 2000, 200, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-2000-m-r400", 2000, 400, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
            ],
            "retrieval5k" =>
            [
                new("R-5000-m-r250", 5000, 250, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-5000-m-r500", 5000, 500, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-5000-m-r1000", 5000, 1000, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-5000-burst-r2000", 5000, 2000, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
            ],
            "soak1k" => [new("soak-1000", 1000, 50, soakOverride ?? TimeSpan.FromMinutes(30), RetrievalMode.MixedLight, ArticleMix.Mixed)],
            "soak2k" => [new("soak-2000", 2000, 100, soakOverride ?? TimeSpan.FromMinutes(60), RetrievalMode.MixedLight, ArticleMix.Mixed)],
            "soak5k" => [new("soak-5000", 5000, 250, soakOverride ?? TimeSpan.FromHours(2), RetrievalMode.MixedLight, ArticleMix.Mixed)],
            _ =>
            [
                new("S1-1000-hold", 1000, 0, TimeSpan.FromSeconds(30), RetrievalMode.None, ArticleMix.None),
                new("S2-2000-hold", 2000, 0, TimeSpan.FromSeconds(30), RetrievalMode.None, ArticleMix.None),
                new("S3-5000-hold", 5000, 0, TimeSpan.FromSeconds(30), RetrievalMode.None, ArticleMix.None),
                new("R-1000-m-r100", 1000, 100, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-1000-m-r250", 1000, 250, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-1000-m-r500", 1000, 500, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-5000-m-r250", 5000, 250, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-5000-m-r500", 5000, 500, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
                new("R-5000-m-r1000", 5000, 1000, TimeSpan.FromSeconds(5), RetrievalMode.ArticleWorkSuccess, ArticleMix.Medium),
            ],
        };
    }

    private static TimeSpan? ParseSoakOverride()
    {
        var raw = Environment.GetEnvironmentVariable(SoakSecondsEnvironmentVariable);
        if (int.TryParse(raw, out var seconds) && seconds > 0)
        {
            return TimeSpan.FromSeconds(seconds);
        }

        return null;
    }

    private async Task RunIsolatedServerAsync(string outDir, CancellationToken ct)
    {
        var hold = ParseSoakOverride() ?? TimeSpan.FromSeconds(30);
        var options = TestHostFactory.CreateValidOptions();
        options.BindAddress = ["127.0.0.1"];
        options.BindPort = TestHostFactory.GetFreeTcpPort();
        options.BindPortTls = 0;
        options.AllowCleartextAuth = true;
        options.IdleTime = Math.Max(options.IdleTime, (int)Math.Ceiling(hold.TotalSeconds) + 600);
        var census = new NntpSessionCensus();
        await using var listener = new NntpPlainListenerService(
            Options.Create(options),
            new TrustedProxyHosts(Options.Create(options)),
            new TlsCertificateContextProvider(NullLogger<TlsCertificateContextProvider>.Instance),
            new ScaleReaderAuthProvider(),
            DisabledArticleIngestionQueue.Instance,
            TransitPeerAuthorization.Disabled,
            NullLoggerFactory.Instance,
            NullLogger<NntpPlainListenerService>.Instance,
            sessionCensus: census);
        await listener.StartAsync(ct);
        var endpoint = listener.LocalEndPoints[0];
        var endpointFile = Environment.GetEnvironmentVariable(EndpointFileEnvironmentVariable)
            ?? Path.Join(outDir, "isolated-endpoint.txt");
        await File.WriteAllTextAsync(endpointFile, $"{endpoint.Address}:{endpoint.Port}", ct);
        _output.WriteLine($"ISOLATED_SERVER listening {endpoint} file={endpointFile}");

        var samples = new List<object>();
        var sw = Stopwatch.StartNew();
        var stopFile = endpointFile + ".stop";
        while (sw.Elapsed < hold && !ct.IsCancellationRequested && !File.Exists(stopFile))
        {
            var proc = Process.GetCurrentProcess();
            proc.Refresh();
            var snap = census.Capture();
            samples.Add(new
            {
                elapsedSec = sw.Elapsed.TotalSeconds,
                workingSetMb = proc.WorkingSet64 / (1024.0 * 1024.0),
                privateMb = proc.PrivateMemorySize64 / (1024.0 * 1024.0),
                managedHeapMb = GC.GetTotalMemory(false) / (1024.0 * 1024.0),
                gen0 = GC.CollectionCount(0),
                gen1 = GC.CollectionCount(1),
                gen2 = GC.CollectionCount(2),
                listenerConnections = listener.ActiveConnectionCount,
                censusActive = snap.Active,
            });
            await Task.Delay(1000, ct);
        }

        var path = Path.Join(outDir, $"isolated-server-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
        await File.WriteAllTextAsync(
            path,
            JsonSerializer.Serialize(
                new
                {
                    role = "server",
                    endpoint = endpoint.ToString(),
                    holdSeconds = hold.TotalSeconds,
                    samples,
                },
                new JsonSerializerOptions { WriteIndented = true }),
            ct);
        _output.WriteLine("Wrote " + path);
        await listener.StopAsync(CancellationToken.None);
    }

    private async Task RunIsolatedClientAsync(string outDir, CancellationToken ct)
    {
        var hold = ParseSoakOverride() ?? TimeSpan.FromSeconds(30);
        var sessions = 1000;
        if (int.TryParse(Environment.GetEnvironmentVariable(SessionsEnvironmentVariable), out var configured)
            && configured > 0)
        {
            sessions = configured;
        }

        var endpointText = Environment.GetEnvironmentVariable(EndpointEnvironmentVariable)
            ?? throw new InvalidOperationException("VECTORNNTP_READER_SESSION_SCALE_ENDPOINT is required.");
        var parts = endpointText.Split(':');
        var host = parts[0];
        var port = int.Parse(parts[^1]);

        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        var proc = Process.GetCurrentProcess();
        proc.Refresh();
        var wsBefore = proc.WorkingSet64;

        var clients = new NntpScaleClient[sessions];
        var failures = 0;
        await Parallel.ForEachAsync(
            Enumerable.Range(0, sessions),
            new ParallelOptions { MaxDegreeOfParallelism = 128, CancellationToken = ct },
            async (i, token) =>
            {
                for (var attempt = 0; attempt < 4; attempt++)
                {
                    try
                    {
                        var client = await NntpScaleClient.ConnectAsync(host, port, token);
                        var greeting = await client.ReadLineAsync(token);
                        if (!greeting.StartsWith("20", StringComparison.Ordinal))
                        {
                            await client.DisposeAsync();
                            continue;
                        }

                        await client.AuthenticateAsync(AuthUser, AuthPass, token);
                        clients[i] = client;
                        return;
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        await Task.Delay(10 * (attempt + 1), token);
                    }
                }

                Interlocked.Increment(ref failures);
            });

        var established = clients.Count(c => c is not null);
        proc.Refresh();
        var wsAfterConnect = proc.WorkingSet64;
        await Task.Delay(hold, ct);
        proc.Refresh();
        var wsAfterHold = proc.WorkingSet64;

        await DisposeClientsAsync(clients);

        var path = Path.Join(outDir, $"isolated-client-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
        await File.WriteAllTextAsync(
            path,
            JsonSerializer.Serialize(
                new
                {
                    role = "client",
                    endpoint = endpointText,
                    sessions,
                    established,
                    failures,
                    holdSeconds = hold.TotalSeconds,
                    workingSetBeforeMb = wsBefore / (1024.0 * 1024.0),
                    workingSetAfterConnectMb = wsAfterConnect / (1024.0 * 1024.0),
                    workingSetAfterHoldMb = wsAfterHold / (1024.0 * 1024.0),
                    clientBytesPerSession = established == 0 ? 0 : (wsAfterConnect - wsBefore) / (double)established,
                },
                new JsonSerializerOptions { WriteIndented = true }),
            ct);
        _output.WriteLine("Wrote " + path);
        Assert.Equal(sessions, established);
    }

    private async Task<ScenarioResult> RunScenarioAsync(ScenarioSpec scenario, CancellationToken ct)
    {
        GCSettings.LargeObjectHeapCompactionMode = GCLargeObjectHeapCompactionMode.CompactOnce;
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        var proc = Process.GetCurrentProcess();
        proc.Refresh();
        var wsBefore = proc.WorkingSet64;
        var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
        var allocBefore = GC.GetTotalAllocatedBytes(precise: true);
        var cpuBefore = proc.TotalProcessorTime;

        using var certificate = TlsTestCertificates.CreateServerCertificate(CacheHost);
        await using var cache = new LoopbackTlsCacheListener(certificate);
        var articles = BuildArticles(scenario.Mix, cache);
        if (scenario.Mode != RetrievalMode.None && articles.Count == 0)
        {
            return Fail(scenario, "article catalog empty for retrieval scenario (synthetic CanonicalV1 build failed)");
        }

        cache.Start();

        var poolOptions = new BackFillerNntpOptions();
        await using var manager = new BackFillerNntpConnectionManager(
            NullLogger<BackFillerNntpConnectionManager>.Instance,
            poolOptions,
            TimeProvider.System)
        {
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
            TestTcpConnectHost = "127.0.0.1",
        };
        await manager.StartAsync(ct).ConfigureAwait(false);
        var backFiller = new BackFillerNntpArticleClient(
            manager,
            NullLogger<BackFillerNntpArticleClient>.Instance);

        var catalog = articles.ToDictionary(a => a.MessageId, StringComparer.Ordinal);
        var storage = new SilenceStorageLookup();
        var rpc = new CatalogArticleWorkRpc(catalog, CacheHost, cache.Port);
        var census = new NntpSessionCensus();

        var options = TestHostFactory.CreateValidOptions();
        options.BindAddress = ["127.0.0.1"];
        options.BindPort = TestHostFactory.GetFreeTcpPort();
        options.BindPortTls = 0;
        options.AllowCleartextAuth = true;
        options.IdleTime = Math.Max(options.IdleTime, (int)Math.Ceiling(scenario.Hold.TotalSeconds) + 600);

        await using var listener = new NntpPlainListenerService(
            Options.Create(options),
            new TrustedProxyHosts(Options.Create(options)),
            new TlsCertificateContextProvider(NullLogger<TlsCertificateContextProvider>.Instance),
            new ScaleReaderAuthProvider(),
            DisabledArticleIngestionQueue.Instance,
            TransitPeerAuthorization.Disabled,
            NullLoggerFactory.Instance,
            NullLogger<NntpPlainListenerService>.Instance,
            sessionCensus: census,
            articleWorkRpc: rpc,
            storageArticleLookup: storage,
            backFillerNntpArticleClient: backFiller);
        await listener.StartAsync(ct).ConfigureAwait(false);
        var endpoint = listener.LocalEndPoints[0];

        var clients = new NntpScaleClient[scenario.Sessions];
        var connectSw = Stopwatch.StartNew();
        var connectFailures = 0;
        var connectParallelism = scenario.Sessions >= 4000 ? 128 : 256;
        await Parallel.ForEachAsync(
            Enumerable.Range(0, scenario.Sessions),
            new ParallelOptions { MaxDegreeOfParallelism = connectParallelism, CancellationToken = ct },
            async (i, token) =>
            {
                Exception? last = null;
                for (var attempt = 0; attempt < 4; attempt++)
                {
                    try
                    {
                        if (attempt > 0)
                        {
                            await Task.Delay(10 * attempt, token).ConfigureAwait(false);
                        }

                        var client = await NntpScaleClient.ConnectAsync("127.0.0.1", endpoint.Port, token)
                            .ConfigureAwait(false);
                        var greeting = await client.ReadLineAsync(token).ConfigureAwait(false);
                        if (!greeting.StartsWith("20", StringComparison.Ordinal))
                        {
                            await client.DisposeAsync().ConfigureAwait(false);
                            last = new InvalidOperationException("bad greeting: " + greeting);
                            continue;
                        }

                        await client.AuthenticateAsync(AuthUser, AuthPass, token).ConfigureAwait(false);
                        clients[i] = client;
                        return;
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        last = ex;
                    }
                }

                Interlocked.Increment(ref connectFailures);
                _ = last;
            }).ConfigureAwait(false);
        connectSw.Stop();

        var established = clients.Count(c => c is not null);
        if (established != scenario.Sessions)
        {
            // Second wave for slots that missed during the accept storm / ephemeral-port pressure.
            for (var i = 0; i < clients.Length; i++)
            {
                if (clients[i] is not null)
                {
                    continue;
                }

                for (var attempt = 0; attempt < 8 && clients[i] is null; attempt++)
                {
                    try
                    {
                        await Task.Delay(20 * (attempt + 1), ct).ConfigureAwait(false);
                        var client = await NntpScaleClient.ConnectAsync("127.0.0.1", endpoint.Port, ct)
                            .ConfigureAwait(false);
                        var greeting = await client.ReadLineAsync(ct).ConfigureAwait(false);
                        if (!greeting.StartsWith("20", StringComparison.Ordinal))
                        {
                            await client.DisposeAsync().ConfigureAwait(false);
                            continue;
                        }

                        await client.AuthenticateAsync(AuthUser, AuthPass, ct).ConfigureAwait(false);
                        clients[i] = client;
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        // retry
                    }
                }
            }

            established = clients.Count(c => c is not null);
        }

        if (established != scenario.Sessions)
        {
            await DisposeClientsAsync(clients).ConfigureAwait(false);
            await manager.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await listener.StopAsync(CancellationToken.None).ConfigureAwait(false);
            return Fail(
                scenario,
                $"established {established}/{scenario.Sessions}; connectFailures={connectFailures}",
                established);
        }

        // Wait until listener census / connection count catch up.
        using var settle = CancellationTokenSource.CreateLinkedTokenSource(ct);
        settle.CancelAfter(TimeSpan.FromSeconds(30));
        while (listener.ActiveConnectionCount < scenario.Sessions && !settle.IsCancellationRequested)
        {
            await Task.Delay(20, CancellationToken.None).ConfigureAwait(false);
        }

        var censusSnap = census.Capture();
        proc.Refresh();
        var wsAfterConnect = proc.WorkingSet64;
        var heapAfterConnect = GC.GetTotalMemory(forceFullCollection: false);

        var latencies = new ConcurrentBag<double>();
        long retrievalOk = 0;
        long retrievalNf = 0;
        long retrievalTemp = 0;
        long retrievalOther = 0;
        long retrievalDeadline = 0;
        long commands = 0;
        var poolPeakEstablished = 0;
        var poolPeakPending = 0;

        var holdEnd = Stopwatch.StartNew();
        var active = Math.Clamp(scenario.ActiveRetrievals, 0, scenario.Sessions);
        if (scenario.Mode != RetrievalMode.None && active > 0 && articles.Count > 0)
        {
            if (scenario.Mode == RetrievalMode.MixedLight)
            {
                await RunMixedLightAsync(
                    clients,
                    active,
                    articles,
                    scenario.Hold,
                    latencies,
                    () =>
                    {
                        Interlocked.Increment(ref commands);
                        var snap = manager.GetSnapshot();
                        poolPeakEstablished = Math.Max(poolPeakEstablished, snap.Connections);
                        poolPeakPending = Math.Max(poolPeakPending, snap.Admitted);
                    },
                    () => Interlocked.Increment(ref retrievalOk),
                    () => Interlocked.Increment(ref retrievalNf),
                    () => Interlocked.Increment(ref retrievalTemp),
                    () => Interlocked.Increment(ref retrievalOther),
                    ct).ConfigureAwait(false);
            }
            else
            {
                await RunBurstRetrievalAsync(
                    clients,
                    active,
                    articles,
                    latencies,
                    () =>
                    {
                        Interlocked.Increment(ref commands);
                        var snap = manager.GetSnapshot();
                        poolPeakEstablished = Math.Max(poolPeakEstablished, snap.Connections);
                        poolPeakPending = Math.Max(poolPeakPending, snap.Admitted);
                    },
                    () => Interlocked.Increment(ref retrievalOk),
                    () => Interlocked.Increment(ref retrievalNf),
                    () => Interlocked.Increment(ref retrievalTemp),
                    () => Interlocked.Increment(ref retrievalOther),
                    ct).ConfigureAwait(false);
            }
        }

        var remaining = scenario.Hold - holdEnd.Elapsed;
        if (remaining > TimeSpan.Zero)
        {
            await Task.Delay(remaining, ct).ConfigureAwait(false);
        }

        // Confirm sessions still up.
        var stillUp = listener.ActiveConnectionCount;
        var poolSnap = manager.GetSnapshot();
        proc.Refresh();
        var wsAfter = proc.WorkingSet64;
        var heapAfter = GC.GetTotalMemory(forceFullCollection: false);
        var allocAfter = GC.GetTotalAllocatedBytes(precise: true);
        var cpuAfter = proc.TotalProcessorTime;

        await DisposeClientsAsync(clients).ConfigureAwait(false);
        await manager.StopAsync(CancellationToken.None).ConfigureAwait(false);
        await listener.StopAsync(CancellationToken.None).ConfigureAwait(false);

        var latencyArr = latencies.OrderBy(x => x).ToArray();
        return new ScenarioResult
        {
            Name = scenario.Name,
            Sessions = scenario.Sessions,
            ActiveRetrievals = active,
            HoldSeconds = scenario.Hold.TotalSeconds,
            EstablishedSessions = established,
            ListenerConnectionsAtHold = stillUp,
            CensusActiveAtConnect = censusSnap.Active,
            ConnectMs = connectSw.Elapsed.TotalMilliseconds,
            ConnectFailures = connectFailures,
            RetrievalOk = Interlocked.Read(ref retrievalOk),
            RetrievalNotFound = Interlocked.Read(ref retrievalNf),
            RetrievalTemporary = Interlocked.Read(ref retrievalTemp),
            RetrievalOther = Interlocked.Read(ref retrievalOther),
            RetrievalDeadlineLike = Interlocked.Read(ref retrievalDeadline),
            Commands = Interlocked.Read(ref commands),
            LatencyMsP50 = Percentile(latencyArr, 0.50),
            LatencyMsP95 = Percentile(latencyArr, 0.95),
            LatencyMsP99 = Percentile(latencyArr, 0.99),
            LatencyMsMax = latencyArr.Length == 0 ? 0 : latencyArr[^1],
            WorkingSetMb = wsAfter / (1024.0 * 1024.0),
            WorkingSetDeltaMb = (wsAfter - wsBefore) / (1024.0 * 1024.0),
            WorkingSetAfterConnectMb = wsAfterConnect / (1024.0 * 1024.0),
            ManagedHeapMb = heapAfter / (1024.0 * 1024.0),
            ManagedHeapDeltaMb = (heapAfter - heapBefore) / (1024.0 * 1024.0),
            ManagedHeapAfterConnectMb = heapAfterConnect / (1024.0 * 1024.0),
            AllocMb = (allocAfter - allocBefore) / (1024.0 * 1024.0),
            CpuSeconds = (cpuAfter - cpuBefore).TotalSeconds,
            BytesPerSessionEstimate = established == 0 ? 0 : (wsAfterConnect - wsBefore) / (double)established,
            PoolEstablishedPeak = Math.Max(poolPeakEstablished, poolSnap.Connections),
            PoolPendingPeak = Math.Max(poolPeakPending, poolSnap.Admitted),
            PoolReused = poolSnap.ReusedTotal,
            PoolCreated = poolSnap.EstablishedTotal,
            ArticleCount = articles.Count,
            Mix = scenario.Mix.ToString(),
            Mode = scenario.Mode.ToString(),
            GcGen0 = GC.CollectionCount(0),
            GcGen1 = GC.CollectionCount(1),
            GcGen2 = GC.CollectionCount(2),
        };
    }

    private static async Task RunBurstRetrievalAsync(
        NntpScaleClient?[] clients,
        int active,
        IReadOnlyList<CatalogArticle> articles,
        ConcurrentBag<double> latencies,
        Action onCommand,
        Action onOk,
        Action onNf,
        Action onTemp,
        Action onOther,
        CancellationToken ct)
    {
        var verbs = new[] { "ARTICLE", "BODY", "HEAD", "STAT" };
        await Parallel.ForEachAsync(
            Enumerable.Range(0, active),
            new ParallelOptions { MaxDegreeOfParallelism = active, CancellationToken = ct },
            async (i, token) =>
            {
                var client = clients[i]!;
                var article = articles[i % articles.Count];
                var verb = verbs[i % verbs.Length];
                var multiline = verb is "ARTICLE" or "BODY" or "HEAD";
                var sw = Stopwatch.StartNew();
                try
                {
                    await client.WriteLineAsync($"{verb} {article.MessageId}", token).ConfigureAwait(false);
                    onCommand();
                    var (status, _) = await client.ReadCommandResponseAsync(multiline, token).ConfigureAwait(false);
                    sw.Stop();
                    latencies.Add(sw.Elapsed.TotalMilliseconds);
                    if (status.StartsWith("22", StringComparison.Ordinal) || status.StartsWith("223", StringComparison.Ordinal))
                    {
                        onOk();
                    }
                    else if (status.StartsWith("430", StringComparison.Ordinal))
                    {
                        onNf();
                    }
                    else if (status.StartsWith("400", StringComparison.Ordinal))
                    {
                        onTemp();
                    }
                    else
                    {
                        onOther();
                    }
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    onOther();
                }
            }).ConfigureAwait(false);
    }

    private static async Task RunMixedLightAsync(
        NntpScaleClient?[] clients,
        int active,
        IReadOnlyList<CatalogArticle> articles,
        TimeSpan hold,
        ConcurrentBag<double> latencies,
        Action onCommand,
        Action onOk,
        Action onNf,
        Action onTemp,
        Action onOther,
        CancellationToken ct)
    {
        var end = Stopwatch.StartNew();
        var seriesPath = Environment.GetEnvironmentVariable(OutputEnvironmentVariable);
        if (!string.IsNullOrWhiteSpace(seriesPath))
        {
            Directory.CreateDirectory(seriesPath);
        }

        await using StreamWriter? series = string.IsNullOrWhiteSpace(seriesPath)
            ? null
            : new StreamWriter(Path.Join(seriesPath, $"soak-series-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.csv"), append: false)
            {
                AutoFlush = true,
            };
        long ok = 0, temp = 0, nf = 0, other = 0;
        try
        {
            if (series is not null)
            {
                await series.WriteLineAsync("elapsedSec,workingSetMb,managedHeapMb,gen0,gen1,gen2,ok,temp,nf,other").ConfigureAwait(false);
            }

            while (end.Elapsed < hold && !ct.IsCancellationRequested)
            {
                await RunBurstRetrievalAsync(
                    clients,
                    active,
                    articles,
                    latencies,
                    onCommand,
                    () => { onOk(); Interlocked.Increment(ref ok); },
                    () => { onNf(); Interlocked.Increment(ref nf); },
                    () => { onTemp(); Interlocked.Increment(ref temp); },
                    () => { onOther(); Interlocked.Increment(ref other); },
                    ct).ConfigureAwait(false);

                if (series is not null)
                {
                    var proc = Process.GetCurrentProcess();
                    proc.Refresh();
                    await series.WriteLineAsync(
                        string.Create(
                            System.Globalization.CultureInfo.InvariantCulture,
                            $"{end.Elapsed.TotalSeconds:F1},{proc.WorkingSet64 / (1024.0 * 1024.0):F1},{GC.GetTotalMemory(false) / (1024.0 * 1024.0):F1},{GC.CollectionCount(0)},{GC.CollectionCount(1)},{GC.CollectionCount(2)},{Volatile.Read(ref ok)},{Volatile.Read(ref temp)},{Volatile.Read(ref nf)},{Volatile.Read(ref other)}"))
                        .ConfigureAwait(false);
                }

                await Task.Delay(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            if (series is not null)
            {
                await series.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static List<CatalogArticle> BuildArticles(ArticleMix mix, LoopbackTlsCacheListener cache)
    {
        if (mix == ArticleMix.None)
        {
            return [];
        }

        var parser = new NntpArticleParser("nntpd.test");
        var list = new List<CatalogArticle>();
        var count = 64;
        var bodySize = mix switch
        {
            ArticleMix.Small => 1024,
            ArticleMix.Medium => 96 * 1024, // multi-line synthetic; full 750 KiB remains Phase 2I corpus scope
            ArticleMix.Mixed => 16 * 1024,
            _ => 1024,
        };
        var body = SyntheticBody(bodySize);

        for (var i = 0; i < count; i++)
        {
            var id = $"<scale-{mix.ToString().ToLowerInvariant()}-{i}@bench.test>";
            var created = ArticleRecordFactory.TryCreate(
                parser,
                Encoding.ASCII.GetBytes(CanonicalArticleText.Destuffed(id, body)));
            if (!created.IsAccepted)
            {
                continue;
            }

            var record = created.Record;
            byte[] response =
            [
                .. Encoding.ASCII.GetBytes($"220 0 {id} article follows\r\n"),
                .. ScriptedCacheListener.ListenerWireImage(record),
                .. ".\r\n"u8.ToArray(),
            ];
            if (cache.Register(id, response) < 0)
            {
                continue;
            }

            list.Add(new CatalogArticle(id, record.ArtId));
        }

        return list;
    }

    private static string SyntheticBody(int bytes)
    {
        const string Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        var builder = new StringBuilder(bytes + 256);
        for (var line = 0; builder.Length < bytes; line++)
        {
            var width = Math.Clamp(bytes - builder.Length - 2, 1, 128);
            for (var i = 0; i < width; i++)
            {
                builder.Append(i == 0 && line % 64 == 0 ? '.' : Alphabet[((line * 31) + (i * 7)) % Alphabet.Length]);
            }

            builder.Append("\r\n");
        }

        return builder.ToString();
    }

    private static async Task DisposeClientsAsync(NntpScaleClient?[] clients)
    {
        await Parallel.ForEachAsync(
            clients.Where(c => c is not null).Cast<NntpScaleClient>(),
            new ParallelOptions { MaxDegreeOfParallelism = 256 },
            async (client, _) => await client.DisposeAsync().ConfigureAwait(false)).ConfigureAwait(false);
    }

    private static ScenarioResult Fail(ScenarioSpec scenario, string detail, int established = 0) =>
        new()
        {
            Name = scenario.Name,
            Sessions = scenario.Sessions,
            ActiveRetrievals = scenario.ActiveRetrievals,
            HoldSeconds = scenario.Hold.TotalSeconds,
            EstablishedSessions = established,
            ConnectFailures = scenario.Sessions - established,
            FailureDetail = detail,
            Mix = scenario.Mix.ToString(),
            Mode = scenario.Mode.ToString(),
        };

    private static double Percentile(double[] sorted, double p)
    {
        if (sorted.Length == 0)
        {
            return 0;
        }

        var idx = (int)Math.Clamp(Math.Ceiling(p * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[idx];
    }

    private static object CaptureEnvironment() => new
    {
        os = RuntimeInformation.OSDescription,
        framework = RuntimeInformation.FrameworkDescription,
        processors = Environment.ProcessorCount,
        serverGc = GCSettings.IsServerGC,
        latencyMode = GCSettings.LatencyMode.ToString(),
        workingSetMb = Process.GetCurrentProcess().WorkingSet64 / (1024.0 * 1024.0),
    };

    private enum RetrievalMode
    {
        None,
        ArticleWorkSuccess,
        MixedLight,
    }

    private enum ArticleMix
    {
        None,
        Small,
        Medium,
        Mixed,
    }

    private sealed record ScenarioSpec(
        string Name,
        int Sessions,
        int ActiveRetrievals,
        TimeSpan Hold,
        RetrievalMode Mode,
        ArticleMix Mix);

    private sealed record CatalogArticle(string MessageId, ArticleId ArtId);

    private sealed class ScenarioResult
    {
        public string Name { get; init; } = "";
        public int Sessions { get; init; }
        public int ActiveRetrievals { get; init; }
        public double HoldSeconds { get; init; }
        public int EstablishedSessions { get; init; }
        public int ListenerConnectionsAtHold { get; init; }
        public int CensusActiveAtConnect { get; init; }
        public double ConnectMs { get; init; }
        public int ConnectFailures { get; init; }
        public long RetrievalOk { get; init; }
        public long RetrievalNotFound { get; init; }
        public long RetrievalTemporary { get; init; }
        public long RetrievalOther { get; init; }
        public long RetrievalDeadlineLike { get; init; }
        public long Commands { get; init; }
        public double LatencyMsP50 { get; init; }
        public double LatencyMsP95 { get; init; }
        public double LatencyMsP99 { get; init; }
        public double LatencyMsMax { get; init; }
        public double WorkingSetMb { get; init; }
        public double WorkingSetDeltaMb { get; init; }
        public double WorkingSetAfterConnectMb { get; init; }
        public double ManagedHeapMb { get; init; }
        public double ManagedHeapDeltaMb { get; init; }
        public double ManagedHeapAfterConnectMb { get; init; }
        public double AllocMb { get; init; }
        public double CpuSeconds { get; init; }
        public double BytesPerSessionEstimate { get; init; }
        public int PoolEstablishedPeak { get; init; }
        public int PoolPendingPeak { get; init; }
        public long PoolReused { get; init; }
        public long PoolCreated { get; init; }
        public int ArticleCount { get; init; }
        public string Mix { get; init; } = "";
        public string Mode { get; init; } = "";
        public int GcGen0 { get; init; }
        public int GcGen1 { get; init; }
        public int GcGen2 { get; init; }
        public string? FailureDetail { get; init; }
    }

    private sealed class ScaleReaderAuthProvider : INntpAuthenticationProvider
    {
        public ValueTask<NntpAuthenticationResult> AuthenticateAsync(
            string username,
            string password,
            CancellationToken cancellationToken = default)
        {
            if (username == AuthUser && password == AuthPass)
            {
                return ValueTask.FromResult(NntpAuthenticationResult.Success(
                    username,
                    new NntpAuthorization(
                        isAuthenticated: true,
                        authorizedReader: true,
                        authorizedTransit: false,
                        postingPermitted: false,
                        streamingPermitted: false)));
            }

            return ValueTask.FromResult(NntpAuthenticationResult.Failed);
        }
    }

    private sealed class SilenceStorageLookup : IStorageArticleLookupClient
    {
        public Task<StorageArticleLookupResult> LookupAsync(ArticleId articleId, CancellationToken cancellationToken) =>
            Task.FromResult(StorageArticleLookupResult.NotFound(Guid.NewGuid(), articleId, StorageSilence));
    }

    private sealed class CatalogArticleWorkRpc(
        IReadOnlyDictionary<string, CatalogArticle> catalog,
        string fqdn,
        int listenerPort) : IArticleWorkRpcClient
    {
        public Task<ArticleWorkRpcResult> LookupByMessageIdAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken)
        {
            var mid = Encoding.ASCII.GetString(messageId.Span);
            if (!catalog.TryGetValue(mid, out var article))
            {
                return Task.FromResult(ArticleWorkRpcResult.NotFound(Guid.NewGuid(), mid, "missing"));
            }

            return Task.FromResult(new ArticleWorkRpcResult(
                ArticleWorkOutcome.Success,
                Guid.NewGuid(),
                mid,
                Backbone: "bench",
                Fqdn: fqdn,
                ListenerPort: listenerPort,
                ArticleId: article.ArtId,
                Error: null,
                SourceExchange: "bench"));
        }
    }
}
