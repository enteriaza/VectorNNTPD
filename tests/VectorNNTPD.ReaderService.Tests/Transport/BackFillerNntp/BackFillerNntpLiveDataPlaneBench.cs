using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.RabbitMq.ArticleWork;
using VectorNNTPD.ReaderService.Tests.Fixtures;
using VectorNNTPD.ReaderService.Tests.Transport.Vatp;
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Transport.BackFillerNntp;

/// <summary>
/// Opt-in measurement of the Reader BackFiller NNTP data plane over real loopback TCP + TLS sockets.
/// Disabled unless <c>VECTORNNTP_BACKFILLER_NNTP_PERF=1</c>; otherwise the test returns immediately.
/// </summary>
/// <remarks>
/// <para>
/// Client side is production: <see cref="BackFillerNntpConnectionManager"/> + <see cref="BackFillerNntpArticleClient"/>
/// (TCP connect, TLS 1.2/1.3 with SNI, greeting, <c>ARTICLE</c>, destuff, CanonicalV1 materialization, identity
/// check), each retrieval under its own <see cref="ArticleWorkRetrievalDeadline"/> exactly as
/// <c>Article.ResolveFromArticleWorkAsync</c> does. Only certificate validation (<c>ServerCertificateValidationCallback</c>)
/// and the dial host (<c>TestTcpConnectHost</c>) are test overrides. Server side is <see cref="LoopbackTlsCacheListener"/>,
/// not the BackFiller listener. No RabbitMQ, no Article Work RPC.
/// </para>
/// <para>
/// Workers are closed-loop. Worker <c>w</c> of <c>c</c> uses only Message-IDs <c>w, w + c, w + 2c, …</c>, so no id is in
/// flight twice and the listener's per-id command timestamp splits each success into pre-transfer (admission, pool
/// wait, connect/TLS/greeting when new, command write) and transfer (response read, destuff, materialize).
/// </para>
/// <para>
/// Output: one summary line per scenario on the test output and a JSON file in
/// <c>VECTORNNTP_BACKFILLER_NNTP_PERF_OUTPUT</c> (default: a temp directory). Corpus: <c>VECTORNNTP_BACKFILLER_NNTP_PERF_CORPUS</c>,
/// else the nearest <c>.artifacts/Articles</c> above the test binary; synthetic articles replace a missing corpus.
/// </para>
/// </remarks>
public sealed class BackFillerNntpLiveDataPlaneBench
{
    public const string EnableEnvironmentVariable = "VECTORNNTP_BACKFILLER_NNTP_PERF";
    public const string OutputEnvironmentVariable = "VECTORNNTP_BACKFILLER_NNTP_PERF_OUTPUT";
    public const string CorpusEnvironmentVariable = "VECTORNNTP_BACKFILLER_NNTP_PERF_CORPUS";

    private const string Host = "backfiller.test";
    private const string ParserHost = "nntpd.test";

    private readonly ITestOutputHelper _output;

    public BackFillerNntpLiveDataPlaneBench(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task LiveTlsDataPlane_ColdReuseAndScaledPool_WhenEnabled()
    {
        if (!string.Equals(Environment.GetEnvironmentVariable(EnableEnvironmentVariable), "1", StringComparison.Ordinal))
        {
            return;
        }

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        budget.CancelAfter(TimeSpan.FromMinutes(30));
        using var certificate = VatpTestCertificates.CreateServerCertificate(Host);
        await using var listener = new LoopbackTlsCacheListener(certificate);

        var corpus = ResolveCorpusDirectory();
        var small = SizeClass.Synthetic("small-1KiB", 1024, 256, listener);
        var medium = SizeClass.FromCorpus("medium-750KiB-class", corpus, 700_000, 800_000, 256, listener)
            ?? SizeClass.Synthetic("medium-750KiB-class", 750 * 1024, 256, listener);
        var large = SizeClass.FromCorpus("large-2MiB-class", corpus, 1_500_000, ArticleResourceLimits.MaxArticleBytes, 32, listener)
            ?? SizeClass.Synthetic("large-2MiB-class", 2 * 1024 * 1024, 32, listener);
        var xlarge = SizeClass.Synthetic("xlarge-4MiB", 4 * 1024 * 1024, 8, listener);
        listener.Start();

        var defaults = Options();
        var pending512 = Options(pending: 512);
        var wide = Options(perEndpoint: 256, pending: 512);
        Scenario[] scenarios =
        [
            new("warmup-reuse-small", "warmup", Mode.Pooled, small, 1, 500, defaults),
            new("warmup-cold-small", "warmup", Mode.Cold, small, 1, 20, defaults),
            new("warmup-pool-medium", "warmup", Mode.Pooled, medium, 4, 40, defaults),

            new("A1-cold-small", "A-cold", Mode.Cold, small, 1, 1000, defaults),
            new("A2-cold-medium", "A-cold", Mode.Cold, medium, 1, 300, defaults),
            new("A3-cold-large", "A-cold", Mode.Cold, large, 1, 4 * large.Articles.Length, defaults),
            new("A4-cold-medium-c10", "A-cold", Mode.Cold, medium, 10, 1000, defaults),

            new("B1-reuse-small", "B-reuse", Mode.Pooled, small, 1, 20_000, defaults),
            new("B2-reuse-medium", "B-reuse", Mode.Pooled, medium, 1, 2000, defaults),
            new("B3-reuse-large", "B-reuse", Mode.Pooled, large, 1, 10 * large.Articles.Length, defaults),
            new("B4-reuse-xlarge", "B-reuse", Mode.Pooled, xlarge, 1, 100, defaults),

            new("C-small-c10", "C-scaled-defaults", Mode.Pooled, small, 10, 100_000, defaults),
            new("C-small-c50", "C-scaled-defaults", Mode.Pooled, small, 50, 100_000, defaults),
            new("C-small-c100", "C-scaled-defaults", Mode.Pooled, small, 100, 100_000, defaults),
            new("C-small-c250", "C-scaled-defaults", Mode.Pooled, small, 250, 125_000, defaults),
            new("C-medium-c10", "C-scaled-defaults", Mode.Pooled, medium, 10, 5000, defaults),
            new("C-medium-c50", "C-scaled-defaults", Mode.Pooled, medium, 50, 10_000, defaults),
            new("C-medium-c100", "C-scaled-defaults", Mode.Pooled, medium, 100, 10_000, defaults),
            new("C-medium-c250", "C-scaled-defaults", Mode.Pooled, medium, 250, 10_000, defaults),
            new("C-large-c10", "C-scaled-defaults", Mode.Pooled, large, 10, 1000, defaults),
            new("C-large-c" + (large.Articles.Length - 1).ToString(CultureInfo.InvariantCulture), "C-scaled-defaults", Mode.Pooled, large, large.Articles.Length - 1, 60 * (large.Articles.Length - 1), defaults),
            new("C-xlarge-c8", "C-scaled-defaults", Mode.Pooled, xlarge, 8, 400, defaults),

            new("C2-small-c100", "C2-scaled-pending512", Mode.Pooled, small, 100, 100_000, pending512),
            new("C2-small-c250", "C2-scaled-pending512", Mode.Pooled, small, 250, 125_000, pending512),
            new("C2-medium-c100", "C2-scaled-pending512", Mode.Pooled, medium, 100, 10_000, pending512),
            new("C2-medium-c250", "C2-scaled-pending512", Mode.Pooled, medium, 250, 10_000, pending512),

            new("C3-medium-c100-256conn", "C3-scaled-256conn", Mode.Pooled, medium, 100, 10_000, wide),
            new("C3-medium-c250-256conn", "C3-scaled-256conn", Mode.Pooled, medium, 250, 10_000, wide),
        ];

        var results = new List<ScenarioResult>(scenarios.Length);
        foreach (var scenario in scenarios)
        {
            var result = await RunScenarioAsync(scenario, listener, budget.Token);
            results.Add(result);
            _output.WriteLine(result.SummaryLine());
        }

        var path = WriteJson(results, listener, corpus, [small, medium, large, xlarge]);
        _output.WriteLine("json=" + path + " tls=" + listener.NegotiatedProtocol + " " + listener.NegotiatedCipherSuite);

        var problems = new List<string>();
        foreach (var r in results)
        {
            if (r.Corrupt != 0)
            {
                problems.Add(r.Scenario.Id + ": corrupt=" + r.Corrupt);
            }

            if (r.DeadlineExceeded != 0 || r.DeadlineTriggered != 0)
            {
                problems.Add(r.Scenario.Id + ": deadline exceeded=" + r.DeadlineExceeded + " triggered=" + r.DeadlineTriggered);
            }

            if (r.EstablishFailures != 0 || r.ServerHandshakeFailures != 0 || r.NotFound != 0 || r.Cancelled != 0)
            {
                problems.Add(r.Scenario.Id + ": establishFailures=" + r.EstablishFailures + " serverHandshakeFailures="
                    + r.ServerHandshakeFailures + " notFound=" + r.NotFound + " cancelled=" + r.Cancelled);
            }

            if (r.Scenario.Mode == Mode.Cold && (r.Established != r.Requests || r.Success != r.Requests))
            {
                problems.Add(r.Scenario.Id + ": cold run established=" + r.Established + " success=" + r.Success);
            }

            if (r.Scenario.Mode == Mode.Pooled && r.Scenario.Concurrency == 1 && (r.Established != 1 || r.Success != r.Requests))
            {
                problems.Add(r.Scenario.Id + ": sequential reuse established=" + r.Established + " success=" + r.Success);
            }

            if (r.Scenario.Options.MaxPendingPerEndpoint >= r.Scenario.Concurrency && r.Temporary != 0)
            {
                problems.Add(r.Scenario.Id + ": temporary=" + r.Temporary + " with pending bound >= concurrency");
            }
        }

        Assert.Empty(problems);
    }

    private static async Task<ScenarioResult> RunScenarioAsync(
        Scenario scenario,
        LoopbackTlsCacheListener listener,
        CancellationToken cancellationToken)
    {
        var c = scenario.Concurrency;
        var articles = scenario.Size.Articles;
        if (c > articles.Length)
        {
            throw new InvalidOperationException(scenario.Id + ": concurrency exceeds distinct Message-IDs.");
        }

        var perWorker = scenario.Requests / c;
        var n = perWorker * c;
        var perSet = Math.Max(1, articles.Length / c);
        var started = new long[n];
        var commanded = new long[n];
        var ended = new long[n];
        var kinds = new BackFillerNntpFetchKind[n];
        var elapsedTicks = new long[n];
        var expired = new bool[n];
        var triggered = new bool[n];
        long canonicalBytes = 0;
        var corrupt = 0;
        long coldEstablished = 0;
        long coldReused = 0;
        long coldRetired = 0;
        long coldFailures = 0;
        long coldSaturated = 0;
        var details = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var port = listener.Port;

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        var server0 = listener.Snapshot();
        var gen0 = GC.CollectionCount(0);
        var gen1 = GC.CollectionCount(1);
        var gen2 = GC.CollectionCount(2);
        var allocated0 = GC.GetTotalAllocatedBytes(precise: true);
        using var process = Process.GetCurrentProcess();
        var cpu0 = process.TotalProcessorTime;

        BackFillerNntpConnectionManager? shared = null;
        BackFillerNntpArticleClient? sharedClient = null;
        if (scenario.Mode == Mode.Pooled)
        {
            shared = NewManager(scenario.Options);
            await shared.StartAsync(cancellationToken);
            sharedClient = new BackFillerNntpArticleClient(shared, NullLogger<BackFillerNntpArticleClient>.Instance);
        }

        var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workers = new Task[c];
        for (var w = 0; w < c; w++)
        {
            var worker = w;
            workers[w] = Task.Run(() => WorkerAsync(worker), cancellationToken);
        }

        var wallStart = Stopwatch.GetTimestamp();
        go.SetResult();
        await Task.WhenAll(workers);
        var wall = Stopwatch.GetElapsedTime(wallStart);

        var cpu = process.TotalProcessorTime - cpu0;
        process.Refresh();
        var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocated0;
        var server = listener.Snapshot();
        var handshakes = listener.HandshakesSince(server0.Handshakes);
        BackFillerNntpPoolSnapshot pool;
        if (shared is not null)
        {
            pool = shared.GetSnapshot();
            await shared.StopAsync(cancellationToken);
            await shared.DisposeAsync();
        }
        else
        {
            pool = new BackFillerNntpPoolSnapshot(0, 0, 0, 0, coldEstablished, coldReused, coldRetired, coldFailures, coldSaturated);
        }

        var latency = new List<double>(n);
        var preTransfer = new List<double>(n);
        var transfer = new List<double>(n);
        var correlationInvalid = 0;
        long maxElapsedTicks = 0;
        int success = 0, notFound = 0, temporary = 0, cancelled = 0, exceeded = 0, deadlineTriggered = 0;
        for (var i = 0; i < n; i++)
        {
            maxElapsedTicks = Math.Max(maxElapsedTicks, elapsedTicks[i]);
            if (TimeSpan.FromTicks(elapsedTicks[i]) > ArticleWorkRetrievalDeadline.HardLimit || expired[i])
            {
                exceeded++;
            }

            if (triggered[i])
            {
                deadlineTriggered++;
            }

            switch (kinds[i])
            {
                case BackFillerNntpFetchKind.Success:
                    success++;
                    latency.Add(Milliseconds(started[i], ended[i]));
                    if (commanded[i] >= started[i] && commanded[i] <= ended[i])
                    {
                        preTransfer.Add(Milliseconds(started[i], commanded[i]));
                        transfer.Add(Milliseconds(commanded[i], ended[i]));
                    }
                    else
                    {
                        correlationInvalid++;
                    }

                    break;
                case BackFillerNntpFetchKind.NotFound:
                    notFound++;
                    break;
                case BackFillerNntpFetchKind.Temporary:
                    temporary++;
                    break;
                default:
                    cancelled++;
                    break;
            }
        }

        return new ScenarioResult
        {
            Scenario = scenario,
            Requests = n,
            Success = success,
            NotFound = notFound,
            Temporary = temporary,
            Cancelled = cancelled,
            Corrupt = corrupt,
            TemporaryDetails = new Dictionary<string, int>(details, StringComparer.Ordinal),
            Latency = Distribution.Of(latency),
            PreTransfer = Distribution.Of(preTransfer),
            Transfer = Distribution.Of(transfer),
            CorrelationInvalid = correlationInvalid,
            Established = pool.EstablishedTotal,
            Reused = pool.ReusedTotal,
            Retired = pool.RetiredTotal,
            EstablishFailures = pool.EstablishFailuresTotal,
            Saturated = pool.SaturatedTotal,
            EndConnections = pool.Connections,
            EndIdle = pool.Idle,
            ServerAccepted = server.Accepted - server0.Accepted,
            ServerHandshakes = server.Handshakes - server0.Handshakes,
            ServerHandshakeFailures = server.HandshakeFailures - server0.HandshakeFailures,
            ServerCommands = server.Commands - server0.Commands,
            WireBytes = server.BytesSent - server0.BytesSent,
            ServerHandshakeMs = Distribution.Of([.. handshakes.Select(static h => Milliseconds(h.Started, h.Completed))]),
            LastHandshakeCompletedMs = handshakes.Length == 0 ? 0 : handshakes.Max(h => Milliseconds(wallStart, h.Completed)),
            CanonicalBytes = canonicalBytes,
            WallSeconds = wall.TotalSeconds,
            DeadlineExceeded = exceeded,
            DeadlineTriggered = deadlineTriggered,
            MaxElapsedMs = TimeSpan.FromTicks(maxElapsedTicks).TotalMilliseconds,
            AllocatedBytes = allocated,
            Gen0 = GC.CollectionCount(0) - gen0,
            Gen1 = GC.CollectionCount(1) - gen1,
            Gen2 = GC.CollectionCount(2) - gen2,
            CpuMs = cpu.TotalMilliseconds,
            WorkingSetMiB = process.WorkingSet64 / (1024.0 * 1024.0),
        };

        async Task WorkerAsync(int worker)
        {
            await go.Task;
            var parser = new NntpArticleParser(ParserHost);
            for (var j = 0; j < perWorker; j++)
            {
                var slot = (worker * perWorker) + j;
                var article = articles[worker + (c * (j % perSet))];
                BackFillerNntpConnectionManager? coldManager = null;
                var client = sharedClient;
                if (client is null)
                {
                    coldManager = NewManager(scenario.Options);
                    client = new BackFillerNntpArticleClient(coldManager, NullLogger<BackFillerNntpArticleClient>.Instance);
                }

                try
                {
                    BackFillerNntpFetchResult result;
                    using (var deadline = ArticleWorkRetrievalDeadline.Start(TimeProvider.System, cancellationToken))
                    {
                        started[slot] = Stopwatch.GetTimestamp();
                        result = await client.FetchArticleAsync(
                            Host,
                            port,
                            article.MessageId,
                            article.ArtId,
                            parser,
                            deadline.Token);
                        ended[slot] = Stopwatch.GetTimestamp();
                        elapsedTicks[slot] = deadline.Elapsed.Ticks;
                        expired[slot] = deadline.IsExpired;
                        triggered[slot] = deadline.WasDeadlineTriggered;
                    }

                    kinds[slot] = result.Kind;
                    if (result.Kind == BackFillerNntpFetchKind.Success)
                    {
                        commanded[slot] = listener.LastCommandTimestamp(article.ListenerIndex);
                        Interlocked.Add(ref canonicalBytes, result.Record.ArtSize);
                        if (!result.Record.ArtData.Span.SequenceEqual(article.ArtData.Span))
                        {
                            Interlocked.Increment(ref corrupt);
                        }
                    }
                    else
                    {
                        details.AddOrUpdate(result.Detail ?? result.Kind.ToString(), 1, static (_, count) => count + 1);
                    }
                }
                finally
                {
                    if (coldManager is not null)
                    {
                        var snapshot = coldManager.GetSnapshot();
                        Interlocked.Add(ref coldEstablished, snapshot.EstablishedTotal);
                        Interlocked.Add(ref coldReused, snapshot.ReusedTotal);
                        Interlocked.Add(ref coldFailures, snapshot.EstablishFailuresTotal);
                        Interlocked.Add(ref coldSaturated, snapshot.SaturatedTotal);
                        await coldManager.DisposeAsync();
                        Interlocked.Add(ref coldRetired, coldManager.GetSnapshot().RetiredTotal);
                    }
                }
            }
        }
    }

    private static BackFillerNntpConnectionManager NewManager(BackFillerNntpOptions options) =>
        new(NullLogger<BackFillerNntpConnectionManager>.Instance, options, TimeProvider.System)
        {
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
            TestTcpConnectHost = "127.0.0.1",
        };

    /// <summary>Production defaults except the two pool bounds the scaling scenarios vary.</summary>
    private static BackFillerNntpOptions Options(
        int perEndpoint = BackFillerNntpOptions.DefaultMaxConnectionsPerEndpoint,
        int pending = BackFillerNntpOptions.DefaultMaxPendingPerEndpoint) =>
        new()
        {
            MaxConnectionsPerEndpoint = perEndpoint,
            MaxConnectionsPerProcess = Math.Max(BackFillerNntpOptions.DefaultMaxConnectionsPerProcess, perEndpoint),
            MaxPendingPerEndpoint = pending,
        };

    private static double Milliseconds(long from, long to) => Stopwatch.GetElapsedTime(from, to).TotalMilliseconds;

    private static string? ResolveCorpusDirectory()
    {
        var configured = Environment.GetEnvironmentVariable(CorpusEnvironmentVariable);
        if (!string.IsNullOrWhiteSpace(configured))
        {
            return Directory.Exists(configured) ? configured : null;
        }

        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            var candidate = Path.Combine(directory.FullName, ".artifacts", "Articles");
            if (Directory.Exists(candidate))
            {
                return candidate;
            }
        }

        return null;
    }

    private static string WriteJson(
        List<ScenarioResult> results,
        LoopbackTlsCacheListener listener,
        string? corpus,
        SizeClass[] sizes)
    {
        var directory = Environment.GetEnvironmentVariable(OutputEnvironmentVariable);
        if (string.IsNullOrWhiteSpace(directory))
        {
            directory = Path.Combine(Path.GetTempPath(), "vectornntp-backfiller-nntp-perf");
        }

        Directory.CreateDirectory(directory);
        var path = Path.Combine(
            directory,
            "live-data-plane-" + DateTime.UtcNow.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture) + ".json");
        using var stream = File.Create(path);
        using var json = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = true });
        json.WriteStartObject();
        json.WriteString("generatedUtc", DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture));
        json.WriteStartObject("environment");
        json.WriteString("os", RuntimeInformation.OSDescription);
        json.WriteString("framework", RuntimeInformation.FrameworkDescription);
        json.WriteString("architecture", RuntimeInformation.ProcessArchitecture.ToString());
        json.WriteNumber("logicalProcessors", Environment.ProcessorCount);
        json.WriteBoolean("serverGc", GCSettings.IsServerGC);
        json.WriteString("gcLatencyMode", GCSettings.LatencyMode.ToString());
        json.WriteNumber("stopwatchFrequency", Stopwatch.Frequency);
#if DEBUG
        json.WriteString("configuration", "Debug");
#else
        json.WriteString("configuration", "Release");
#endif
        json.WriteString("tlsProtocol", listener.NegotiatedProtocol.ToString());
        json.WriteString("tlsCipherSuite", listener.NegotiatedCipherSuite.ToString());
        json.WriteString("transport", "loopback TCP 127.0.0.1, NoDelay, TLS server SslStream + self-signed RSA-2048 cert, client production BackFillerNntpConnection");
        json.WriteString("corpus", corpus is null ? "none (synthetic)" : Path.GetFileName(Path.TrimEndingDirectorySeparator(corpus)));
        json.WriteNumber("hardLimitSeconds", ArticleWorkRetrievalDeadline.HardLimit.TotalSeconds);
        json.WriteEndObject();

        json.WriteStartArray("sizeClasses");
        foreach (var size in sizes)
        {
            json.WriteStartObject();
            json.WriteString("name", size.Name);
            json.WriteString("source", size.Source);
            json.WriteNumber("distinctArticles", size.Articles.Length);
            json.WriteNumber("canonicalBytesMean", Math.Round(size.Articles.Average(static a => a.ArtData.Length)));
            json.WriteNumber("canonicalBytesMin", size.Articles.Min(static a => a.ArtData.Length));
            json.WriteNumber("canonicalBytesMax", size.Articles.Max(static a => a.ArtData.Length));
            json.WriteNumber("wireResponseBytesMean", Math.Round(size.Articles.Average(static a => a.WireBytes)));
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteStartArray("scenarios");
        foreach (var result in results)
        {
            result.Write(json);
        }

        json.WriteEndArray();
        json.WriteEndObject();
        json.Flush();
        return path;
    }

    private enum Mode
    {
        /// <summary>A new manager (so a new TCP + TLS connection) for every retrieval.</summary>
        Cold,

        /// <summary>One manager for the whole scenario; the pool grows on demand and reuses idle connections.</summary>
        Pooled,
    }

    private sealed record Scenario(
        string Id,
        string Group,
        Mode Mode,
        SizeClass Size,
        int Concurrency,
        int Requests,
        BackFillerNntpOptions Options);

    /// <summary>One retrievable article: request identity, expected canonical bytes, and its listener index.</summary>
    private sealed record BenchArticle(byte[] MessageId, ArticleId ArtId, ReadOnlyMemory<byte> ArtData, int ListenerIndex, int WireBytes);

    private sealed record SizeClass(string Name, string Source, BenchArticle[] Articles)
    {
        public static SizeClass Synthetic(string name, int bodyBytes, int count, LoopbackTlsCacheListener listener)
        {
            var parser = new NntpArticleParser(ParserHost);
            var body = SyntheticBody(bodyBytes);
            var articles = new List<BenchArticle>(count);
            for (var i = 0; i < count; i++)
            {
                var messageId = "<bench-" + name + "-" + i.ToString(CultureInfo.InvariantCulture) + "@perf.example.test>";
                var created = ArticleRecordFactory.TryCreate(parser, Encoding.ASCII.GetBytes(CanonicalArticleText.Destuffed(messageId, body)));
                Assert.True(created.IsAccepted, created.ParseFailure + " " + created.MaterializeFailure);
                if (Register(created.Record, listener) is { } article)
                {
                    articles.Add(article);
                }
            }

            return new SizeClass(name, "synthetic", [.. articles]);
        }

        public static SizeClass? FromCorpus(
            string name,
            string? corpus,
            long minBytes,
            long maxBytes,
            int count,
            LoopbackTlsCacheListener listener)
        {
            if (corpus is null)
            {
                return null;
            }

            var files = new DirectoryInfo(corpus)
                .EnumerateFiles("*", SearchOption.AllDirectories)
                .Where(f => f.Length >= minBytes && f.Length <= maxBytes)
                .OrderBy(static f => f.FullName, StringComparer.Ordinal);
            var parser = new NntpArticleParser(ParserHost);
            var articles = new List<BenchArticle>(count);
            foreach (var file in files)
            {
                var created = ArticleRecordFactory.TryCreate(parser, CrlfOnly(File.ReadAllBytes(file.FullName)));
                if (created.IsAccepted
                    && CanonicalArticleFraming.Analyze(created.Record.ArtData.Span).IsFrameable
                    && Register(created.Record, listener) is { } article)
                {
                    articles.Add(article);
                    if (articles.Count == count)
                    {
                        break;
                    }
                }
            }

            return articles.Count == 0 ? null : new SizeClass(name, "corpus .artifacts/Articles (bare LF -> CRLF)", [.. articles]);
        }

        /// <summary>
        /// Inserts CR before every bare LF. The local corpus files carry one bare LF after <c>Path:</c>; such a record is
        /// accepted by the factory but is not frameable for listener delivery.
        /// </summary>
        private static byte[] CrlfOnly(byte[] article)
        {
            var bare = 0;
            for (var i = 0; i < article.Length; i++)
            {
                if (article[i] == (byte)'\n' && (i == 0 || article[i - 1] != (byte)'\r'))
                {
                    bare++;
                }
            }

            if (bare == 0)
            {
                return article;
            }

            var fixedUp = new byte[article.Length + bare];
            var o = 0;
            for (var i = 0; i < article.Length; i++)
            {
                if (article[i] == (byte)'\n' && (i == 0 || article[i - 1] != (byte)'\r'))
                {
                    fixedUp[o++] = (byte)'\r';
                }

                fixedUp[o++] = article[i];
            }

            return fixedUp;
        }

        private static BenchArticle? Register(ArticleRecord record, LoopbackTlsCacheListener listener)
        {
            var messageId = record.MessageId.ToArray();
            var text = Encoding.ASCII.GetString(messageId);
            byte[] response =
            [
                .. Encoding.ASCII.GetBytes("220 0 " + text + " article follows\r\n"),
                .. ScriptedCacheListener.ListenerWireImage(record),
                .. ".\r\n"u8,
            ];
            var index = listener.Register(text, response);
            return index < 0 ? null : new BenchArticle(messageId, record.ArtId, record.ArtData, index, response.Length);
        }

        /// <summary>Deterministic 128-column ASCII lines; every 64th line starts with a dot so stuffing is exercised.</summary>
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
    }

    /// <summary>Nearest-rank percentiles in milliseconds.</summary>
    private readonly record struct Distribution(int Count, double Mean, double P50, double P95, double P99, double Max)
    {
        public static Distribution Of(List<double> values)
        {
            if (values.Count == 0)
            {
                return default;
            }

            values.Sort();
            return new Distribution(
                values.Count,
                values.Average(),
                Rank(values, 0.50),
                Rank(values, 0.95),
                Rank(values, 0.99),
                values[^1]);
        }

        public void Write(Utf8JsonWriter json, string name)
        {
            json.WriteStartObject(name);
            json.WriteNumber("count", Count);
            json.WriteNumber("mean", Math.Round(Mean, 3));
            json.WriteNumber("p50", Math.Round(P50, 3));
            json.WriteNumber("p95", Math.Round(P95, 3));
            json.WriteNumber("p99", Math.Round(P99, 3));
            json.WriteNumber("max", Math.Round(Max, 3));
            json.WriteEndObject();
        }

        private static double Rank(List<double> sorted, double percentile) =>
            sorted[Math.Clamp((int)Math.Ceiling(percentile * sorted.Count) - 1, 0, sorted.Count - 1)];
    }

    private sealed class ScenarioResult
    {
        public required Scenario Scenario { get; init; }
        public int Requests { get; init; }
        public int Success { get; init; }
        public int NotFound { get; init; }
        public int Temporary { get; init; }
        public int Cancelled { get; init; }
        public int Corrupt { get; init; }
        public required Dictionary<string, int> TemporaryDetails { get; init; }
        public Distribution Latency { get; init; }
        public Distribution PreTransfer { get; init; }
        public Distribution Transfer { get; init; }
        public int CorrelationInvalid { get; init; }
        public long Established { get; init; }
        public long Reused { get; init; }
        public long Retired { get; init; }
        public long EstablishFailures { get; init; }
        public long Saturated { get; init; }
        public int EndConnections { get; init; }
        public int EndIdle { get; init; }
        public int ServerAccepted { get; init; }
        public int ServerHandshakes { get; init; }
        public int ServerHandshakeFailures { get; init; }
        public long ServerCommands { get; init; }
        public long WireBytes { get; init; }
        public Distribution ServerHandshakeMs { get; init; }
        public double LastHandshakeCompletedMs { get; init; }
        public long CanonicalBytes { get; init; }
        public double WallSeconds { get; init; }
        public int DeadlineExceeded { get; init; }
        public int DeadlineTriggered { get; init; }
        public double MaxElapsedMs { get; init; }
        public long AllocatedBytes { get; init; }
        public int Gen0 { get; init; }
        public int Gen1 { get; init; }
        public int Gen2 { get; init; }
        public double CpuMs { get; init; }
        public double WorkingSetMiB { get; init; }

        private double ArticlesPerSecond => Success / WallSeconds;

        private double CanonicalMiBps => CanonicalBytes / (1024.0 * 1024.0) / WallSeconds;

        private double ArticleBytesMean => Scenario.Size.Articles.Average(static a => a.ArtData.Length);

        public string SummaryLine() => string.Create(
            CultureInfo.InvariantCulture,
            $"{Scenario.Id,-26} c={Scenario.Concurrency,-3} n={Requests,-6} ok={Success,-6} tmp={Temporary,-5} " +
            $"lat p50={Latency.P50:F2} p95={Latency.P95:F2} p99={Latency.P99:F2} max={Latency.Max:F2} ms " +
            $"pre p50={PreTransfer.P50:F2} p99={PreTransfer.P99:F2} xfer p50={Transfer.P50:F2} p99={Transfer.P99:F2} " +
            $"est={Established} reused={Reused} hs={ServerHandshakes} art/s={ArticlesPerSecond:F0} MiB/s={CanonicalMiBps:F1} " +
            $"alloc/art={AllocatedBytes / Math.Max(1, Requests) / 1024.0:F1}KiB cpu/art={CpuMs / Math.Max(1, Requests):F3}ms " +
            $"gc={Gen0}/{Gen1}/{Gen2} wall={WallSeconds:F2}s maxElapsed={MaxElapsedMs:F1}ms");

        public void Write(Utf8JsonWriter json)
        {
            json.WriteStartObject();
            json.WriteString("scenario", Scenario.Id);
            json.WriteString("group", Scenario.Group);
            json.WriteString("mode", Scenario.Mode == Mode.Cold ? "new-manager-per-request" : "shared-pool");
            json.WriteString("sizeClass", Scenario.Size.Name);
            json.WriteString("articleSource", Scenario.Size.Source);
            json.WriteNumber("articleBytes", Math.Round(ArticleBytesMean));
            json.WriteNumber("distinctMessageIds", Scenario.Size.Articles.Length);
            json.WriteNumber("concurrency", Scenario.Concurrency);
            json.WriteStartObject("options");
            json.WriteNumber("maxConnectionsPerEndpoint", Scenario.Options.MaxConnectionsPerEndpoint);
            json.WriteNumber("maxConnectionsPerProcess", Scenario.Options.MaxConnectionsPerProcess);
            json.WriteNumber("maxPendingPerEndpoint", Scenario.Options.MaxPendingPerEndpoint);
            json.WriteNumber("maxConcurrentEstablishments", Scenario.Options.MaxConcurrentEstablishments);
            json.WriteNumber("connectTimeoutSeconds", Scenario.Options.ConnectTimeoutSeconds);
            json.WriteNumber("articleIoTimeoutSeconds", Scenario.Options.ArticleIoTimeoutSeconds);
            json.WriteEndObject();
            json.WriteNumber("n", Requests);
            json.WriteNumber("success", Success);
            json.WriteNumber("notFound", NotFound);
            json.WriteNumber("temporary", Temporary);
            json.WriteNumber("cancelled", Cancelled);
            json.WriteNumber("corrupt", Corrupt);
            json.WriteStartObject("temporaryDetails");
            foreach (var (detail, count) in TemporaryDetails.OrderByDescending(static d => d.Value))
            {
                json.WriteNumber(detail, count);
            }

            json.WriteEndObject();
            json.WriteNumber("p50", Math.Round(Latency.P50, 3));
            json.WriteNumber("p95", Math.Round(Latency.P95, 3));
            json.WriteNumber("p99", Math.Round(Latency.P99, 3));
            json.WriteNumber("max", Math.Round(Latency.Max, 3));
            Latency.Write(json, "latencyMs");
            PreTransfer.Write(json, "preTransferMs");
            Transfer.Write(json, "transferMs");
            json.WriteNumber("correlationInvalid", CorrelationInvalid);
            json.WriteNumber("establishedTotal", Established);
            json.WriteNumber("reusedTotal", Reused);
            json.WriteNumber("retiredTotal", Retired);
            json.WriteNumber("establishFailuresTotal", EstablishFailures);
            json.WriteNumber("saturatedTotal", Saturated);
            json.WriteNumber("reuseRatio", Requests == 0 ? 0 : Math.Round((double)Reused / Requests, 4));
            json.WriteNumber("endConnections", EndConnections);
            json.WriteNumber("endIdle", EndIdle);
            json.WriteNumber("serverAccepted", ServerAccepted);
            json.WriteNumber("serverTlsHandshakes", ServerHandshakes);
            json.WriteNumber("serverTlsHandshakeFailures", ServerHandshakeFailures);
            json.WriteNumber("serverArticleCommands", ServerCommands);
            ServerHandshakeMs.Write(json, "serverTlsHandshakeMs");
            json.WriteNumber("lastHandshakeCompletedMs", Math.Round(LastHandshakeCompletedMs, 3));
            json.WriteNumber("bytesTotal", CanonicalBytes);
            json.WriteNumber("wireBytesTotal", WireBytes);
            json.WriteNumber("wallSeconds", Math.Round(WallSeconds, 4));
            json.WriteNumber("articlesPerSec", Math.Round(ArticlesPerSecond, 1));
            json.WriteNumber("miBps", Math.Round(CanonicalMiBps, 2));
            json.WriteNumber("wireMiBps", Math.Round(WireBytes / (1024.0 * 1024.0) / WallSeconds, 2));
            json.WriteStartObject("deadline");
            json.WriteNumber("hardLimitSeconds", ArticleWorkRetrievalDeadline.HardLimit.TotalSeconds);
            json.WriteNumber("exceeded", DeadlineExceeded);
            json.WriteNumber("triggered", DeadlineTriggered);
            json.WriteNumber("maxElapsedMs", Math.Round(MaxElapsedMs, 3));
            json.WriteEndObject();
            json.WriteNumber("allocatedBytesPerRequest", AllocatedBytes / Math.Max(1, Requests));
            json.WriteNumber("allocatedBytesPerCanonicalByte", CanonicalBytes == 0 ? 0 : Math.Round((double)AllocatedBytes / CanonicalBytes, 4));
            json.WriteNumber("gen0", Gen0);
            json.WriteNumber("gen1", Gen1);
            json.WriteNumber("gen2", Gen2);
            json.WriteNumber("processCpuMs", Math.Round(CpuMs, 1));
            json.WriteNumber("processCpuMsPerRequest", Math.Round(CpuMs / Math.Max(1, Requests), 4));
            json.WriteNumber("processCpuUtilisationOfAllCores", Math.Round(CpuMs / 1000.0 / WallSeconds / Environment.ProcessorCount, 4));
            json.WriteNumber("workingSetMiB", Math.Round(WorkingSetMiB, 1));
            json.WriteEndObject();
        }
    }
}
