using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.NetworkInformation;
using System.Text;
using System.Text.Json;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.Tests.Phase5;
using VectorNNTPD.ReaderService.Tests.Scale;

namespace VectorNNTPD.ReaderService.Tests.Phase9;

/// <summary>
/// Opt-in Phase 9 capacity characterisation against the user-managed BackFiller and real providers.
/// Gated by <c>VECTORNNTPD_PHASE9_CAPACITY=1</c>. Does not start or stop BackFiller.
/// </summary>
public sealed class Phase9CapacityBench
{
    public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE9_CAPACITY";
    public const string ScenarioEnvironmentVariable = "VECTORNNTPD_PHASE9_SCENARIO";
    public const string OutputEnvironmentVariable = "VECTORNNTPD_PHASE9_OUTPUT";
    public const string KnownGoodEnvironmentVariable = "VECTORNNTPD_PHASE9_KNOWN_GOOD";
    public const string MaxConcurrencyEnvironmentVariable = "VECTORNNTPD_PHASE9_MAX_CONCURRENCY";
    public const string MaxTotalEnvironmentVariable = "VECTORNNTPD_PHASE9_MAX_TOTAL";
    public const string ReadyStopEnvironmentVariable = "VECTORNNTPD_PHASE9_READY_STOP";

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    private readonly ITestOutputHelper _output;

    public Phase9CapacityBench(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task Phase9_capacity_scenarios_when_enabled()
    {
        if (!string.Equals(
                Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                "1",
                StringComparison.Ordinal))
        {
            return;
        }

        var scenario = (Environment.GetEnvironmentVariable(ScenarioEnvironmentVariable) ?? "CURVE")
            .ToUpperInvariant();
        var outDir = ResolveOutputDir();
        Directory.CreateDirectory(outDir);

        var preflight = await RequireLiveCapacityOrThrowAsync();
        await using var host = await Phase5RealReaderHost.StartAsync(CancellationToken.None);
        _output.WriteLine(
            $"Phase9 Reader {host.Host}:{host.Port} scenario={scenario} consumersG={preflight.ConsumersGiganews} E={preflight.ConsumersEweka}");

        object result = scenario switch
        {
            "CURVE" or "BASELINE" => await RunConcurrencyCurveAsync(host, CancellationToken.None),
            "OVERLOAD" => await RunOverloadAsync(host, CancellationToken.None),
            "RECOVERY" => await RunRecoveryAsync(host, CancellationToken.None),
            "READER" => await RunReaderSaturationAsync(host, CancellationToken.None),
            _ => throw new InvalidOperationException("Unknown VECTORNNTPD_PHASE9_SCENARIO: " + scenario),
        };

        var envelope = new
        {
            Scenario = scenario,
            Mode = "phase9-live-capacity",
            CapturedUtc = DateTimeOffset.UtcNow,
            Preflight = preflight,
            ReaderPoolDefaults = new
            {
                BackFillerNntpOptions.DefaultMaxConnectionsPerEndpoint,
                BackFillerNntpOptions.DefaultMaxConnectionsPerProcess,
                BackFillerNntpOptions.DefaultMaxPendingPerEndpoint,
                BackFillerNntpOptions.DefaultConnectTimeoutSeconds,
                AbsoluteDeadlineSeconds = 30,
            },
            Safety = new
            {
                MaxConcurrency = ReadInt(MaxConcurrencyEnvironmentVariable, 64),
                MaxTotal = ReadInt(MaxTotalEnvironmentVariable, 240),
                ReadyStop = ReadInt(ReadyStopEnvironmentVariable, 200),
            },
            Result = result,
        };

        var path = Path.Join(outDir, $"scenario-{scenario.ToLowerInvariant()}-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(envelope, JsonOptions));
        WriteCsv(outDir, scenario, result);
        _output.WriteLine("Wrote " + path);
    }

    private async Task<object> RunConcurrencyCurveAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var maxConc = ReadInt(MaxConcurrencyEnvironmentVariable, 64);
        var maxTotal = ReadInt(MaxTotalEnvironmentVariable, 240);
        // Fewer stages with RetentionTtl cool-downs between them (31s each) keep provider load bounded.
        var stages = new[] { 1, 4, 8, 16, 32 }
            .Where(c => c <= maxConc)
            .ToArray();
        if (stages.Length == 0)
        {
            stages = [1];
        }

        var ids = LoadKnownGood(Math.Min(maxTotal, Math.Max(stages[^1] * 3, 48)));
        Assert.True(ids.Count >= stages[^1], "Need enough known-good Message-IDs for the largest stage.");

        var stageResults = new List<object>();
        var totalUsed = 0;
        var offset = 0;
        var first = true;
        foreach (var concurrency in stages)
        {
            if (totalUsed + concurrency > maxTotal)
            {
                break;
            }

            // Expire retention so each stage forces remote retrieval instead of CacheListener hits on warm articles.
            if (!first)
            {
                _output.WriteLine("Cooling down 31s past RetentionTtl before concurrency=" + concurrency);
                await Task.Delay(TimeSpan.FromSeconds(31), ct);
            }

            first = false;
            var batch = TakeUniqueOrWrap(ids, ref offset, concurrency);
            var stage = await RunBurstAsync(host, batch, concurrency, sampleMs: 50, ct);
            stageResults.Add(stage);
            totalUsed += concurrency;

            if (((dynamic)stage).SafetyStop == true)
            {
                _output.WriteLine("Safety stop after concurrency=" + concurrency);
                break;
            }
        }

        return new
        {
            Scenario = "CURVE",
            Name = "Progressive concurrency curve (live upstream)",
            Stages = stageResults,
            TotalRequests = totalUsed,
        };
    }

    private async Task<object> RunOverloadAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var maxConc = Math.Min(ReadInt(MaxConcurrencyEnvironmentVariable, 64), 48);
        var waves = Math.Min(2, Math.Max(1, ReadInt(MaxTotalEnvironmentVariable, 240) / Math.Max(maxConc, 1)));
        var ids = LoadKnownGood(Math.Max(maxConc, 32));
        Assert.True(ids.Count >= 8, "OVERLOAD needs known-good Message-IDs.");

        var waveResults = new List<object>();
        var offset = 0;
        for (var w = 0; w < waves; w++)
        {
            if (w > 0)
            {
                _output.WriteLine("OVERLOAD cool-down 31s before wave " + (w + 1));
                await Task.Delay(TimeSpan.FromSeconds(31), ct);
            }

            var batch = TakeWrap(ids, ref offset, maxConc);
            var wave = await RunBurstAsync(host, batch, maxConc, sampleMs: 25, ct);
            waveResults.Add(wave);
            if (((dynamic)wave).SafetyStop == true)
            {
                break;
            }
        }

        return new
        {
            Scenario = "OVERLOAD",
            Name = "Sustained above-baseline bursts within safety budget",
            WaveConcurrency = maxConc,
            Waves = waveResults,
        };
    }

    private async Task<object> RunRecoveryAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var high = Math.Min(ReadInt(MaxConcurrencyEnvironmentVariable, 64), 32);
        var ids = LoadKnownGood(high * 2 + 8);
        Assert.True(ids.Count >= high + 4, "RECOVERY needs known-good Message-IDs.");

        var offset = 0;
        var overload = await RunBurstAsync(host, TakeWrap(ids, ref offset, high), high, sampleMs: 100, ct);
        await Task.Delay(TimeSpan.FromSeconds(3), ct);
        var baseline = await RunBurstAsync(host, TakeWrap(ids, ref offset, 4), 4, sampleMs: 200, ct);
        var queues = await SampleQueuesAsync();

        return new
        {
            Scenario = "RECOVERY",
            Name = "High burst then low concurrency recovery",
            OverloadBurst = overload,
            PostReductionBurst = baseline,
            QueuesAfter = queues,
            PoolAfter = Snapshot(host),
        };
    }

    private async Task<object> RunReaderSaturationAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        // Pool pressure without multiplying upstream: reuse a small ID set after short delays.
        var ids = LoadKnownGood(16);
        Assert.True(ids.Count >= 8, "READER scenario needs known-good Message-IDs.");
        var stages = new List<object>();
        foreach (var concurrency in new[] { 8, 16, 32 })
        {
            if (concurrency > ReadInt(MaxConcurrencyEnvironmentVariable, 64))
            {
                break;
            }

            var offset = 0;
            var batch = TakeWrap(ids, ref offset, concurrency);
            stages.Add(await RunBurstAsync(host, batch, concurrency, sampleMs: 100, ct));
            await Task.Delay(1500, ct);
        }

        return new
        {
            Scenario = "READER",
            Name = "Reader-side concurrency vs pool snapshot",
            Stages = stages,
            PoolFinal = Snapshot(host),
        };
    }

    private async Task<object> RunBurstAsync(
        Phase5RealReaderHost host,
        IReadOnlyList<string> messageIds,
        int concurrency,
        int sampleMs,
        CancellationToken ct)
    {
        var readyStop = ReadInt(ReadyStopEnvironmentVariable, 200);
        var inFlight = 0;
        var peakInFlight = 0;
        var samples = new ConcurrentBag<object>();
        var safetyStop = false;

        using var sampleCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var sampler = Task.Run(async () =>
        {
            while (!sampleCts.IsCancellationRequested)
            {
                try
                {
                    var q = await SampleQueuesAsync();
                    var pool = Snapshot(host);
                    samples.Add(new
                    {
                        Utc = DateTimeOffset.UtcNow,
                        InFlight = Volatile.Read(ref inFlight),
                        Queues = q,
                        Pool = pool,
                    });
                    if (q.GiganewsReady >= readyStop || q.EwekaReady >= readyStop)
                    {
                        safetyStop = true;
                        await sampleCts.CancelAsync();
                        break;
                    }

                    await Task.Delay(sampleMs, sampleCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }, CancellationToken.None);

        var clients = new NntpScaleClient[messageIds.Count];
        for (var i = 0; i < messageIds.Count; i++)
        {
            clients[i] = await ConnectAuthAsync(host, ct);
        }

        var swAll = Stopwatch.StartNew();
        var tasks = new Task<RequestRow>[messageIds.Count];
        for (var i = 0; i < messageIds.Count; i++)
        {
            var idx = i;
            tasks[idx] = Task.Run(async () =>
            {
                var now = Interlocked.Increment(ref inFlight);
                UpdatePeak(ref peakInFlight, now);
                try
                {
                    return await RetrieveOneAsync(clients[idx], messageIds[idx], ct);
                }
                finally
                {
                    Interlocked.Decrement(ref inFlight);
                }
            }, ct);
        }

        var rows = await Task.WhenAll(tasks);
        swAll.Stop();
        await sampleCts.CancelAsync();
        try
        {
            await sampler;
        }
        catch (OperationCanceledException)
        {
            // Cancellation is the expected outcome of this wait.
        }

        foreach (var client in clients)
        {
            await client.DisposeAsync();
        }

        var latencies = rows.Select(static r => r.LatencyMs).OrderBy(static x => x).ToArray();
        var success = rows.Count(static r => r.Success);
        var temporary = rows.Count(static r => r.Kind == "Temporary");
        var notFound = rows.Count(static r => r.Kind == "NotFound");
        var deadline = rows.Count(static r => r.Kind == "Deadline");
        var elapsedSec = Math.Max(swAll.Elapsed.TotalSeconds, 0.001);
        var peakUnacked = samples
            .Select(static s => ((dynamic)s).Queues)
            .Select(static q => (int)q.GiganewsUnacked + (int)q.EwekaUnacked)
            .DefaultIfEmpty(0)
            .Max();
        var peakReady = samples
            .Select(static s => ((dynamic)s).Queues)
            .Select(static q => (int)q.GiganewsReady + (int)q.EwekaReady)
            .DefaultIfEmpty(0)
            .Max();

        return new
        {
            Concurrency = concurrency,
            Requests = rows.Length,
            Success = success,
            Temporary = temporary,
            NotFound = notFound,
            Deadline = deadline,
            ElapsedSec = elapsedSec,
            CompletionsPerSec = success / elapsedSec,
            PeakCustomerInFlight = peakInFlight,
            PeakRabbitUnacked = peakUnacked,
            PeakRabbitReady = peakReady,
            LatencyMs = new
            {
                P50 = Percentile(latencies, 0.50),
                P95 = Percentile(latencies, 0.95),
                P99 = Percentile(latencies, 0.99),
                Max = latencies.Length == 0 ? 0 : latencies[^1],
            },
            BodyBytes = new
            {
                Min = rows.Length == 0 ? 0 : rows.Min(static r => r.BodyBytes),
                Median = Median(rows.Select(static r => (double)r.BodyBytes).OrderBy(static x => x).ToArray()),
                Max = rows.Length == 0 ? 0 : rows.Max(static r => r.BodyBytes),
            },
            SafetyStop = safetyStop,
            SampleCount = samples.Count,
            Samples = samples.Take(40).ToArray(),
            Rows = rows,
            PoolAfter = Snapshot(host),
        };
    }

    private static void UpdatePeak(ref int peak, int current)
    {
        var observed = peak;
        while (current > observed)
        {
            var prior = Interlocked.CompareExchange(ref peak, current, observed);
            if (prior == observed)
            {
                return;
            }

            observed = prior;
        }
    }

    private static async Task<RequestRow> RetrieveOneAsync(
        NntpScaleClient client,
        string messageId,
        CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        await client.WriteLineAsync("ARTICLE " + messageId, ct);
        var (status, body) = await client.ReadCommandResponseAsync(multiline: true, ct);
        sw.Stop();

        string kind;
        if (status.StartsWith("220", StringComparison.Ordinal))
        {
            kind = "Success";
        }
        else if (status.StartsWith("430", StringComparison.Ordinal))
        {
            kind = sw.Elapsed.TotalSeconds >= 29.0 ? "Deadline" : "NotFound";
        }
        else if (status.StartsWith("400", StringComparison.Ordinal) || status.StartsWith("403", StringComparison.Ordinal))
        {
            kind = "Temporary";
        }
        else
        {
            kind = "Other";
        }

        return new RequestRow(
            messageId,
            status,
            kind,
            kind == "Success",
            sw.Elapsed.TotalMilliseconds,
            body?.Length ?? 0);
    }

    private static async Task<NntpScaleClient> ConnectAuthAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var client = await NntpScaleClient.ConnectAsync(host.Host, host.Port, ct);
        _ = await client.ReadLineAsync(ct);
        await client.AuthenticateAsync(Phase5RealReaderHost.AuthUser, Phase5RealReaderHost.AuthPass, ct);
        return client;
    }

    private static object Snapshot(Phase5RealReaderHost host)
    {
        const string cacheHost = "backfiller01.usenet.ninja";
        const int cachePort = 1190;
        var snap = host.Pool.GetSnapshot();
        var ep = host.Pool.GetEndpointCounts(cacheHost, cachePort);
        return new
        {
            snap.Connections,
            snap.Establishing,
            snap.Idle,
            snap.Admitted,
            Endpoint = new { ep.Connections, ep.Idle, ep.Pending, ep.Waiters },
        };
    }

    private static async Task<QueueSample> SampleQueuesAsync()
    {
        var username = Environment.GetEnvironmentVariable("VECTOR__RABBITMQ__USERNAME")
            ?? throw new InvalidOperationException("RabbitMQ username missing.");
        var password = Environment.GetEnvironmentVariable("VECTOR__RABBITMQ__PASSWORD")
            ?? throw new InvalidOperationException("RabbitMQ password missing.");
        using var http = new HttpClient();
        var creds = Convert.ToBase64String(Encoding.ASCII.GetBytes(username + ":" + password));
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", creds);

        async Task<(int Consumers, int Ready, int Unacked)> OneAsync(string name)
        {
            var json = await http.GetStringAsync("http://198.18.0.3:15672/api/queues/%2F/" + Uri.EscapeDataString(name));
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            return (
                root.GetProperty("consumers").GetInt32(),
                root.GetProperty("messages_ready").GetInt32(),
                root.GetProperty("messages_unacknowledged").GetInt32());
        }

        var g = await OneAsync("backfiller.giganews");
        var e = await OneAsync("backfiller.eweka");
        return new QueueSample(g.Consumers, e.Consumers, g.Ready, e.Ready, g.Unacked, e.Unacked);
    }

    private static async Task<CapacityPreflight> RequireLiveCapacityOrThrowAsync()
    {
        var q = await SampleQueuesAsync();
        if (q.ConsumersGiganews <= 0 || q.ConsumersEweka <= 0)
        {
            throw new InvalidOperationException(
                $"Refuse publish: consumers giganews={q.ConsumersGiganews} eweka={q.ConsumersEweka}.");
        }

        var peerListening = IPGlobalProperties.GetIPGlobalProperties()
            .GetActiveTcpListeners()
            .Any(static ep => ep.Port == 11119 && IPAddress.IsLoopback(ep.Address));
        if (peerListening)
        {
            throw new InvalidOperationException("Refuse: local peer on :11119.");
        }

        var remote119 = 0;
        var loopbackNntp = 0;
        foreach (var c in IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpConnections())
        {
            if (c.State != TcpState.Established || c.RemoteEndPoint.Port is not (119 or 563))
            {
                continue;
            }

            if (IPAddress.IsLoopback(c.RemoteEndPoint.Address))
            {
                loopbackNntp++;
            }
            else
            {
                remote119++;
            }
        }

        if (remote119 < 20 || loopbackNntp > 0)
        {
            throw new InvalidOperationException(
                $"Refuse: remote119={remote119} loopbackNntp={loopbackNntp}.");
        }

        var bfPids = Process.GetProcessesByName("VectorNNTPD.BackFillerService").Select(static p => p.Id).ToArray();
        if (bfPids.Length == 0)
        {
            throw new InvalidOperationException("Refuse: no user-managed BackFiller process found.");
        }

        return new CapacityPreflight(
            q.ConsumersGiganews,
            q.ConsumersEweka,
            q.GiganewsReady + q.EwekaReady,
            q.GiganewsUnacked + q.EwekaUnacked,
            remote119,
            loopbackNntp,
            bfPids);
    }

    private static IReadOnlyList<string> LoadKnownGood(int count)
    {
        var knownPath = Environment.GetEnvironmentVariable(KnownGoodEnvironmentVariable);
        if (string.IsNullOrWhiteSpace(knownPath))
        {
            knownPath = Path.Join(
                FindRepoRoot(),
                ".artifacts",
                "reports",
                "reader-backfiller-performance",
                "phase8-live-upstream",
                "raw",
                "known-good-message-ids.txt");
        }

        var lines = File.ReadAllLines(knownPath).Where(static l => !string.IsNullOrWhiteSpace(l)).ToList();
        if (lines.Count == 0)
        {
            throw new InvalidOperationException("Known-good Message-ID list is empty: " + knownPath);
        }

        return lines.Take(Math.Min(count, lines.Count)).ToList();
    }

    private static List<string> TakeWrap(IReadOnlyList<string> ids, ref int offset, int count)
    {
        var batch = new List<string>(count);
        for (var i = 0; i < count; i++)
        {
            batch.Add(ids[offset % ids.Count]);
            offset++;
        }

        return batch;
    }

    private static List<string> TakeUniqueOrWrap(IReadOnlyList<string> ids, ref int offset, int count)
    {
        if (offset + count <= ids.Count)
        {
            var slice = ids.Skip(offset).Take(count).ToList();
            offset += count;
            return slice;
        }

        return TakeWrap(ids, ref offset, count);
    }

    private static string ResolveOutputDir()
    {
        var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable);
        if (string.IsNullOrWhiteSpace(outDir))
        {
            return Path.Join(
                FindRepoRoot(),
                ".artifacts",
                "reports",
                "reader-backfiller-performance",
                "phase9",
                "raw");
        }

        return Path.IsPathRooted(outDir) ? outDir : Path.GetFullPath(Path.Join(FindRepoRoot(), outDir));
    }

    private static string FindRepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Join(dir.FullName, "VectorNNTPD.slnx")))
            {
                return dir.FullName;
            }
        }

        throw new InvalidOperationException("Repository root not found.");
    }

    private static int ReadInt(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), out var v) && v > 0 ? v : fallback;

    private static double Percentile(double[] sorted, double p)
    {
        if (sorted.Length == 0)
        {
            return 0;
        }

        var idx = (int)Math.Clamp(Math.Ceiling(p * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[idx];
    }

    private static double Median(double[] sorted) =>
        sorted.Length == 0 ? 0 : sorted[sorted.Length / 2];

    private static void WriteCsv(string outDir, string scenario, object result)
    {
        try
        {
            var json = JsonSerializer.Serialize(result);
            using var doc = JsonDocument.Parse(json);
            if (!doc.RootElement.TryGetProperty("Stages", out var stages) &&
                !doc.RootElement.TryGetProperty("Waves", out stages))
            {
                return;
            }

            var path = Path.Join(outDir, $"scenario-{scenario.ToLowerInvariant()}-summary.csv");
            using var writer = new StreamWriter(path);
            writer.WriteLine(
                "concurrency,requests,success,temporary,notFound,deadline,completionsPerSec,peakInFlight,peakUnacked,peakReady,p50Ms,p95Ms,p99Ms,maxMs");
            foreach (var stage in stages.EnumerateArray())
            {
                writer.WriteLine(string.Join(',',
                    stage.GetProperty("Concurrency").GetInt32(),
                    stage.GetProperty("Requests").GetInt32(),
                    stage.GetProperty("Success").GetInt32(),
                    stage.GetProperty("Temporary").GetInt32(),
                    stage.GetProperty("NotFound").GetInt32(),
                    stage.GetProperty("Deadline").GetInt32(),
                    stage.GetProperty("CompletionsPerSec").GetDouble().ToString("F3"),
                    stage.GetProperty("PeakCustomerInFlight").GetInt32(),
                    stage.GetProperty("PeakRabbitUnacked").GetInt32(),
                    stage.GetProperty("PeakRabbitReady").GetInt32(),
                    stage.GetProperty("LatencyMs").GetProperty("P50").GetDouble().ToString("F1"),
                    stage.GetProperty("LatencyMs").GetProperty("P95").GetDouble().ToString("F1"),
                    stage.GetProperty("LatencyMs").GetProperty("P99").GetDouble().ToString("F1"),
                    stage.GetProperty("LatencyMs").GetProperty("Max").GetDouble().ToString("F1")));
            }
        }
        catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
        {
            // CSV is best-effort evidence; JSON remains authoritative.
            Debug.WriteLine(ex);
        }
    }

    private sealed record RequestRow(
        string MessageId,
        string Status,
        string Kind,
        bool Success,
        double LatencyMs,
        int BodyBytes);

    private sealed record QueueSample(
        int ConsumersGiganews,
        int ConsumersEweka,
        int GiganewsReady,
        int EwekaReady,
        int GiganewsUnacked,
        int EwekaUnacked);

    private sealed record CapacityPreflight(
        int ConsumersGiganews,
        int ConsumersEweka,
        int MessagesReady,
        int MessagesUnacked,
        int Remote119,
        int LoopbackNntp,
        int[] BackFillerPids);
}
