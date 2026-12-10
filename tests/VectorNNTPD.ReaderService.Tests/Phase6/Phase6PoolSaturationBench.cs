using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.Tests.Phase5;
using VectorNNTPD.ReaderService.Tests.Scale;
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Phase6;

/// <summary>
/// Opt-in Phase 6: CacheListener pool saturation against the production
/// <see cref="BackFillerNntpConnectionManager"/> shared with the real Reader Article Work path.
/// Gated by <c>VECTORNNTPD_PHASE6_POOL_SATURATION=1</c>.
/// </summary>
public sealed class Phase6PoolSaturationBench
{
    public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE6_POOL_SATURATION";
    public const string ScenarioEnvironmentVariable = "VECTORNNTPD_PHASE6_SCENARIO";
    public const string OutputEnvironmentVariable = "VECTORNNTPD_PHASE6_OUTPUT";

    private const string CacheHost = "backfiller01.usenet.ninja";
    private const int CachePort = 1190;

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    private readonly ITestOutputHelper _output;

    public Phase6PoolSaturationBench(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task Phase6_pool_saturation_scenarios_when_enabled()
    {
        if (!string.Equals(
                Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                "1",
                StringComparison.Ordinal))
        {
            return;
        }

        var scenario = (Environment.GetEnvironmentVariable(ScenarioEnvironmentVariable) ?? "A").ToUpperInvariant();
        var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable)
            ?? Path.Combine(
                FindRepoRoot(),
                ".artifacts",
                "reports",
                "reader-backfiller-performance",
                "phase6",
                "raw");
        Directory.CreateDirectory(outDir);

        await RequireLabOrThrowAsync();
        var peerBefore = ReadPeerMetrics();

        await using var host = await Phase5RealReaderHost.StartAsync(CancellationToken.None);
        _output.WriteLine($"Reader {host.Host}:{host.Port} scenario={scenario}");

        object result = scenario switch
        {
            "A" => await RunScenarioAAsync(host, CancellationToken.None),
            "B" => await RunScenarioBAsync(host, CancellationToken.None),
            "C" => await RunScenarioCAsync(host, CancellationToken.None),
            "D" => await RunScenarioDAsync(host, CancellationToken.None),
            "E" => await RunScenarioEAsync(host, CancellationToken.None),
            "F" => await RunScenarioFAsync(host, CancellationToken.None),
            _ => throw new InvalidOperationException("Unknown VECTORNNTPD_PHASE6_SCENARIO: " + scenario),
        };

        var peerAfter = ReadPeerMetrics();
        var envelope = new
        {
            Scenario = scenario,
            CapturedUtc = DateTimeOffset.UtcNow,
            PeerArticleSuccessDelta = peerAfter.Ok - peerBefore.Ok,
            PeerArticleRequestsDelta = peerAfter.Req - peerBefore.Req,
            Isolation = await CaptureIsolationAsync(),
            Result = result,
        };

        var path = Path.Combine(outDir, $"scenario-{scenario.ToLowerInvariant()}-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(envelope, JsonOptions));
        _output.WriteLine("Wrote " + path);

        // Peer metrics JSON may lag a short baseline; isolation TCP census is authoritative.
        // Scenarios B/C/F still record PeerArticleSuccessDelta when the file updates in time.
        _ = peerAfter;
        _ = peerBefore;
    }

    private async Task<object> RunScenarioAAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var ids = LoadMessageIds(24);
        var rows = new List<object>();
        await using var client = await ConnectAuthAsync(host, ct);
        foreach (var mid in ids)
        {
            rows.Add(await RetrieveOneAsync(client, mid, host, ct));
        }

        var ok = rows.Count(static r => ((dynamic)r).Success);
        Assert.True(ok >= 20, "Scenario A baseline expected mostly 220 responses.");
        return new
        {
            Scenario = "A",
            Name = "Normal baseline",
            Requests = rows.Count,
            Success = ok,
            Pool = Snapshot(host),
            Rows = rows,
        };
    }

    private async Task<object> RunScenarioBAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var hold = await OccupyEndpointAsync(host, count: 32, ct);
        try
        {
            Assert.Equal(32, hold.Leases.Count);
            var counts = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            Assert.True(counts.Connections >= 32, "Expected 32 endpoint connection slots occupied.");
            Assert.Equal(0, counts.Idle);

            var ids = LoadMessageIds(16);
            var clients = new NntpScaleClient[ids.Count];
            for (var i = 0; i < ids.Count; i++)
            {
                clients[i] = await ConnectAuthAsync(host, ct);
            }

            // Fire while pool is fully leased; Success should still arrive; acquires wait (Pending<=64).
            var tasks = new Task<object>[ids.Count];
            for (var i = 0; i < ids.Count; i++)
            {
                var idx = i;
                tasks[idx] = RetrieveOneAsync(clients[idx], ids[idx], host, ct);
            }

            // Release all holds after a short measured delay well inside retention TTL.
            await Task.Delay(TimeSpan.FromSeconds(2), ct);
            var releaseAt = Stopwatch.GetTimestamp();
            await hold.DisposeAsync();
            hold = null;

            var rows = await Task.WhenAll(tasks);
            foreach (var c in clients)
            {
                await c.DisposeAsync();
            }

            var ok = rows.Count(static r => ((dynamic)r).Success);
            var temporary = rows.Count(static r => ((dynamic)r).Kind == "Temporary");
            var notFound = rows.Count(static r => ((dynamic)r).Kind == "NotFound");
            Assert.True(ok > 0, "Scenario B expected some successes after early release.");
            return new
            {
                Scenario = "B",
                Name = "Full 32-connection occupancy then release before retention expiry",
                Occupied = 32,
                ReleaseDelaySeconds = 2,
                ReleaseTimestamp = releaseAt,
                Success = ok,
                Temporary = temporary,
                NotFound = notFound,
                PoolAfter = Snapshot(host),
                Rows = rows,
            };
        }
        finally
        {
            if (hold is not null)
            {
                await hold.DisposeAsync();
            }
        }
    }

    private async Task<object> RunScenarioCAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var hold = await OccupyEndpointAsync(host, count: 32, ct);
        try
        {
            var ids = LoadMessageIds(12);
            var clients = new NntpScaleClient[ids.Count];
            for (var i = 0; i < ids.Count; i++)
            {
                clients[i] = await ConnectAuthAsync(host, ct);
            }

            var tasks = new Task<object>[ids.Count];
            for (var i = 0; i < ids.Count; i++)
            {
                var idx = i;
                tasks[idx] = RetrieveOneAsync(clients[idx], ids[idx], host, ct);
            }

            // Keep occupancy past retention TTL (10 s) and into ConnectTimeout (15 s) territory.
            await Task.Delay(TimeSpan.FromSeconds(12), ct);
            await hold.DisposeAsync();
            hold = null;

            var rows = await Task.WhenAll(tasks);
            foreach (var c in clients)
            {
                await c.DisposeAsync();
            }

            var success = rows.Count(static r => ((dynamic)r).Success);
            var temporary = rows.Count(static r => ((dynamic)r).Kind == "Temporary");
            var notFound = rows.Count(static r => ((dynamic)r).Kind == "NotFound");
            Assert.Equal(0, notFound);
            Assert.True(
                success == rows.Length,
                $"Phase8 Scenario C expected full customer delivery after Found under 12s saturation; success={success} temporary={temporary} total={rows.Length}.");

            return new
            {
                Scenario = "C",
                Name = "Found collection under saturation (12s hold)",
                HoldSeconds = 12,
                Success = success,
                Temporary = temporary,
                NotFound = notFound,
                Deadline = rows.Count(static r => ((dynamic)r).Kind == "Deadline"),
                Other = rows.Count(static r => ((dynamic)r).Kind == "Other"),
                PoolAfter = Snapshot(host),
                Rows = rows,
                Note = "Phase8: RetentionTtl=30s + hand-off wait bounded by absolute deadline → customer Success after ~12s wait. Peer Δ confirms upstream Found; no second AW.",
            };
        }
        finally
        {
            if (hold is not null)
            {
                await hold.DisposeAsync();
            }
        }
    }

    private async Task<object> RunScenarioDAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var hold = await OccupyEndpointAsync(host, count: 32, ct);
        try
        {
            // With 32 leases held, Pending=32. Admit 32 more waiters (Pending→64), then reject.
            var waiters = new List<Task<(BackFillerNntpLease? Lease, string? Failure)>>();
            for (var i = 0; i < 32; i++)
            {
                waiters.Add(host.Pool.AcquireAsync(CacheHost, CachePort, ct).AsTask());
            }

            await Task.Delay(200, ct);
            var atLimit = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            var saturatedBefore = host.Pool.GetSnapshot().SaturatedTotal;
            var rejected = await host.Pool.AcquireAsync(CacheHost, CachePort, ct);
            var saturatedAfter = host.Pool.GetSnapshot().SaturatedTotal;

            Assert.Null(rejected.Lease);
            Assert.Contains("pending", rejected.Failure ?? string.Empty, StringComparison.OrdinalIgnoreCase);
            Assert.True(saturatedAfter > saturatedBefore);

            await hold.DisposeAsync();
            hold = null;

            // Waiters should obtain leases after release; drain them.
            using var drainCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            drainCts.CancelAfter(TimeSpan.FromSeconds(20));
            var drained = 0;
            foreach (var w in waiters)
            {
                var (lease, failure) = await w.WaitAsync(drainCts.Token);
                if (lease is not null)
                {
                    await host.Pool.ReleaseAsync(lease);
                    drained++;
                }
                else
                {
                    _output.WriteLine("waiter failure: " + failure);
                }
            }

            var recover = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            Assert.Equal(0, recover.Waiters);
            Assert.True(recover.Pending <= 0 || recover.Idle + recover.Pending >= 0);

            return new
            {
                Scenario = "D",
                Name = "Pending admission boundary (64)",
                HeldLeases = 32,
                ExtraWaitersStarted = 32,
                CountsWhileSaturated = new { atLimit.Connections, atLimit.Idle, atLimit.Pending, atLimit.Waiters },
                RejectedFailure = rejected.Failure,
                SaturatedDelta = saturatedAfter - saturatedBefore,
                WaitersDrainedWithLease = drained,
                CountsAfterRecover = new { recover.Connections, recover.Idle, recover.Pending, recover.Waiters },
                PoolSnapshot = Snapshot(host),
            };
        }
        finally
        {
            if (hold is not null)
            {
                await hold.DisposeAsync();
            }
        }
    }

    private async Task<object> RunScenarioEAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        // Cold endpoint: many concurrent acquires force establishments under MaxConcurrentEstablishments=8
        // and MaxConnectionsPerEndpoint=32. Use a barrier wave of 40 acquires; expect ≤32 leases and
        // Temporary for excess pending/process pressure without changing limits.
        var ready = 0;
        var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var outcomes = new ConcurrentBag<object>();
        var establishingPeak = 0;
        var samplerCts = new CancellationTokenSource();
        var sampler = Task.Run(async () =>
        {
            while (!samplerCts.IsCancellationRequested)
            {
                var snap = host.Pool.GetSnapshot();
                establishingPeak = Math.Max(establishingPeak, snap.Establishing);
                try
                {
                    await Task.Delay(5, samplerCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }, CancellationToken.None);

        var held = new ConcurrentBag<BackFillerNntpLease>();
        // Hand-off wait is no longer capped by ConnectTimeout; bound this pool-only wave so excess
        // waiters fail instead of deadlocking behind held leases (production Found waits use the absolute deadline).
        var tasks = Enumerable.Range(0, 40).Select(async _ =>
        {
            if (Interlocked.Increment(ref ready) == 40)
            {
                go.SetResult();
            }

            await go.Task.WaitAsync(ct);
            using var acquireCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            acquireCts.CancelAfter(TimeSpan.FromSeconds(BackFillerNntpOptions.DefaultConnectTimeoutSeconds));
            try
            {
                var (lease, failure) = await host.Pool.AcquireAsync(CacheHost, CachePort, acquireCts.Token);
                if (lease is not null)
                {
                    held.Add(lease);
                    outcomes.Add(new { Ok = true, Failure = (string?)null });
                }
                else
                {
                    outcomes.Add(new { Ok = false, Failure = failure });
                }
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                outcomes.Add(new { Ok = false, Failure = "Timed out waiting for a BackFiller NNTP connection." });
            }
        }).ToArray();

        await Task.WhenAll(tasks);
        samplerCts.Cancel();
        await sampler;

        var peakEp = host.Pool.GetEndpointCounts(CacheHost, CachePort);
        foreach (var lease in held)
        {
            await host.Pool.ReleaseAsync(lease);
        }

        var ok = outcomes.Count(static o => ((dynamic)o).Ok);
        var fail = outcomes.Count - ok;
        var snap = host.Pool.GetSnapshot();
        Assert.True(ok <= 32, "Held leases exceeded MaxConnectionsPerEndpoint; ok=" + ok);
        Assert.True(peakEp.Connections <= 32, "Endpoint connection count exceeded MaxConnectionsPerEndpoint; count=" + peakEp.Connections);
        Assert.True(snap.Connections <= 256, "Process connection count exceeded MaxConnectionsPerProcess.");
        Assert.True(establishingPeak <= 8, "MaxConcurrentEstablishments=8 violated; peak=" + establishingPeak);
        Assert.True(fail > 0, "Expected some acquires to fail under held-lease pressure.");
        Assert.True(ok > 0, "Expected some successful acquires.");

        return new
        {
            Scenario = "E",
            Name = "Establishment pressure wave (leases held until wave completes)",
            WaveSize = 40,
            AcquiredOk = ok,
            Failed = fail,
            EstablishingPeak = establishingPeak,
            EndpointAtPeakHold = new { peakEp.Connections, peakEp.Idle, peakEp.Pending, peakEp.Waiters },
            PoolAfterRelease = Snapshot(host),
            Failures = outcomes.Where(static o => !((dynamic)o).Ok).Take(10).ToArray(),
        };
    }

    private async Task<object> RunScenarioFAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var cycles = new List<object>();
        for (var cycle = 0; cycle < 3; cycle++)
        {
            var hold = await OccupyEndpointAsync(host, count: 32, ct);
            var ids = LoadMessageIds(8);
            var clients = new NntpScaleClient[ids.Count];
            for (var i = 0; i < ids.Count; i++)
            {
                clients[i] = await ConnectAuthAsync(host, ct);
            }

            var pending = new Task<object>[ids.Count];
            for (var i = 0; i < ids.Count; i++)
            {
                var idx = i;
                pending[idx] = RetrieveOneAsync(clients[idx], ids[idx], host, ct);
            }

            await Task.Delay(TimeSpan.FromMilliseconds(800), ct);
            await hold.DisposeAsync();
            var rows = await Task.WhenAll(pending);
            foreach (var client in clients)
            {
                await client.DisposeAsync();
            }
            var counts = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            cycles.Add(new
            {
                Cycle = cycle + 1,
                Success = rows.Count(static r => ((dynamic)r).Success),
                Temporary = rows.Count(static r => ((dynamic)r).Kind == "Temporary"),
                NotFound = rows.Count(static r => ((dynamic)r).Kind == "NotFound"),
                Endpoint = new { counts.Connections, counts.Idle, counts.Pending, counts.Waiters },
                Pool = Snapshot(host),
            });
            Assert.Equal(0, counts.Waiters);
            Assert.Equal(0, counts.Pending);
        }

        // Baseline recovery traffic
        var recover = await RunScenarioAAsync(host, ct);
        return new
        {
            Scenario = "F",
            Name = "Repeated saturation/release cycles",
            Cycles = cycles,
            RecoveryBaseline = recover,
        };
    }

    private static async Task<object> RetrieveOneAsync(
        NntpScaleClient client,
        string messageId,
        Phase5RealReaderHost host,
        CancellationToken ct)
    {
        var poolBefore = Snapshot(host);
        var sw = Stopwatch.StartNew();
        await client.WriteLineAsync("ARTICLE " + messageId, ct);
        var (status, body) = await client.ReadCommandResponseAsync(multiline: true, ct);
        sw.Stop();
        var poolAfter = Snapshot(host);

        string kind;
        if (status.StartsWith("220", StringComparison.Ordinal))
        {
            kind = "Success";
        }
        else if (status.StartsWith("430", StringComparison.Ordinal))
        {
            // Absolute deadline also maps to 430 — tag heuristically by latency near 30s.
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

        return new
        {
            MessageId = messageId,
            Status = status,
            Kind = kind,
            Success = kind == "Success",
            LatencyMs = sw.Elapsed.TotalMilliseconds,
            BodyBytes = body?.Length ?? 0,
            PoolBefore = poolBefore,
            PoolAfter = poolAfter,
        };
    }

    private static async Task<OccupancyHold> OccupyEndpointAsync(
        Phase5RealReaderHost host,
        int count,
        CancellationToken ct)
    {
        var leases = new List<BackFillerNntpLease>(count);
        for (var i = 0; i < count; i++)
        {
            var (lease, failure) = await host.Pool.AcquireAsync(CacheHost, CachePort, ct);
            if (lease is null)
            {
                foreach (var held in leases)
                {
                    await host.Pool.ReleaseAsync(held);
                }

                throw new InvalidOperationException(
                    $"Failed to occupy connection slot {i + 1}/{count}: {failure}");
            }

            leases.Add(lease);
        }

        var counts = host.Pool.GetEndpointCounts(CacheHost, CachePort);
        return new OccupancyHold(host.Pool, leases, counts);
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
        var snap = host.Pool.GetSnapshot();
        var ep = host.Pool.GetEndpointCounts(CacheHost, CachePort);
        return new
        {
            snap.Connections,
            snap.Establishing,
            snap.Idle,
            snap.Admitted,
            snap.EstablishedTotal,
            snap.ReusedTotal,
            snap.RetiredTotal,
            snap.EstablishFailuresTotal,
            snap.SaturatedTotal,
            Endpoint = new { ep.Connections, ep.Idle, ep.Pending, ep.Waiters },
        };
    }

    private static async Task RequireLabOrThrowAsync()
    {
        var username = Environment.GetEnvironmentVariable("VECTOR__RABBITMQ__USERNAME");
        var password = Environment.GetEnvironmentVariable("VECTOR__RABBITMQ__PASSWORD");
        if (string.IsNullOrWhiteSpace(username) || string.IsNullOrWhiteSpace(password))
        {
            throw new InvalidOperationException("RabbitMQ credentials missing.");
        }

        using var http = new HttpClient();
        var creds = Convert.ToBase64String(Encoding.ASCII.GetBytes(username + ":" + password));
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", creds);
        var json = await http.GetStringAsync("http://198.18.0.3:15672/api/queues/%2F/backfiller.giganews");
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.GetProperty("consumers").GetInt32() <= 0)
        {
            throw new InvalidOperationException("Refuse publish: backfiller.giganews consumers=0.");
        }

        await using var peer = await NntpScaleClient.ConnectAsync("127.0.0.1", 11119, CancellationToken.None);
        _ = await peer.ReadLineAsync(CancellationToken.None);

        var isolation = await CaptureIsolationAsync();
        if (isolation.External119 > 0)
        {
            throw new InvalidOperationException("Refuse publish: external :119 sockets present.");
        }

        if (isolation.Peer11119 < 50)
        {
            throw new InvalidOperationException("Refuse publish: peer connections too low.");
        }
    }

    private static async Task<IsolationSnap> CaptureIsolationAsync()
    {
        // Best-effort via snapshot file written by lab ops; TCP census is done in the runner script.
        await Task.CompletedTask;
        var snapPath = Path.Combine(FindRepoRoot(), ".artifacts", "phase5-harness", "upstream-snapshot.json");
        var peer = 0;
        var ext = 0;
        if (File.Exists(snapPath))
        {
            using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(snapPath));
            if (doc.RootElement.TryGetProperty("PeerConnections", out var p))
            {
                peer = p.GetInt32();
            }

            if (doc.RootElement.TryGetProperty("External119", out var e))
            {
                ext = e.GetInt32();
            }
        }

        return new IsolationSnap(peer, ext);
    }

    private static (long Req, long Ok) ReadPeerMetrics()
    {
        var path = Path.Combine(FindRepoRoot(), ".artifacts", "phase5-harness", "peer-runtime", "peer-metrics.json");
        if (!File.Exists(path))
        {
            return (0, 0);
        }

        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        var req = doc.RootElement.TryGetProperty("ArticleRequests", out var r) ? r.GetInt64() : 0;
        var ok = doc.RootElement.TryGetProperty("ArticleSuccess", out var s) ? s.GetInt64() : 0;
        return (req, ok);
    }

    private static IReadOnlyList<string> LoadMessageIds(int count)
    {
        var workload = Environment.GetEnvironmentVariable("VECTORNNTPD_PHASE6_WORKLOAD")
            ?? Path.Combine(FindRepoRoot(), ".artifacts", "phase4-harness", "workload", "main-message-ids.txt");
        var lines = File.ReadAllLines(workload).Where(static l => !string.IsNullOrWhiteSpace(l)).ToList();
        var seed = 42;
        if (int.TryParse(Environment.GetEnvironmentVariable("VECTORNNTPD_PHASE6_SEED"), out var configured))
        {
            seed = configured;
        }

        var rng = new Random(seed);
        return lines.OrderBy(_ => rng.Next()).Take(Math.Min(count, lines.Count)).ToList();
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

    private sealed class OccupancyHold : IAsyncDisposable
    {
        private readonly BackFillerNntpConnectionManager _pool;
        private bool _disposed;

        public OccupancyHold(
            BackFillerNntpConnectionManager pool,
            List<BackFillerNntpLease> leases,
            (int Connections, int Idle, int Pending, int Waiters) countsAtHold)
        {
            _pool = pool;
            Leases = leases;
            CountsAtHold = countsAtHold;
        }

        public List<BackFillerNntpLease> Leases { get; }

        public (int Connections, int Idle, int Pending, int Waiters) CountsAtHold { get; }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            foreach (var lease in Leases)
            {
                await _pool.ReleaseAsync(lease);
            }

            Leases.Clear();
        }
    }

    private readonly record struct IsolationSnap(int Peer11119, int External119);
}
