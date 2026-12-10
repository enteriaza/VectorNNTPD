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
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Phase8;

/// <summary>
/// Opt-in Phase 8 live-upstream saturation: uses the user-managed BackFiller already connected to
/// remote NNTP providers. Gated by <c>VECTORNNTPD_PHASE8_LIVE_UPSTREAM=1</c>.
/// </summary>
/// <remarks>
/// Refuses to publish when consumers are absent, when only loopback upstream is visible, or when a
/// local synthetic peer appears to be the BackFiller's NNTP target. Does not start BackFiller or
/// LocalArticleNntpPeer.
/// </remarks>
public sealed class Phase8LiveUpstreamBench
{
    public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE8_LIVE_UPSTREAM";
    public const string ScenarioEnvironmentVariable = "VECTORNNTPD_PHASE8_LIVE_SCENARIO";
    public const string OutputEnvironmentVariable = "VECTORNNTPD_PHASE8_LIVE_OUTPUT";
    public const string WorkloadEnvironmentVariable = "VECTORNNTPD_PHASE8_LIVE_WORKLOAD";
    public const string SeedEnvironmentVariable = "VECTORNNTPD_PHASE8_LIVE_SEED";
    public const string KnownGoodEnvironmentVariable = "VECTORNNTPD_PHASE8_LIVE_KNOWN_GOOD";

    private const string CacheHost = "backfiller01.usenet.ninja";
    private const int CachePort = 1190;

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    private readonly ITestOutputHelper _output;

    public Phase8LiveUpstreamBench(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task Phase8_live_upstream_scenarios_when_enabled()
    {
        if (!string.Equals(
                Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                "1",
                StringComparison.Ordinal))
        {
            return;
        }

        var scenario = (Environment.GetEnvironmentVariable(ScenarioEnvironmentVariable) ?? "BASELINE")
            .ToUpperInvariant();
        var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable);
        if (string.IsNullOrWhiteSpace(outDir))
        {
            outDir = Path.Combine(
                FindRepoRoot(),
                ".artifacts",
                "reports",
                "reader-backfiller-performance",
                "phase8-live-upstream",
                "raw");
        }
        else if (!Path.IsPathRooted(outDir))
        {
            outDir = Path.GetFullPath(Path.Combine(FindRepoRoot(), outDir));
        }

        Directory.CreateDirectory(outDir);

        var preflight = await RequireLiveUpstreamOrThrowAsync();
        await using var host = await Phase5RealReaderHost.StartAsync(CancellationToken.None);
        _output.WriteLine(
            $"Reader {host.Host}:{host.Port} scenario={scenario} remote119={preflight.Remote119} consumersG={preflight.ConsumersGiganews}");

        object result = scenario switch
        {
            "BASELINE" or "A" => await RunBaselineAsync(host, CancellationToken.None),
            "B" => await RunShortSaturationAsync(host, CancellationToken.None),
            "C" => await RunScenarioCAsync(host, CancellationToken.None),
            "D" => await RunPendingBoundaryAsync(host, CancellationToken.None),
            "E" => await RunEstablishPressureAsync(host, CancellationToken.None),
            "F" => await RunRecoveryAsync(host, CancellationToken.None),
            "PROBE" => await RunProbeAsync(host, CancellationToken.None),
            _ => throw new InvalidOperationException("Unknown VECTORNNTPD_PHASE8_LIVE_SCENARIO: " + scenario),
        };

        var envelope = new
        {
            Scenario = scenario,
            Mode = "live-upstream",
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
            Result = result,
        };

        var path = Path.Combine(outDir, $"scenario-{scenario.ToLowerInvariant()}-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(envelope, JsonOptions));
        _output.WriteLine("Wrote " + path);
    }

    private async Task<object> RunProbeAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var ids = LoadMessageIds(40);
        var rows = new List<object>();
        await using var client = await ConnectAuthAsync(host, ct);
        foreach (var mid in ids)
        {
            rows.Add(await RetrieveOneAsync(client, mid, host, ct));
        }

        var success = rows.Where(static r => ((dynamic)r).Success).Select(static r => (string)((dynamic)r).MessageId).ToArray();
        return new
        {
            Scenario = "PROBE",
            Name = "Discover Message-IDs available on real remote providers",
            Requests = rows.Count,
            Success = success.Length,
            NotFound = rows.Count(static r => ((dynamic)r).Kind == "NotFound"),
            Temporary = rows.Count(static r => ((dynamic)r).Kind == "Temporary"),
            KnownGoodMessageIds = success,
            Rows = rows,
        };
    }

    private async Task<object> RunBaselineAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var ids = LoadKnownGoodOrWorkload(8);
        var rows = new List<object>();
        await using var client = await ConnectAuthAsync(host, ct);
        foreach (var mid in ids)
        {
            rows.Add(await RetrieveOneAsync(client, mid, host, ct));
        }

        var ok = rows.Count(static r => ((dynamic)r).Success);
        var notFound = rows.Count(static r => ((dynamic)r).Kind == "NotFound");
        Assert.True(ok >= 1, "Live upstream baseline expected at least one customer 220 from real providers.");
        return new
        {
            Scenario = "BASELINE",
            Name = "Real remote upstream retrieval without saturation",
            Requests = rows.Count,
            Success = ok,
            NotFound = notFound,
            Temporary = rows.Count(static r => ((dynamic)r).Kind == "Temporary"),
            Pool = Snapshot(host),
            Rows = rows,
        };
    }

    private async Task<object> RunShortSaturationAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var ids = LoadKnownGoodOrWorkload(8);
        Assert.True(ids.Count >= 4, "Need known-good or workload Message-IDs for short saturation.");
        var hold = await OccupyEndpointAsync(host, count: 32, ct);
        try
        {
            Assert.Equal(32, hold.Leases.Count);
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

            await Task.Delay(TimeSpan.FromSeconds(2), ct);
            await hold.DisposeAsync();
            hold = null;

            var rows = await Task.WhenAll(tasks);
            foreach (var c in clients)
            {
                await c.DisposeAsync();
            }

            var ok = rows.Count(static r => ((dynamic)r).Success);
            Assert.True(ok > 0, "Scenario B expected successes after 2s release on live upstream.");
            return new
            {
                Scenario = "B",
                Name = "Live upstream: 32 occupied, release after ~2s",
                HoldSeconds = 2,
                Success = ok,
                Temporary = rows.Count(static r => ((dynamic)r).Kind == "Temporary"),
                NotFound = rows.Count(static r => ((dynamic)r).Kind == "NotFound"),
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
        // Confirm availability now, then cool down past RetentionTtl so Scenario C forces a fresh remote fetch.
        var candidates = LoadKnownGoodOrWorkload(36);
        var confirmed = new List<string>(12);
        var preconfirmRows = new List<object>();
        await using (var probeClient = await ConnectAuthAsync(host, ct))
        {
            foreach (var mid in candidates)
            {
                if (confirmed.Count >= 12)
                {
                    break;
                }

                var row = await RetrieveOneAsync(probeClient, mid, host, ct);
                preconfirmRows.Add(row);
                if (((dynamic)row).Success)
                {
                    confirmed.Add(mid);
                }
            }
        }

        Assert.True(
            confirmed.Count >= 12,
            $"Scenario C preconfirm found only {confirmed.Count}/12 remote-available Message-IDs.");

        const int retentionCoolDownSeconds = 31;
        _output.WriteLine($"Scenario C cooling down {retentionCoolDownSeconds}s past RetentionTtl before saturation.");
        await Task.Delay(TimeSpan.FromSeconds(retentionCoolDownSeconds), ct);

        var ids = confirmed.Take(12).ToList();
        var hold = await OccupyEndpointAsync(host, count: 32, ct);
        try
        {
            Assert.Equal(32, hold.Leases.Count);
            var atHold = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            Assert.Equal(0, atHold.Idle);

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

            // Allow Found + admit as waiters while leases remain held past former 10s TTL.
            var peakWaiters = 0;
            var peakPending = 0;
            var holdDeadline = DateTime.UtcNow.AddSeconds(12);
            while (DateTime.UtcNow < holdDeadline)
            {
                var sample = host.Pool.GetEndpointCounts(CacheHost, CachePort);
                peakWaiters = Math.Max(peakWaiters, sample.Waiters);
                peakPending = Math.Max(peakPending, sample.Pending);
                await Task.Delay(200, ct);
            }

            var midHold = host.Pool.GetEndpointCounts(CacheHost, CachePort);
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
            var deadline = rows.Count(static r => ((dynamic)r).Kind == "Deadline");
            var after = Snapshot(host);
            var ep = host.Pool.GetEndpointCounts(CacheHost, CachePort);

            // Genuine remote NotFound is classified separately from pool-saturation failure.
            Assert.Equal(0, temporary);
            Assert.Equal(0, deadline);
            Assert.True(
                peakWaiters > 0 || peakPending > 0,
                $"Expected admitted waiters during hold; peakWaiters={peakWaiters} peakPending={peakPending} midHold waiters={midHold.Waiters}.");
            Assert.Equal(0, ep.Waiters);
            Assert.Equal(0, ep.Pending);
            Assert.True(
                success == ids.Count - notFound,
                $"Pool path delivery incomplete after excluding remote NotFound; success={success} notFound={notFound} temporary={temporary}.");
            Assert.True(
                success >= 10,
                $"Live Scenario C expected most customer deliveries after Found; success={success} notFound={notFound} temporary={temporary}.");

            return new
            {
                Scenario = "C",
                Name = "Live upstream Found collection under 12s CacheListener saturation",
                HoldSeconds = 12,
                RetentionCoolDownSeconds = retentionCoolDownSeconds,
                ConfirmedMessageIds = ids,
                Preconfirm = new
                {
                    Candidates = candidates.Count,
                    Confirmed = confirmed.Count,
                    Rows = preconfirmRows,
                },
                CountsWhileHeld = new { atHold.Connections, atHold.Idle, atHold.Pending, atHold.Waiters },
                CountsMidHold = new { midHold.Connections, midHold.Idle, midHold.Pending, midHold.Waiters },
                PeakDuringHold = new { Waiters = peakWaiters, Pending = peakPending },
                Success = success,
                Temporary = temporary,
                NotFound = notFound,
                Deadline = deadline,
                RemoteNotFoundExcludedFromPoolFailure = notFound,
                PoolAfter = after,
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

    private async Task<object> RunPendingBoundaryAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        // Pool-only: no Article Work / upstream load.
        var hold = await OccupyEndpointAsync(host, count: 32, ct);
        try
        {
            var waiters = new List<Task<(BackFillerNntpLease? Lease, string? Failure)>>();
            for (var i = 0; i < 32; i++)
            {
                waiters.Add(host.Pool.AcquireAsync(CacheHost, CachePort, ct).AsTask());
            }

            await Task.Delay(200, ct);
            var atLimit = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            Assert.Equal(64, atLimit.Pending);

            var rejected = await host.Pool.AcquireAsync(CacheHost, CachePort, ct);
            Assert.Null(rejected.Lease);
            Assert.Contains("pending", rejected.Failure ?? string.Empty, StringComparison.Ordinal);

            await hold.DisposeAsync();
            hold = null;

            var drained = 0;
            foreach (var w in waiters)
            {
                var (lease, failure) = await w;
                if (lease is not null)
                {
                    drained++;
                    await host.Pool.ReleaseAsync(lease);
                }
                else
                {
                    _output.WriteLine("waiter failure: " + failure);
                }
            }

            var recover = host.Pool.GetEndpointCounts(CacheHost, CachePort);
            Assert.Equal(0, recover.Waiters);
            return new
            {
                Scenario = "D",
                Name = "Pending admission boundary (pool-only, no upstream)",
                HeldLeases = 32,
                ExtraWaitersStarted = 32,
                CountsWhileSaturated = new { atLimit.Connections, atLimit.Idle, atLimit.Pending, atLimit.Waiters },
                RejectedFailure = rejected.Failure,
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

    private async Task<object> RunEstablishPressureAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var ready = 0;
        var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var outcomes = new ConcurrentBag<object>();
        var establishingPeak = 0;
        using var samplerCts = new CancellationTokenSource();
        var sampler = Task.Run(async () =>
        {
            while (!samplerCts.IsCancellationRequested)
            {
                establishingPeak = Math.Max(establishingPeak, host.Pool.GetSnapshot().Establishing);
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
        await samplerCts.CancelAsync();
        await sampler;

        foreach (var lease in held)
        {
            await host.Pool.ReleaseAsync(lease);
        }

        var ok = outcomes.Count(static o => ((dynamic)o).Ok);
        var fail = outcomes.Count - ok;
        Assert.True(ok <= 32);
        Assert.True(fail > 0);
        return new
        {
            Scenario = "E",
            Name = "Establishment/hand-off pressure (pool-only)",
            WaveSize = 40,
            AcquiredOk = ok,
            Failed = fail,
            EstablishingPeak = establishingPeak,
            PoolAfterRelease = Snapshot(host),
            Failures = outcomes.Where(static o => !((dynamic)o).Ok).Take(10).ToArray(),
        };
    }

    private async Task<object> RunRecoveryAsync(Phase5RealReaderHost host, CancellationToken ct)
    {
        var ids = LoadKnownGoodOrWorkload(6);
        Assert.True(ids.Count >= 6, "Recovery needs known-good Message-IDs.");
        var cycles = new List<object>();
        for (var cycle = 0; cycle < 3; cycle++)
        {
            var hold = await OccupyEndpointAsync(host, count: 32, ct);
            var batch = ids.Skip(cycle * 2).Take(2).ToList();
            if (batch.Count == 0)
            {
                batch = ids.Take(2).ToList();
            }

            var clients = new NntpScaleClient[batch.Count];
            for (var i = 0; i < batch.Count; i++)
            {
                clients[i] = await ConnectAuthAsync(host, ct);
            }

            var pending = new Task<object>[batch.Count];
            for (var i = 0; i < batch.Count; i++)
            {
                var idx = i;
                pending[idx] = RetrieveOneAsync(clients[idx], batch[idx], host, ct);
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
            });
            Assert.Equal(0, counts.Waiters);
            Assert.Equal(0, counts.Pending);
        }

        return new { Scenario = "F", Name = "Live recovery cycles", Cycles = cycles, Pool = Snapshot(host) };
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

    private static async Task<LivePreflight> RequireLiveUpstreamOrThrowAsync()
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

        async Task<(int Consumers, int Messages)> QueueAsync(string name)
        {
            var json = await http.GetStringAsync("http://198.18.0.3:15672/api/queues/%2F/" + Uri.EscapeDataString(name));
            using var doc = JsonDocument.Parse(json);
            return (
                doc.RootElement.GetProperty("consumers").GetInt32(),
                doc.RootElement.GetProperty("messages").GetInt32());
        }

        var giganews = await QueueAsync("backfiller.giganews");
        var eweka = await QueueAsync("backfiller.eweka");
        if (giganews.Consumers <= 0 || eweka.Consumers <= 0)
        {
            throw new InvalidOperationException(
                $"Refuse publish: expected live BackFiller consumers (giganews={giganews.Consumers}, eweka={eweka.Consumers}).");
        }

        // Local synthetic peer must not be the upstream path for this test.
        var peerListening = IPGlobalProperties.GetIPGlobalProperties()
            .GetActiveTcpListeners()
            .Any(static ep => ep.Port == 11119 && IPAddress.IsLoopback(ep.Address));
        if (peerListening)
        {
            throw new InvalidOperationException(
                "Refuse publish: local peer listening on 127.0.0.1:11119 — live-upstream mode requires real remotes only.");
        }

        var remote119 = 0;
        var loopbackNntp = 0;
        var remotes = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var c in IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpConnections())
        {
            if (c.State != TcpState.Established)
            {
                continue;
            }

            if (c.RemoteEndPoint.Port is not (119 or 563))
            {
                continue;
            }

            if (IPAddress.IsLoopback(c.RemoteEndPoint.Address))
            {
                loopbackNntp++;
                continue;
            }

            remote119++;
            var key = c.RemoteEndPoint.Address + ":" + c.RemoteEndPoint.Port;
            remotes[key] = remotes.TryGetValue(key, out var n) ? n + 1 : 1;
        }

        if (remote119 < 20)
        {
            throw new InvalidOperationException(
                $"Refuse publish: expected remote provider :119/:563 sockets; remote119={remote119} loopbackNntp={loopbackNntp}.");
        }

        if (loopbackNntp > 0)
        {
            throw new InvalidOperationException(
                $"Refuse publish: loopback NNTP sockets present ({loopbackNntp}); LabUpstreamIsolation must not be active.");
        }

        return new LivePreflight(
            giganews.Consumers,
            eweka.Consumers,
            giganews.Messages,
            eweka.Messages,
            remote119,
            loopbackNntp,
            remotes.OrderByDescending(static kv => kv.Value).Take(8)
                .ToDictionary(static kv => kv.Key, static kv => kv.Value));
    }

    private static IReadOnlyList<string> LoadKnownGoodOrWorkload(int count)
    {
        var knownPath = Environment.GetEnvironmentVariable(KnownGoodEnvironmentVariable);
        if (!string.IsNullOrWhiteSpace(knownPath) && File.Exists(knownPath))
        {
            var known = File.ReadAllLines(knownPath).Where(static l => !string.IsNullOrWhiteSpace(l)).ToList();
            if (known.Count > 0)
            {
                return known.Take(Math.Min(count, known.Count)).ToList();
            }
        }

        return LoadMessageIds(count);
    }

    private static IReadOnlyList<string> LoadMessageIds(int count)
    {
        var workload = Environment.GetEnvironmentVariable(WorkloadEnvironmentVariable)
            ?? Path.Combine(FindRepoRoot(), ".artifacts", "phase4-harness", "workload", "main-message-ids.txt");
        var lines = File.ReadAllLines(workload).Where(static l => !string.IsNullOrWhiteSpace(l)).ToList();
        var seed = 42;
        if (int.TryParse(Environment.GetEnvironmentVariable(SeedEnvironmentVariable), out var configured))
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

    private sealed record LivePreflight(
        int ConsumersGiganews,
        int ConsumersEweka,
        int MessagesGiganews,
        int MessagesEweka,
        int Remote119,
        int LoopbackNntp,
        Dictionary<string, int> TopRemoteEndpoints);
}
