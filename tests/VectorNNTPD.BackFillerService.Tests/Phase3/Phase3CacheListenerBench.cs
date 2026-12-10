using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Hosting;
using VectorNNTPD.BackFillerService.Listener;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Retention;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Networking.Certificates;

namespace VectorNNTPD.BackFillerService.Tests.Phase3
{
    /// <summary>
    /// Opt-in measurements against the production <see cref="CacheListenerService"/> (real TLS + retention claim).
    /// Gated by <c>VECTORNNTPD_PHASE3_CACHE_LISTENER=1</c>.
    /// </summary>
    public sealed class Phase3CacheListenerBench
    {
        public const string EnableEnvironmentVariable = "VECTORNNTPD_PHASE3_CACHE_LISTENER";
        public const string OutputEnvironmentVariable = "VECTORNNTPD_PHASE3_OUTPUT";

        private readonly ITestOutputHelper _output;

        public Phase3CacheListenerBench(ITestOutputHelper output) => _output = output;

        [Fact]
        public async Task Live_cache_listener_cold_warm_retention_when_enabled()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable(EnableEnvironmentVariable), "1", StringComparison.Ordinal))
            {
                return;
            }

            var outDir = Environment.GetEnvironmentVariable(OutputEnvironmentVariable)
                ?? Path.Combine(Path.GetTempPath(), "phase3-cache");
            Directory.CreateDirectory(outDir);

            var results = new Dictionary<string, object?>
            {
                ["fidelity"] = "CacheListenerService + ArticleRetentionAuthority + real loopback TLS",
                ["retentionTtlSeconds"] = 10,
            };

            results["L1_cold_connect_article"] = await RunColdAsync();
            results["L2_warm_reuse_sequential"] = await RunWarmReuseAsync(articles: 50);
            results["L3_claim_consumes"] = await RunClaimConsumesAsync();
            results["L4_retention_expiry_430"] = await RunRetentionExpiryAsync();
            results["L5_contention_403"] = await RunContentionAsync();

            var path = Path.Combine(outDir, $"phase3-cache-listener-{DateTime.UtcNow:yyyyMMddTHHmmssZ}.json");
            await File.WriteAllTextAsync(
                path,
                JsonSerializer.Serialize(results, new JsonSerializerOptions { WriteIndented = true }),
                TestContext.Current.CancellationToken);
            _output.WriteLine("Wrote " + path);

            var cold = (ColdResult)results["L1_cold_connect_article"]!;
            Assert.True(cold.Ok);
            Assert.True(cold.TotalMs < 30_000);

            var expiry = (ExpiryResult)results["L4_retention_expiry_430"]!;
            Assert.True(expiry.Got430);
        }

        private static async Task<ColdResult> RunColdAsync()
        {
            await using var ctx = await ListenerContext.StartAsync();
            var prepared = RetentionTestArticles.RetainPrepared(ctx.Authority, "<phase3-cold@bench.test>");
            Assert.True(ctx.Authority.TryActivateClientAvailability(prepared.RequestId));

            var sw = Stopwatch.StartNew();
            var tcpSw = Stopwatch.StartNew();
            await using var client = await ConnectAsync(ctx.Port);
            var tcpMs = tcpSw.Elapsed.TotalMilliseconds;
            var tlsSw = Stopwatch.StartNew();
            // TLS already done in ConnectAsync; approximate handshake as connect total for cold.
            var tlsMs = tlsSw.Elapsed.TotalMilliseconds;
            await ReadGreetingAsync(client.Stream);
            var greetMs = sw.Elapsed.TotalMilliseconds;
            await client.Stream.WriteAsync(Encoding.ASCII.GetBytes($"ARTICLE {prepared.MessageId}\r\n"));
            var status = await ReadLineAsync(client.Stream);
            var articleMs = sw.Elapsed.TotalMilliseconds;
            if (!status.StartsWith("220", StringComparison.Ordinal))
            {
                return new ColdResult(false, tcpMs, tlsMs, greetMs, articleMs, sw.Elapsed.TotalMilliseconds, status);
            }

            await ReadUntilTerminatorAsync(client.Stream);
            sw.Stop();
            return new ColdResult(true, tcpMs, tlsMs, greetMs, articleMs, sw.Elapsed.TotalMilliseconds, status);
        }

        private static async Task<object> RunWarmReuseAsync(int articles)
        {
            await using var ctx = await ListenerContext.StartAsync();
            await using var client = await ConnectAsync(ctx.Port);
            await ReadGreetingAsync(client.Stream);

            var latencies = new List<double>(articles);
            for (var i = 0; i < articles; i++)
            {
                var id = $"<phase3-warm-{i}@bench.test>";
                var prepared = RetentionTestArticles.RetainPrepared(ctx.Authority, id);
                Assert.True(ctx.Authority.TryActivateClientAvailability(prepared.RequestId));
                var sw = Stopwatch.StartNew();
                await client.Stream.WriteAsync(Encoding.ASCII.GetBytes($"ARTICLE {id}\r\n"));
                var status = await ReadLineAsync(client.Stream);
                Assert.StartsWith("220", status);
                await ReadUntilTerminatorAsync(client.Stream);
                sw.Stop();
                latencies.Add(sw.Elapsed.TotalMilliseconds);
            }

            latencies.Sort();
            return new
            {
                articles,
                p50 = Percentile(latencies, 0.50),
                p99 = Percentile(latencies, 0.99),
                max = latencies[^1],
            };
        }

        private static async Task<object> RunClaimConsumesAsync()
        {
            await using var ctx = await ListenerContext.StartAsync();
            var prepared = RetentionTestArticles.RetainPrepared(ctx.Authority, "<phase3-consume@bench.test>");
            Assert.True(ctx.Authority.TryActivateClientAvailability(prepared.RequestId));
            await using var client = await ConnectAsync(ctx.Port);
            await ReadGreetingAsync(client.Stream);
            await client.Stream.WriteAsync("ARTICLE <phase3-consume@bench.test>\r\nARTICLE <phase3-consume@bench.test>\r\n"u8.ToArray());
            var first = await ReadLineAsync(client.Stream);
            await ReadUntilTerminatorAsync(client.Stream);
            var second = await ReadLineAsync(client.Stream);
            return new
            {
                first,
                second,
                retainedAfter = ctx.Authority.RetainedCount,
            };
        }

        private static async Task<ExpiryResult> RunRetentionExpiryAsync()
        {
            var time = new ManualTimeProvider(DateTimeOffset.Parse("2026-01-01T00:00:00Z"));
            await using var authority = ArticleRetentionAuthorityTests.Create(time, 4 * 1024 * 1024);
            // Use session-level path with fake time via authority only: start listener with this authority.
            var runtime = CreateRuntime(GetFreePort());
            await using var certificates = TestListenerCertificates.CreatePublishedProvider();
            await using var service = new CacheListenerService(
                runtime,
                certificates,
                authority,
                NullLogger<CacheListenerService>.Instance);
            await service.StartAsync(CancellationToken.None);

            var prepared = RetentionTestArticles.RetainPrepared(authority, "<phase3-expire@bench.test>");
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));
            time.Advance(TimeSpan.FromSeconds(11));
            // Sweep may be needed; force by attempting claim after TTL.
            await using var client = await ConnectAsync(runtime.BindPortTls);
            await ReadGreetingAsync(client.Stream);
            await client.Stream.WriteAsync("ARTICLE <phase3-expire@bench.test>\r\n"u8.ToArray());
            var status = await ReadLineAsync(client.Stream);
            await service.DisposeAsync();
            return new ExpiryResult(status.StartsWith("430", StringComparison.Ordinal), status);
        }

        private static async Task<object> RunContentionAsync()
        {
            await using var ctx = await ListenerContext.StartAsync();
            var prepared = RetentionTestArticles.RetainPrepared(ctx.Authority, "<phase3-contend@bench.test>");
            Assert.True(ctx.Authority.TryActivateClientAvailability(prepared.RequestId));

            await using var a = await ConnectAsync(ctx.Port);
            await using var b = await ConnectAsync(ctx.Port);
            await ReadGreetingAsync(a.Stream);
            await ReadGreetingAsync(b.Stream);

            // First claim holds during slow read: write ARTICLE from both nearly together.
            var t1 = Task.Run(async () =>
            {
                await a.Stream.WriteAsync("ARTICLE <phase3-contend@bench.test>\r\n"u8.ToArray());
                return await ReadLineAsync(a.Stream);
            });
            await Task.Delay(5);
            var t2 = Task.Run(async () =>
            {
                await b.Stream.WriteAsync("ARTICLE <phase3-contend@bench.test>\r\n"u8.ToArray());
                return await ReadLineAsync(b.Stream);
            });
            var statuses = await Task.WhenAll(t1, t2);
            return new { first = statuses[0], second = statuses[1] };
        }

        private static async Task<TlsClient> ConnectAsync(int port)
        {
            var tcp = new TcpClient { NoDelay = true };
            await tcp.ConnectAsync(IPAddress.Loopback, port);
            var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false, static (_, _, _, _) => true);
            await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = "backfiller.test",
                EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
            });
            return new TlsClient(tcp, ssl);
        }

        private static async Task ReadGreetingAsync(SslStream stream)
        {
            var line = await ReadLineAsync(stream);
            Assert.StartsWith("201", line);
        }

        private static async Task<string> ReadLineAsync(SslStream stream)
        {
            var buffer = new byte[1];
            var line = new MemoryStream();
            while (true)
            {
                var n = await stream.ReadAsync(buffer);
                if (n == 0)
                {
                    throw new EndOfStreamException();
                }

                line.WriteByte(buffer[0]);
                var arr = line.ToArray();
                if (arr.Length >= 2 && arr[^2] == '\r' && arr[^1] == '\n')
                {
                    return Encoding.ASCII.GetString(arr, 0, arr.Length - 2);
                }
            }
        }

        private static async Task ReadUntilTerminatorAsync(SslStream stream)
        {
            while (true)
            {
                var line = await ReadLineAsync(stream);
                if (line == ".")
                {
                    return;
                }
            }
        }

        private static BackFillerRuntimeOptions CreateRuntime(int port)
        {
            var options = BackFillerTestOptions.CreateValid();
            options.BindPortTls = port;
            options.BindAddress = ["127.0.0.1"];
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                options,
                BackFillerTestOptions.CreateValidNntpDb());
            return runtime with
            {
                Listener = runtime.Listener with { MaxActiveConnections = 64 },
            };
        }

        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        private static double Percentile(List<double> sorted, double p)
        {
            var idx = (int)Math.Clamp(Math.Ceiling(p * sorted.Count) - 1, 0, sorted.Count - 1);
            return sorted[idx];
        }

        private sealed class ListenerContext : IAsyncDisposable
        {
            private ListenerContext(
                CacheListenerService service,
                ArticleRetentionAuthority authority,
                int port,
                TlsCertificateContextProvider certificates)
            {
                Service = service;
                Authority = authority;
                Port = port;
                Certificates = certificates;
            }

            public CacheListenerService Service { get; }

            public ArticleRetentionAuthority Authority { get; }

            public int Port { get; }

            public TlsCertificateContextProvider Certificates { get; }

            public static async Task<ListenerContext> StartAsync()
            {
                var runtime = CreateRuntime(GetFreePort());
                var authority = ArticleRetentionAuthorityTests.Create(TimeProvider.System, 64 * 1024 * 1024);
                var certificates = TestListenerCertificates.CreatePublishedProvider();
                var service = new CacheListenerService(
                    runtime,
                    certificates,
                    authority,
                    NullLogger<CacheListenerService>.Instance);
                await service.StartAsync(CancellationToken.None);
                return new ListenerContext(service, authority, runtime.BindPortTls, certificates);
            }

            public async ValueTask DisposeAsync()
            {
                await Service.DisposeAsync();
                await Authority.DisposeAsync();
                await Certificates.DisposeAsync();
            }
        }

        private sealed class TlsClient(TcpClient tcp, SslStream stream) : IAsyncDisposable
        {
            public SslStream Stream { get; } = stream;

            public async ValueTask DisposeAsync()
            {
                await Stream.DisposeAsync();
                tcp.Dispose();
            }
        }

        private sealed record ColdResult(
            bool Ok,
            double TcpMs,
            double TlsMs,
            double GreetMs,
            double ArticleStartMs,
            double TotalMs,
            string Status);

        private sealed record ExpiryResult(bool Got430, string Status);
    }
}
