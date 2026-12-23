using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Prometheus;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// TLS validation for the production Pushgateway handler (standard OS trust) and
    /// positive HTTPS cases via a test-only CustomRootTrust handler (no machine trust changes).
    /// </summary>
    public sealed class PrometheusPushExporterTlsValidationTests
    {
        [Fact]
        public void Production_push_handler_uses_platform_tls_without_bypass_callback()
        {
            using var handler = PrometheusPushExporterHostedService.CreateDefaultPushHttpHandler();
            Assert.False(handler.AllowAutoRedirect);
            Assert.Null(handler.SslOptions.RemoteCertificateValidationCallback);
            Assert.Null(handler.SslOptions.CertificateChainPolicy);
            Assert.Equal(TimeSpan.FromSeconds(10), handler.PooledConnectionIdleTimeout);
            Assert.Equal(Timeout.InfiniteTimeSpan, handler.PooledConnectionLifetime);
            Assert.Equal(Timeout.InfiniteTimeSpan, handler.ConnectTimeout);
        }

        [Fact]
        public async Task Untrusted_self_signed_certificate_is_rejected_by_production_handler()
        {
            using var cert = PrometheusPushTlsCertificates.CreateSelfSignedServer("localhost");
            await using var server = LoopbackHttpsPushgateway.Start(cert);
            using var handler = PrometheusPushExporterHostedService.CreateDefaultPushHttpHandler();
            await using var context = await CreateContextAsync(server.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(0, CounterValue(text, "backfiller_prometheus_push_successes_total"));
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_failures_total"));
            Assert.Equal(0, server.AcceptedPosts);
            Assert.NotNull(context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Expired_certificate_is_rejected()
        {
            using var ca = PrometheusPushTlsCertificates.CreateCertificateAuthority(
                notBefore: DateTimeOffset.UtcNow.AddYears(-2));
            using var leaf = PrometheusPushTlsCertificates.CreateIssuedServer(
                ca,
                "localhost",
                notBefore: DateTimeOffset.UtcNow.AddDays(-40),
                notAfter: DateTimeOffset.UtcNow.AddDays(-1));
            await using var server = LoopbackHttpsPushgateway.Start(Clone(leaf));
            using var handler = PrometheusPushTlsCertificates.CreateTestOnlyTrustedHandler(ca);
            await using var context = await CreateContextAsync(server.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            Assert.Equal(0, server.AcceptedPosts);
            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_failures_total"));
        }

        [Fact]
        public async Task Hostname_mismatch_is_rejected()
        {
            using var ca = PrometheusPushTlsCertificates.CreateCertificateAuthority();
            using var leaf = PrometheusPushTlsCertificates.CreateIssuedServer(ca, "pushgateway.invalid");
            await using var server = LoopbackHttpsPushgateway.Start(Clone(leaf));
            using var handler = PrometheusPushTlsCertificates.CreateTestOnlyTrustedHandler(ca);
            await using var context = await CreateContextAsync(server.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            Assert.Equal(0, server.AcceptedPosts);
            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_failures_total"));
        }

        [Fact]
        public void Child_certificate_validity_is_contained_within_issuer_validity()
        {
            // Repeated construction must remain deterministic: child NotAfter must never exceed the issuer.
            for (var i = 0; i < 50; i++)
            {
                using var root = PrometheusPushTlsCertificates.CreateCertificateAuthority(
                    "VectorNNTPD Pushgateway Root " + i);
                using var intermediate = PrometheusPushTlsCertificates.CreateIntermediateAuthority(
                    root,
                    "VectorNNTPD Pushgateway Intermediate " + i);

                Assert.True(
                    intermediate.NotBefore.ToUniversalTime() >= root.NotBefore.ToUniversalTime(),
                    $"Iteration {i}: intermediate.NotBefore must be >= root.NotBefore.");
                Assert.True(
                    intermediate.NotAfter.ToUniversalTime() <= root.NotAfter.ToUniversalTime(),
                    $"Iteration {i}: intermediate.NotAfter must be <= root.NotAfter.");

                using var leaf = PrometheusPushTlsCertificates.CreateIssuedServer(
                    root,
                    "localhost",
                    intermediateSigner: intermediate);

                Assert.True(
                    leaf.NotBefore.ToUniversalTime() >= intermediate.NotBefore.ToUniversalTime(),
                    $"Iteration {i}: leaf.NotBefore must be >= intermediate.NotBefore.");
                Assert.True(
                    leaf.NotAfter.ToUniversalTime() <= intermediate.NotAfter.ToUniversalTime(),
                    $"Iteration {i}: leaf.NotAfter must be <= intermediate.NotAfter.");
            }
        }

        [Fact]
        public async Task Incomplete_certificate_chain_is_rejected()
        {
            using var root = PrometheusPushTlsCertificates.CreateCertificateAuthority("VectorNNTPD Pushgateway Root");
            using var intermediate = PrometheusPushTlsCertificates.CreateIntermediateAuthority(root);
            using var leaf = PrometheusPushTlsCertificates.CreateIssuedServer(
                root,
                "localhost",
                intermediateSigner: intermediate);
            await using var server = LoopbackHttpsPushgateway.Start(Clone(leaf), extraChain: null);
            using var handler = PrometheusPushTlsCertificates.CreateTestOnlyTrustedHandler(root);
            await using var context = await CreateContextAsync(server.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            Assert.Equal(0, server.AcceptedPosts);
            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_failures_total"));
        }

        [Fact]
        public async Task Missing_server_auth_eku_is_rejected()
        {
            using var ca = PrometheusPushTlsCertificates.CreateCertificateAuthority();
            using var leaf = PrometheusPushTlsCertificates.CreateIssuedServer(
                ca,
                "localhost",
                includeServerAuthEku: false);
            await using var server = LoopbackHttpsPushgateway.Start(Clone(leaf));
            using var handler = PrometheusPushTlsCertificates.CreateTestOnlyTrustedHandler(ca);
            await using var context = await CreateContextAsync(server.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            Assert.Equal(0, server.AcceptedPosts);
            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_failures_total"));
        }

        [Fact]
        public async Task Trusted_https_certificate_is_accepted_with_test_only_trust_setup()
        {
            using var ca = PrometheusPushTlsCertificates.CreateCertificateAuthority();
            using var leaf = PrometheusPushTlsCertificates.CreateIssuedServer(ca, "localhost");
            await using var server = LoopbackHttpsPushgateway.Start(Clone(leaf));
            using var handler = PrometheusPushTlsCertificates.CreateTestOnlyTrustedHandler(ca);
            await using var context = await CreateContextAsync(server.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_successes_total"));
            Assert.Equal(0, CounterValue(text, "backfiller_prometheus_push_failures_total"));
            Assert.Equal(1, server.AcceptedPosts);
        }

        [Fact]
        public async Task Certificate_failure_does_not_stop_exporter_and_recovers_after_trusted_endpoint()
        {
            using var badCert = PrometheusPushTlsCertificates.CreateSelfSignedServer("localhost");
            await using var badServer = LoopbackHttpsPushgateway.Start(badCert);

            using var ca = PrometheusPushTlsCertificates.CreateCertificateAuthority();
            using var goodLeaf = PrometheusPushTlsCertificates.CreateIssuedServer(ca, "localhost");
            await using var goodServer = LoopbackHttpsPushgateway.Start(Clone(goodLeaf));

            using var handler = PrometheusPushTlsCertificates.CreateTestOnlyTrustedHandler(ca);
            await using var context = await CreateContextAsync(badServer.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();
            var afterFail = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(afterFail, "backfiller_prometheus_push_failures_total"));
            Assert.NotNull(context.Exporter.ActiveEndpoint);

            context.Shared.Set(goodServer.MetricsBaseUri.ToString());
            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var afterOk = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(afterOk, "backfiller_prometheus_push_successes_total"));
            Assert.Equal(1, CounterValue(afterOk, "backfiller_prometheus_push_failures_total"));
            Assert.Equal(1, goodServer.AcceptedPosts);
            Assert.Equal(0, badServer.AcceptedPosts);
        }

        [Fact]
        public async Task Explicit_http_endpoint_still_publishes_without_tls()
        {
            await using var httpServer = await LoopbackHttpPushgateway.StartAsync();
            using var handler = PrometheusPushExporterHostedService.CreateDefaultPushHttpHandler();
            await using var context = await CreateContextAsync(httpServer.MetricsBaseUri.ToString(), handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Equal(1, CounterValue(text, "backfiller_prometheus_push_successes_total"));
            Assert.Equal(1, httpServer.AcceptedPosts);
        }

        [Fact]
        public void Https_url_is_not_rewritten_to_http()
        {
            Assert.True(
                PrometheusUrlInterpreter.TryResolvePushEndpoint(
                    "https://admin.example/pushgateway/metrics",
                    out var endpoint,
                    out _));
            Assert.StartsWith("https://", endpoint, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("http://admin.example", endpoint, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Test_helpers_do_not_open_windows_certificate_stores()
        {
            var source = File.ReadAllText(LocateSource("PrometheusPushTlsCertificates.cs"));
            Assert.DoesNotContain("X509Store", source, StringComparison.Ordinal);
            Assert.DoesNotContain("StoreName", source, StringComparison.Ordinal);
            Assert.DoesNotContain("DangerousAcceptAnyServerCertificateValidator", source, StringComparison.Ordinal);
        }

        private static X509Certificate2 Clone(X509Certificate2 certificate) =>
            X509CertificateLoader.LoadPkcs12(
                certificate.Export(X509ContentType.Pfx),
                password: null as string,
                X509KeyStorageFlags.Exportable | X509KeyStorageFlags.UserKeySet);

        private static string LocateSource(string fileName)
        {
            // bin/x64/Release/net10.0 → project dir (five levels), then repo root (sixth).
            var root = Path.GetFullPath(Path.Join(AppContext.BaseDirectory, "..", "..", "..", "..", "..", ".."));
            return Path.Join(
                root,
                "tests",
                "VectorNNTPD.BackFillerService.Tests",
                "Diagnostics",
                "Prometheus",
                fileName);
        }

        private static async Task<ExporterContext> CreateContextAsync(
            string? prometheusUrl,
            HttpMessageHandler httpHandler)
        {
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var metrics = new BackFillerPrometheusMetrics(runtime.Fqdn);
            var shared = new FakeSharedCatalogue(prometheusUrl);
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish([]);
            var capacity = new BackboneUsableCapacityState();
            var registry = new NntpProviderRegistry(
                catalog,
                new ScriptedNntpTransportFactory(),
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                },
                TimeSpan.FromSeconds(2),
                NullLogger<NntpProviderRegistry>.Instance,
                capacity);
            var retention = new ArticleRetentionAuthority(
                runtime,
                TimeProvider.System,
                NullLogger<ArticleRetentionAuthority>.Instance);
            var exporter = new PrometheusPushExporterHostedService(
                shared,
                metrics,
                retention,
                registry,
                catalog,
                capacity,
                NullLogger<PrometheusPushExporterHostedService>.Instance,
                TimeProvider.System,
                pushInterval: TimeSpan.FromHours(1),
                httpHandler: httpHandler,
                runtime: runtime);
            await Task.CompletedTask;
            return new ExporterContext(exporter, shared, metrics, registry, retention);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double CounterValue(string text, string metricName)
        {
            foreach (var line in text.Split('\n'))
            {
                if (line.StartsWith('#') || string.IsNullOrWhiteSpace(line))
                {
                    continue;
                }

                var space = line.LastIndexOf(' ');
                if (space <= 0)
                {
                    continue;
                }

                var name = line[..space];
                var brace = name.IndexOf('{');
                if (brace >= 0)
                {
                    name = name[..brace];
                }

                if (string.Equals(name, metricName, StringComparison.Ordinal)
                    && double.TryParse(line[(space + 1)..], out var value))
                {
                    return value;
                }
            }

            return 0;
        }

        private sealed class ExporterContext : IAsyncDisposable
        {
            public ExporterContext(
                PrometheusPushExporterHostedService exporter,
                FakeSharedCatalogue shared,
                BackFillerPrometheusMetrics metrics,
                NntpProviderRegistry registry,
                ArticleRetentionAuthority retention)
            {
                Exporter = exporter;
                Shared = shared;
                Metrics = metrics;
                Registry = registry;
                Retention = retention;
            }

            public PrometheusPushExporterHostedService Exporter { get; }

            public FakeSharedCatalogue Shared { get; }

            public BackFillerPrometheusMetrics Metrics { get; }

            public NntpProviderRegistry Registry { get; }

            public ArticleRetentionAuthority Retention { get; }

            public async ValueTask DisposeAsync()
            {
                await Exporter.DisposeAsync().ConfigureAwait(false);
                await Registry.DisposeAsync().ConfigureAwait(false);
                await Retention.DisposeAsync().ConfigureAwait(false);
                Metrics.Dispose();
            }
        }

        private sealed class FakeSharedCatalogue : INntpSharedConfigurationCatalogue
        {
            private NntpSharedConfiguration _current;

            public FakeSharedCatalogue(string? prometheusUrl) => _current = Create(prometheusUrl);

            public NntpSharedConfiguration Current => _current;

            public void Set(string? prometheusUrl) => _current = Create(prometheusUrl);

            private static NntpSharedConfiguration Create(string? prometheusUrl) =>
                new(
                    MaxArticleBytes: 1024 * 1024,
                    SiteName: "news.example",
                    PrometheusUrl: prometheusUrl,
                    AcmeDirectoryUrl: "https://acme.example/directory",
                    AcmeRenewalThresholdDays: 30,
                    CloudFlareZoneId: "zone",
                    DnsSuffix: "example.test",
                    XTraceKey: SuccessfulNntpDbConnectionFactory.TestXTraceKey,
                    AccountCacheEncryptionKey: SuccessfulNntpDbConnectionFactory.TestAccountCacheEncryptionKey);
        }

        private sealed class LoopbackHttpPushgateway : IAsyncDisposable
        {
            private readonly HttpListener _listener;
            private readonly CancellationTokenSource _cts = new();
            private readonly Task _loop;
            private int _acceptedPosts;

            private LoopbackHttpPushgateway(HttpListener listener, Uri metricsBaseUri)
            {
                _listener = listener;
                MetricsBaseUri = metricsBaseUri;
                _loop = PumpAsync(_cts.Token);
            }

            public Uri MetricsBaseUri { get; }

            public int AcceptedPosts => Volatile.Read(ref _acceptedPosts);

            public static async Task<LoopbackHttpPushgateway> StartAsync()
            {
                var port = GetFreePort();
                var prefix = $"http://127.0.0.1:{port}/";
                var listener = new HttpListener();
                listener.Prefixes.Add(prefix);
                listener.Start();
                await Task.Yield();
                return new LoopbackHttpPushgateway(listener, new Uri(prefix + "metrics"));
            }

            private static int GetFreePort()
            {
                using var probe = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
                probe.Start();
                var port = ((IPEndPoint)probe.LocalEndpoint).Port;
                probe.Stop();
                return port;
            }

            private async Task PumpAsync(CancellationToken cancellationToken)
            {
                try
                {
                    while (!cancellationToken.IsCancellationRequested)
                    {
                        var context = await _listener.GetContextAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
                        if (string.Equals(context.Request.HttpMethod, "POST", StringComparison.OrdinalIgnoreCase))
                        {
                            Interlocked.Increment(ref _acceptedPosts);
                        }

                        using (var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8))
                        {
                            _ = await reader.ReadToEndAsync(cancellationToken).ConfigureAwait(false);
                        }

                        context.Response.StatusCode = (int)HttpStatusCode.OK;
                        context.Response.Close();
                    }
                }
                catch (Exception) when (cancellationToken.IsCancellationRequested)
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
                catch (HttpListenerException)
                {
                    // The listener is already closed; teardown continues.
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
                catch (InvalidOperationException)
                {
                    // The target is already in the state this cleanup expects.
                }
            }

            public async ValueTask DisposeAsync()
            {
                await _cts.CancelAsync().ConfigureAwait(false);
                try
                {
                    _listener.Stop();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }

                try
                {
                    await _loop.WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    // The bounded wait expired; teardown continues.
                }
                catch (OperationCanceledException)
                {
                    // Cancellation is the expected outcome of this wait.
                }

                _listener.Close();
                _cts.Dispose();
            }
        }
    }
}
