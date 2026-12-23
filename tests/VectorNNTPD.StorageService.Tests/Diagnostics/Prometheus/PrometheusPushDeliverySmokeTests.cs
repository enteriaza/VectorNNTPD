using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Verifies the real exporter loop delivers exposition text to a local HTTP listener (Pushgateway-shaped endpoint).
    /// </summary>
    [Collection(StoragePrometheusAmbientCollection.Name)]
    public sealed class PrometheusPushDeliverySmokeTests
    {
        [Fact]
        public async Task Exporter_loop_delivers_registry_text_to_local_listener()
        {
            var prefix = $"http://127.0.0.1:{GetFreePort()}/";
            using var listener = new HttpListener();
            listener.Prefixes.Add(prefix);
            listener.Start();

            var received = new TaskCompletionSource<(string Path, string Body)>(TaskCreationOptions.RunContinuationsAsynchronously);
            var accept = Task.Run(async () =>
            {
                try
                {
                    while (true)
                    {
                        var context = await listener.GetContextAsync().ConfigureAwait(false);
                        string body;
                        using (var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8))
                        {
                            body = await reader.ReadToEndAsync().ConfigureAwait(false);
                        }

                        context.Response.StatusCode = 200;
                        context.Response.Close();
                        received.TrySetResult((context.Request.Url!.AbsolutePath, body));
                    }
                }
                catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException or InvalidOperationException)
                {
                    // Listener stopped by the test.
                }
            });

            using var metrics = new StoragePrometheusMetrics("cache-smoke.test.example");
            metrics.RecordTakeThisReceived();
            metrics.RecordTakeThisOutcome(StoragePrometheusOutcomes.TakeThis.Accepted);

            await using var exporter = new PrometheusPushExporterHostedService(
                new FixedCatalogue(prefix.TrimEnd('/') + "/metrics"),
                metrics,
                store: null,
                new HotSegmentMigrationMetrics(),
                new ScriptedStorageVolumeRegistry(),
                new StorageCapacitySnapshotState(),
                NullLogger<PrometheusPushExporterHostedService>.Instance,
                TimeProvider.System,
                pushInterval: TimeSpan.FromMilliseconds(100),
                httpHandler: null,
                installAmbientMetrics: false);

            await exporter.StartAsync(CancellationToken.None);
            try
            {
                var (path, body) = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal("/metrics/job/vectornntpd_storage/instance/cache-smoke.test.example", path);
                Assert.Contains("storage_takethis_received_total", body, StringComparison.Ordinal);
                Assert.Contains("result=\"accepted\"", body, StringComparison.Ordinal);
                Assert.Contains("instance=\"cache-smoke.test.example\"", body, StringComparison.Ordinal);
            }
            finally
            {
                await exporter.StopAsync(CancellationToken.None);
                listener.Stop();
                await accept.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        private sealed class FixedCatalogue : INntpSharedConfigurationCatalogue
        {
            private readonly NntpSharedConfiguration _current;

            public FixedCatalogue(string prometheusUrl)
            {
                _current = new NntpSharedConfiguration(
                    MaxArticleBytes: 1024 * 1024,
                    SiteName: "news.example",
                    PrometheusUrl: prometheusUrl,
                    AcmeDirectoryUrl: "https://acme.example/directory",
                    AcmeRenewalThresholdDays: 30,
                    CloudFlareZoneId: "zone",
                    DnsSuffix: "example.test",
                    XTraceKey: FakeNntpDbConnectionFactory.TestXTraceKey,
                    AccountCacheEncryptionKey: FakeNntpDbConnectionFactory.TestAccountCacheEncryptionKey);
            }

            public NntpSharedConfiguration Current => _current;
        }
    }
}
