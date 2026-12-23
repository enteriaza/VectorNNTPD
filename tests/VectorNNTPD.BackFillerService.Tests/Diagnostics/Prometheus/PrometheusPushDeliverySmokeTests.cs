using System.Net;
using System.Text;
using Prometheus;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Verifies MetricPusher delivers exposition text to a local HTTP listener (Pushgateway-shaped endpoint).
    /// </summary>
    public sealed class PrometheusPushDeliverySmokeTests
    {
        [Fact]
        public async Task MetricPusher_delivers_registry_text_to_local_listener()
        {
            var prefix = $"http://127.0.0.1:{GetFreePort()}/";
            using var listener = new HttpListener();
            listener.Prefixes.Add(prefix);
            listener.Start();

            var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var accept = Task.Run(async () =>
            {
                var context = await listener.GetContextAsync().ConfigureAwait(false);
                using var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8);
                var body = await reader.ReadToEndAsync().ConfigureAwait(false);
                context.Response.StatusCode = 200;
                context.Response.Close();
                received.TrySetResult(body);
            });

            using var metrics = new BackFillerPrometheusMetrics("backfiller-smoke.test.example");
            metrics.RecordArticleWorkReceived("Giganews");
            metrics.AdjustActiveArticles("Giganews", 1);
            metrics.AdjustActiveArticles("Giganews", -1);

            using var pusher = new MetricPusher(new MetricPusherOptions
            {
                Endpoint = prefix.TrimEnd('/') + "/metrics",
                Job = PrometheusPushExporterHostedService.JobName,
                Instance = metrics.Instance,
                Registry = metrics.Registry,
                IntervalMilliseconds = 250,
            });
            pusher.Start();
            try
            {
                var body = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Contains("backfiller_article_work_received_total", body, StringComparison.Ordinal);
                Assert.Contains("backbone=\"Giganews\"", body, StringComparison.Ordinal);
                Assert.Contains("instance=\"backfiller-smoke.test.example\"", body, StringComparison.Ordinal);
            }
            finally
            {
                pusher.Stop();
                listener.Stop();
                await accept.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }

        private static int GetFreePort()
        {
            using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }
    }
}
