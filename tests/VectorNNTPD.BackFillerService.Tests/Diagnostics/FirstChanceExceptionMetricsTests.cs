using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Diagnostics;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics
{
    /// <summary>Regression for opt-in first-chance provenance (Phase 12/13).</summary>
    public sealed class FirstChanceExceptionMetricsTests
    {
        [Fact]
        public async Task Disabled_by_default_does_not_subscribe()
        {
            var metrics = new FirstChanceExceptionMetrics(
                Options.Create(new FirstChanceExceptionOptions { Enabled = false }),
                NullLogger<FirstChanceExceptionMetrics>.Instance);

            await metrics.StartAsync(CancellationToken.None);
            try
            {
                try
                {
                    throw new InvalidOperationException("probe");
                }
                catch (InvalidOperationException)
                {
                    // expected
                }

                Assert.Equal(0, metrics.Total);
            }
            finally
            {
                await metrics.StopAsync(CancellationToken.None);
                metrics.Dispose();
            }
        }

        [Fact]
        public async Task Enabled_counts_first_chance_without_swallowing()
        {
            var metrics = new FirstChanceExceptionMetrics(
                Options.Create(new FirstChanceExceptionOptions { Enabled = true, StackSamplePeriod = 1 }),
                NullLogger<FirstChanceExceptionMetrics>.Instance);

            await metrics.StartAsync(CancellationToken.None);
            try
            {
                var before = metrics.Total;
                try
                {
                    throw new InvalidOperationException("phase13-first-chance-probe");
                }
                catch (InvalidOperationException)
                {
                    // Must still be catchable — metrics must not handle the exception.
                }

                Assert.True(metrics.Total > before);
                Assert.True(
                    metrics.SnapshotByType().ContainsKey(typeof(InvalidOperationException).FullName!));
                Assert.NotEmpty(metrics.SnapshotFingerprints());
            }
            finally
            {
                await metrics.StopAsync(CancellationToken.None);
                metrics.Dispose();
            }
        }

        [Fact]
        public async Task Export_writes_json_when_directory_configured()
        {
            var dir = Path.Combine(Path.GetTempPath(), "vnntpd-fc-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var metrics = new FirstChanceExceptionMetrics(
                    Options.Create(new FirstChanceExceptionOptions
                    {
                        Enabled = true,
                        ExportDirectory = dir,
                        StackSamplePeriod = 1,
                    }),
                    NullLogger<FirstChanceExceptionMetrics>.Instance);

                await metrics.StartAsync(CancellationToken.None);
                try
                {
                    throw new InvalidOperationException("export-probe");
                }
                catch (InvalidOperationException)
                {
                }

                await metrics.StopAsync(CancellationToken.None);
                metrics.Dispose();

                var files = Directory.GetFiles(dir, "first-chance-*.json");
                Assert.NotEmpty(files);
                var text = await File.ReadAllTextAsync(files[0]);
                Assert.Contains("export-probe", text, StringComparison.Ordinal);
                Assert.Contains("Fingerprints", text, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(dir, recursive: true);
            }
        }
    }
}
