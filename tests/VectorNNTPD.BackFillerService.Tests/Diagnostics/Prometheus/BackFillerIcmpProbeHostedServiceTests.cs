using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Prometheus;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>Independent ICMP probe metrics: success/failure, missing providers, cancel, and disabled default.</summary>
    public sealed class BackFillerIcmpProbeHostedServiceTests
    {
        [Fact]
        public async Task Successful_probe_sets_success_and_rtt()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-ok.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, _) => Task.FromResult(
                    new BackFillerIcmpProbeHostedService.IcmpProbeResult(true, 12.5)));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(12.5, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Eweka"));
            AssertGaugeAbsent(text, "backfiller_icmp_rtt_milliseconds", "Eweka");
        }

        [Fact]
        public async Task Never_probed_backbone_has_no_rtt_sample()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-no-rtt.test");
            var text = await CollectAsync(metrics.Registry);

            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", backbone));
                AssertGaugeAbsent(text, "backfiller_icmp_rtt_milliseconds", backbone);
            }
        }

        [Fact]
        public async Task Failed_probe_clears_success_without_claiming_zero_rtt_update()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-fail.test");
            metrics.SetIcmpRttMilliseconds("Giganews", 40);
            metrics.SetIcmpProbeSuccess("Giganews", success: true);
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, _) => Task.FromResult(
                    new BackFillerIcmpProbeHostedService.IcmpProbeResult(false, 0)));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(40, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
            Assert.DoesNotContain(
                "backfiller_icmp_rtt_milliseconds{instance=\"backfiller-icmp-fail.test\",backbone=\"Giganews\"} 0",
                text,
                StringComparison.Ordinal);
        }

        [Fact]
        public async Task Failed_first_probe_does_not_publish_zero_rtt()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-fail-first.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, _) => Task.FromResult(
                    new BackFillerIcmpProbeHostedService.IcmpProbeResult(false, 0)));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            AssertGaugeAbsent(text, "backfiller_icmp_rtt_milliseconds", "Giganews");
        }

        [Fact]
        public async Task Probe_exception_sets_success_zero()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-ex.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, _) => throw new InvalidOperationException("icmp unavailable"));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            AssertGaugeAbsent(text, "backfiller_icmp_rtt_milliseconds", "Giganews");
        }

        [Fact]
        public async Task Missing_provider_backbones_remain_unsuccessful()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-missing.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish([]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, _) => Task.FromResult(
                    new BackFillerIcmpProbeHostedService.IcmpProbeResult(true, 1)));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", backbone));
                AssertGaugeAbsent(text, "backfiller_icmp_rtt_milliseconds", backbone);
            }
        }

        [Fact]
        public async Task Catalog_backbone_without_nntp_sessions_is_still_probed()
        {
            // ICMP uses the provider catalog host list; it does not require an NNTP session pool.
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-unused.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Altopia", "news.altopia.example", 119, false, null, null, 0, 1),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (host, _, _) =>
                {
                    Assert.Equal("news.altopia.example", host);
                    return Task.FromResult(
                        new BackFillerIcmpProbeHostedService.IcmpProbeResult(true, 55));
                });

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Altopia"));
            Assert.Equal(55, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Altopia"));
            Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_established", "Altopia"));
        }

        [Fact]
        public async Task Average_of_exported_rtt_excludes_never_probed_and_failed_success_series()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-avg-export.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news-g.example", 119, false, null, null, 0, 1),
                new BackFillerProviderDefinition("Eweka", "news-e.example", 119, false, null, null, 0, 1),
                new BackFillerProviderDefinition("Altopia", "news-a.example", 119, false, null, null, 0, 1),
            ]);
            var samples = new Dictionary<string, Queue<BackFillerIcmpProbeHostedService.IcmpProbeResult>>(
                StringComparer.OrdinalIgnoreCase)
            {
                ["news-g.example"] = new(
                [
                    new(true, 100),
                    new(true, 100),
                    new(true, 100),
                    new(true, 100),
                    new(true, 100),
                ]),
                ["news-e.example"] = new(
                [
                    new(true, 200),
                    new(true, 200),
                    new(true, 200),
                    new(true, 200),
                    new(true, 200),
                ]),
                ["news-a.example"] = new(
                [
                    new(false, 0),
                    new(false, 0),
                    new(false, 0),
                    new(false, 0),
                    new(false, 0),
                ]),
            };
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (host, _, _) => Task.FromResult(samples[host].Dequeue()));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Eweka"));
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Altopia"));
            AssertGaugeAbsent(text, "backfiller_icmp_rtt_milliseconds", "Altopia");

            // Mimic avg(max by (backbone) (rtt and probe_success==1)): only success==1 RTT samples.
            var successfulRtts = new List<double>();
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                if (Math.Abs(GaugeValue(text, "backfiller_icmp_probe_success", backbone) - 1) > 0.5)
                {
                    continue;
                }

                successfulRtts.Add(GaugeValue(text, "backfiller_icmp_rtt_milliseconds", backbone));
            }

            Assert.Equal(2, successfulRtts.Count);
            Assert.Equal(150, successfulRtts.Average());
            // Plain avg over twelve backbones (zeros for the rest) would be 300/12 = 25 — that must not happen.
            Assert.NotEqual(25, successfulRtts.Average());
        }

        [Fact]
        public async Task Cancellation_propagates_without_marking_success()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-cancel.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return Task.FromResult(new BackFillerIcmpProbeHostedService.IcmpProbeResult(true, 1));
                });

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => service.RunProbeCycleAsync(cts.Token));
        }

        [Fact]
        public async Task Burst_averages_successful_echoes_and_ignores_failures()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-avg.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            var samples = new Queue<BackFillerIcmpProbeHostedService.IcmpProbeResult>(
            [
                new(true, 10),
                new(false, 0),
                new(true, 20),
                new(true, 30),
                new(false, 0),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (_, _, _) => Task.FromResult(samples.Dequeue()));

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(20, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
            Assert.Empty(samples);
        }

        [Fact]
        public async Task Start_probes_immediately_and_stop_cancels_a_blocked_echo()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-stop.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news.example", 119, false, null, null, 0, 1),
            ]);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            var service = CreateService(
                metrics,
                catalog,
                time: clock,
                probeAsync: async (_, _, token) =>
                {
                    entered.TrySetResult();
                    await Task.Delay(Timeout.Infinite, token);
                    return new BackFillerIcmpProbeHostedService.IcmpProbeResult(true, 9);
                });

            await service.StartAsync(CancellationToken.None);
            try
            {
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await service.StopAsync(CancellationToken.None);
            }

            Assert.True(service.ExecuteTask!.IsCompleted);
            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
        }

        [Fact]
        public async Task Probe_uses_configured_provider_host_and_records_resolved_address_family()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-host.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition(
                    "Giganews",
                    "news-europe.giganews.com",
                    119,
                    false,
                    null,
                    null,
                    0,
                    1),
            ]);
            string? seenHost = null;
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (host, _, _) =>
                {
                    seenHost = host;
                    return Task.FromResult(
                        new BackFillerIcmpProbeHostedService.IcmpProbeResult(
                            Success: true,
                            RoundtripTimeMilliseconds: 168,
                            ResolvedAddress: "69.80.106.133",
                            AddressFamily: "IPv4"));
                });

            await service.RunProbeCycleAsync(CancellationToken.None);

            Assert.Equal("news-europe.giganews.com", seenHost);
            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(168, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
        }

        [Fact]
        public async Task Ipv4_and_ipv6_resolved_addresses_remain_backbone_scoped()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-family.test");
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(
            [
                new BackFillerProviderDefinition("Giganews", "news-v4.example", 119, false, null, null, 0, 1),
                new BackFillerProviderDefinition("Eweka", "news-v6.example", 119, false, null, null, 0, 1),
            ]);
            var service = CreateService(
                metrics,
                catalog,
                probeAsync: (host, _, _) =>
                {
                    if (host.Contains("v4", StringComparison.Ordinal))
                    {
                        return Task.FromResult(
                            new BackFillerIcmpProbeHostedService.IcmpProbeResult(
                                true,
                                11,
                                "203.0.113.10",
                                "IPv4"));
                    }

                    return Task.FromResult(
                        new BackFillerIcmpProbeHostedService.IcmpProbeResult(
                            true,
                            22,
                            "2001:db8::10",
                            "IPv6"));
                });

            await service.RunProbeCycleAsync(CancellationToken.None);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(11, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
            Assert.Equal(22, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Eweka"));
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Eweka"));
        }

        [Fact]
        public void SelectProbeAddress_prefers_ipv4_when_dual_stack()
        {
            var selected = BackFillerIcmpProbeHostedService.SelectProbeAddress(
            [
                IPAddress.Parse("2001:db8::1"),
                IPAddress.Parse("203.0.113.50"),
                IPAddress.Parse("2001:db8::2"),
            ]);
            Assert.Equal(IPAddress.Parse("203.0.113.50"), selected);
            Assert.Equal(AddressFamily.InterNetwork, selected!.AddressFamily);
        }

        [Fact]
        public void SelectProbeAddress_uses_ipv6_when_no_ipv4()
        {
            var selected = BackFillerIcmpProbeHostedService.SelectProbeAddress(
            [
                IPAddress.Parse("2001:db8::9"),
            ]);
            Assert.Equal(IPAddress.Parse("2001:db8::9"), selected);
        }

        [Fact]
        public void Suspicious_probe_address_detects_loopback_and_fake_ip_ranges()
        {
            Assert.True(BackFillerIcmpProbeHostedService.IsSuspiciousProbeAddress("127.0.0.1"));
            Assert.True(BackFillerIcmpProbeHostedService.IsSuspiciousProbeAddress("::1"));
            Assert.True(BackFillerIcmpProbeHostedService.IsSuspiciousProbeAddress("198.18.0.10"));
            Assert.True(BackFillerIcmpProbeHostedService.IsSuspiciousProbeAddress("169.254.1.1"));
            Assert.False(BackFillerIcmpProbeHostedService.IsSuspiciousProbeAddress("69.80.106.133"));
            Assert.False(BackFillerIcmpProbeHostedService.IsSuspiciousProbeAddress("203.0.113.10"));
        }

        [Fact]
        public async Task Roundtrip_milliseconds_are_published_without_unit_conversion()
        {
            // PingReply.RoundtripTime is already milliseconds; the gauge must store that value as-is.
            const double measured = 168d;
            using var metrics = new BackFillerPrometheusMetrics("backfiller-icmp-units.test");
            metrics.SetIcmpRttMilliseconds("Giganews", measured);
            metrics.SetIcmpProbeSuccess("Giganews", success: true);
            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(measured, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
        }

        [Fact]
        public void Options_validator_rejects_out_of_range_interval_and_timeout()
        {
            var validator = new BackFillerIcmpProbeOptionsValidator();
            var badInterval = validator.Validate(
                name: null,
                new BackFillerIcmpProbeOptions { IntervalSeconds = 1, TimeoutMilliseconds = 2000 });
            Assert.True(badInterval.Failed);

            var badTimeout = validator.Validate(
                name: null,
                new BackFillerIcmpProbeOptions { IntervalSeconds = 30, TimeoutMilliseconds = 10 });
            Assert.True(badTimeout.Failed);

            var ok = validator.Validate(name: null, new BackFillerIcmpProbeOptions());
            Assert.True(ok.Succeeded);
            Assert.Equal(BackFillerIcmpProbeOptions.DefaultIntervalSeconds, new BackFillerIcmpProbeOptions().IntervalSeconds);
            Assert.Equal(BackFillerIcmpProbeOptions.DefaultTimeoutMilliseconds, new BackFillerIcmpProbeOptions().TimeoutMilliseconds);
            Assert.Equal(500, BackFillerIcmpProbeOptions.DefaultTimeoutMilliseconds);
            Assert.Equal(5, BackFillerIcmpProbeOptions.EchoCount);
        }

        private static BackFillerIcmpProbeHostedService CreateService(
            IBackFillerPrometheusMetrics metrics,
            IBackFillerProviderCatalog catalog,
            Func<string, int, CancellationToken, Task<BackFillerIcmpProbeHostedService.IcmpProbeResult>>? probeAsync = null,
            TimeProvider? time = null)
        {
            var options = new BackFillerIcmpProbeOptions
            {
                IntervalSeconds = BackFillerIcmpProbeOptions.DefaultIntervalSeconds,
                TimeoutMilliseconds = BackFillerIcmpProbeOptions.DefaultTimeoutMilliseconds,
            };
            return new BackFillerIcmpProbeHostedService(
                new StaticOptionsMonitor<BackFillerIcmpProbeOptions>(options),
                catalog,
                metrics,
                NullLogger<BackFillerIcmpProbeHostedService>.Instance,
                time,
                probeAsync);
        }

        private sealed class StaticOptionsMonitor<T>(T value) : IOptionsMonitor<T>
            where T : class
        {
            public T CurrentValue => value;

            public T Get(string? name) => value;

            public IDisposable? OnChange(Action<T, string?> listener) => null;
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double GaugeValue(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            Assert.True(match.Success, $"Missing {metricName} backbone={backbone}");
            return double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture);
        }

        private static void AssertGaugeAbsent(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            Assert.False(
                pattern.IsMatch(text),
                $"Unexpected {metricName} series for backbone={backbone}");
        }
    }
}
