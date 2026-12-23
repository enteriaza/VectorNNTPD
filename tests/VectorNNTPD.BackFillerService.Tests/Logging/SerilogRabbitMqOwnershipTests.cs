using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Logging;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Logging
{
    /// <summary>
    /// Locks the ownership boundary: Serilog sink targets stay in BackFiller JSON;
    /// broker connectivity for that sink stays on MySQL-backed <see cref="IRabbitMqService"/>.
    /// </summary>
    public sealed class SerilogRabbitMqOwnershipTests
    {
        /// <summary>Shipped JSON restores the historical Logging:RabbitMQ target section.</summary>
        [Fact]
        public void Production_json_owns_logging_rabbitmq_target_settings()
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(FindProductionConfigurationFile()));
            var rabbit = doc.RootElement
                .GetProperty("BackFiller")
                .GetProperty("Logging")
                .GetProperty("RabbitMQ");
            Assert.False(rabbit.GetProperty("Enabled").GetBoolean());
            Assert.Equal("logs", rabbit.GetProperty("Exchange").GetString());
            Assert.Equal("VectorNNTP", rabbit.GetProperty("RoutingKey").GetString());
            Assert.False(doc.RootElement.TryGetProperty("RabbitMQ", out _), "Broker RabbitMQ section must not return to host JSON.");
        }

        /// <summary>Serilog bind reads enablement/exchange/routing key from BackFiller:Logging, not RabbitMQ section.</summary>
        [Fact]
        public void Serilog_bind_reads_target_settings_from_backfiller_logging_section()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(
                    new Dictionary<string, string?>
                    {
                        ["BackFiller:Logging:RabbitMQ:Enabled"] = "true",
                        ["BackFiller:Logging:RabbitMQ:Exchange"] = "ops.logs",
                        ["BackFiller:Logging:RabbitMQ:RoutingKey"] = "bf.lab",
                        ["RabbitMQ:Hosts:0"] = "must-not-bind-for-sink-targets",
                    })
                .Build();

            var logging = new BackFillerLoggingOptions();
            configuration.GetSection($"{BackFillerOptions.SectionName}:{BackFillerLoggingOptions.SectionName}").Bind(logging);

            Assert.True(logging.RabbitMq.Enabled);
            Assert.Equal("ops.logs", logging.RabbitMq.Exchange);
            Assert.Equal("bf.lab", logging.RabbitMq.RoutingKey);
        }

        /// <summary>MySQL CopyRabbitMqCredentialsTo does not mutate BackFiller Logging:RabbitMQ options.</summary>
        [Fact]
        public void Mysql_connectivity_publish_does_not_overwrite_logging_target_options()
        {
            var logging = new BackFillerRabbitMqLoggingTargetOptions
            {
                Enabled = true,
                Exchange = "json.owned.exchange",
                RoutingKey = "json.owned.key",
            };
            var rabbit = new RabbitMqOptions();
            NntpSharedRabbitMqConnectivity.Placeholder.CopyTo(
                rabbit,
                NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
                NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword);
            NntpSharedRabbitMqWorkload.Placeholder.CopyTo(rabbit);

            var shared = NntpSharedConfigurationReader.Validate(
            [
                new NntpSharedConfigurationCandidate(
                    MaxArticleBytes: 1024,
                    SiteName: "news.example",
                    PrometheusUrl: null,
                    AcmeDirectoryUrl: "https://acme.example/directory",
                    AcmeRenewalThresholdDays: 30,
                    CloudFlareZoneId: "zone",
                    DnsSuffix: "example.net",
                    AcmeAccount: "ops@example.net",
                    AcmeCertificatePassword: "pfx",
                    CloudFlareApiKey: "cf",
                    RabbitMqPassword: "mysql-pass",
                    RabbitMqUsername: "mysql-user",
                    RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with
                    {
                        HostsCsv = "198.18.0.3",
                        ManagementBaseUrl = "http://198.18.0.3:15672",
                    },
                    RabbitMqWorkload: NntpSharedRabbitMqWorkload.Placeholder,
                    XTraceKey: SuccessfulNntpDbConnectionFactory.TestXTraceKey,
                    AccountCacheEncryptionKey: SuccessfulNntpDbConnectionFactory.TestAccountCacheEncryptionKey),
            ]);

            shared.CopyRabbitMqCredentialsTo(rabbit);

            Assert.Equal(["198.18.0.3"], rabbit.Hosts!);
            Assert.Equal("mysql-user", rabbit.Username);
            Assert.True(logging.Enabled);
            Assert.Equal("json.owned.exchange", logging.Exchange);
            Assert.Equal("json.owned.key", logging.RoutingKey);
        }

        /// <summary>Workload fingerprint excludes Serilog target settings (logging changes must not look like AMQP workload).</summary>
        [Fact]
        public void Workload_fingerprint_does_not_include_serilog_target_fields()
        {
            var fingerprint = NntpSharedRabbitMqWorkload.Placeholder.WorkloadFingerprint();
            Assert.DoesNotContain("logs", fingerprint, StringComparison.Ordinal);
            Assert.DoesNotContain("backfiller", fingerprint, StringComparison.Ordinal);
            Assert.DoesNotContain("Logging", fingerprint, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Enabled RabbitMQ sink resolves the shared MySQL-backed <see cref="IRabbitMqService"/>.</summary>
        [Fact]
        public async Task Enabled_rabbitmq_sink_uses_shared_irabbitmqservice()
        {
            var logDir = Path.Join(Path.GetTempPath(), "vectornntp-bf-serilog-own-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(logDir);
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var service = RabbitMqServiceTests.CreateService(factory);
            await service.StartAsync(CancellationToken.None);
            try
            {
                var configuration = new ConfigurationBuilder()
                    .AddInMemoryCollection(
                        new Dictionary<string, string?>
                        {
                            [$"{BackFillerOptions.SectionName}:{BackFillerLoggingOptions.SectionName}:File:Enabled"] = "false",
                            [$"{BackFillerOptions.SectionName}:{BackFillerLoggingOptions.SectionName}:RabbitMQ:Enabled"] = "true",
                            [$"{BackFillerOptions.SectionName}:{BackFillerLoggingOptions.SectionName}:RabbitMQ:Exchange"] = "json.owned",
                            [$"{BackFillerOptions.SectionName}:{BackFillerLoggingOptions.SectionName}:RabbitMQ:RoutingKey"] = "json.key",
                        })
                    .Build();

                var services = new ServiceCollection();
                services.AddSingleton<IRabbitMqService>(service);
                using var provider = services.BuildServiceProvider();

                var loggerConfiguration = new Serilog.LoggerConfiguration();
                BackFillerFileLogging.ConfigureLogger(
                    loggerConfiguration,
                    configuration,
                    applicationBaseDirectory: logDir,
                    services: provider);
                using var logger = loggerConfiguration.CreateLogger();
                logger.Information("ownership-probe");
                Assert.Same(service, provider.GetRequiredService<IRabbitMqService>());
                Assert.Equal(1, factory.ConnectCount);
            }
            finally
            {
                Serilog.Log.CloseAndFlush();
                await service.DisposeAsync();
                try
                {
                    Directory.Delete(logDir, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort temp cleanup.
                }
            }
        }

        /// <summary>Repository must not ship VectorNNTPD.RabbitMQ.json.</summary>
        [Fact]
        public void Repository_does_not_reintroduce_rabbitmq_json()
        {
            var path = RepositoryFiles.Under("src", "VectorNNTPD.BackFillerService", "VectorNNTPD.RabbitMQ.json");
            Assert.False(File.Exists(path), path);
        }

        private static string FindProductionConfigurationFile() =>
            RepositoryFiles.Under("src", "VectorNNTPD.BackFillerService", "VectorNNTPD.BackFillerService.json");
    }
}

