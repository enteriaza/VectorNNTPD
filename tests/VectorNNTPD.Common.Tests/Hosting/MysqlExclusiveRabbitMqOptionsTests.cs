using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Tests.NntpDb;

namespace VectorNNTPD.Common.Tests.Hosting
{
    /// <summary>
    /// Proves <see cref="RabbitMqOptionsServiceCollectionExtensions.AddMysqlExclusiveRabbitMqOptions"/>
    /// never binds RabbitMQ from JSON, environment, or command-line configuration.
    /// </summary>
    public sealed class MysqlExclusiveRabbitMqOptionsTests
    {
        /// <summary>Registration seeds Placeholder connectivity/workload before MySQL Publish.</summary>
        [Fact]
        public void Registration_seeds_placeholder_without_configuration_bind()
        {
            var services = new ServiceCollection();
            services.AddMysqlExclusiveRabbitMqOptions();
            using var provider = services.BuildServiceProvider();

            var store = provider.GetRequiredService<RabbitMqSharedOptionsStore>();
            var options = provider.GetRequiredService<IOptions<RabbitMqOptions>>().Value;
            Assert.Same(store, provider.GetRequiredService<IOptions<RabbitMqOptions>>());
            Assert.Same(options, store.Value);
            Assert.False(store.IsMysqlPublished);
            Assert.Equal(["Placeholder"], options.Hosts!);
            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername, options.Username);
            Assert.Equal("/", options.VirtualHost);
            Assert.Equal(5, options.ArticleWorkDeliveryLimit);
            Assert.Equal("http://127.0.0.1:15672", options.Management.BaseUrl);
        }

        /// <summary>IConfiguration RabbitMQ keys cannot mutate the exclusive singleton.</summary>
        [Fact]
        public void Configuration_json_env_and_command_line_cannot_override_exclusive_options()
        {
            var builder = Host.CreateApplicationBuilder(
            [
                "--RabbitMQ:Hosts:0=cli-host.example",
                "--RabbitMQ:Port=15671",
                "--RabbitMQ:VirtualHost=/cli",
            ]);
            builder.Configuration.AddInMemoryCollection(
                new Dictionary<string, string?>
                {
                    ["RabbitMQ:Hosts:0"] = "json-host.example",
                    ["RabbitMQ:Port"] = "5671",
                    ["RabbitMQ:Username"] = "json-user",
                    ["RabbitMQ:Password"] = "json-password-not-real",
                    ["RabbitMQ:VirtualHost"] = "/json",
                    ["RabbitMQ:Management:BaseUrl"] = "http://json.example:15672",
                });
            builder.Configuration.AddEnvironmentVariables();
            Environment.SetEnvironmentVariable("RabbitMQ__Hosts__0", "env-host.example");
            Environment.SetEnvironmentVariable("RabbitMQ__Port", "15670");
            Environment.SetEnvironmentVariable("VECTOR__RABBITMQ__USERNAME", "env-user");
            try
            {
                builder.Services.AddMysqlExclusiveRabbitMqOptions();
                using var host = builder.Build();
                var options = host.Services.GetRequiredService<IOptions<RabbitMqOptions>>().Value;

                Assert.Equal(["Placeholder"], options.Hosts!);
                Assert.Equal(5672, options.Port);
                Assert.Equal("/", options.VirtualHost);
                Assert.Equal(NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername, options.Username);
                Assert.NotEqual("json-password-not-real", options.Password);
                Assert.Equal("http://127.0.0.1:15672", options.Management.BaseUrl);

                Assert.Equal("json-host.example", builder.Configuration["RabbitMQ:Hosts:0"]);
            }
            finally
            {
                Environment.SetEnvironmentVariable("RabbitMQ__Hosts__0", null);
                Environment.SetEnvironmentVariable("RabbitMQ__Port", null);
                Environment.SetEnvironmentVariable("VECTOR__RABBITMQ__USERNAME", null);
            }
        }

        /// <summary>MySQL Publish atomically replaces the seeded Placeholder options for consumers.</summary>
        [Fact]
        public void Shared_configuration_publish_overwrites_seeded_options()
        {
            var services = new ServiceCollection();
            services.AddMysqlExclusiveRabbitMqOptions();
            using var provider = services.BuildServiceProvider();
            var store = provider.GetRequiredService<RabbitMqSharedOptionsStore>();
            var before = store.Value;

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
                        HostsCsv = "198.18.0.3,broker-b.example",
                        Port = 5671,
                        EnableSsl = true,
                        VirtualHost = "/nntp",
                        ManagementBaseUrl = "https://mgmt.example:15671",
                    },
                    RabbitMqWorkload: NntpSharedRabbitMqWorkload.Placeholder with
                    {
                        ArticleWorkDeliveryLimit = 7,
                        WorkRequestMaxPayloadBytes = 2048,
                    },
                    XTraceKey: TestSharedCryptoKeys.XTraceKey,
                    AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey),
            ]);

            var published = RabbitMqSharedOptionsPublication.PublishFromShared(store, shared);

            Assert.NotSame(before, published);
            Assert.Same(published, store.Value);
            Assert.True(store.IsMysqlPublished);
            Assert.Equal(["198.18.0.3", "broker-b.example"], published.Hosts!);
            Assert.Equal(5671, published.Port);
            Assert.True(published.EnableSsl);
            Assert.Equal("/nntp", published.VirtualHost);
            Assert.Equal("mysql-user", published.Username);
            Assert.Equal("mysql-pass", published.Password);
            Assert.Equal(7, published.ArticleWorkDeliveryLimit);
            Assert.Equal(2048, published.WorkRequestMaxPayloadBytes);
            Assert.Equal("https://mgmt.example:15671", published.Management.BaseUrl);
            Assert.Equal(["Placeholder"], before.Hosts!);
        }
    }
}
