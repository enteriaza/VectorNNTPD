using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Tests.NntpDb
{
    /// <summary>Shared RabbitMQ connectivity mapping, validation, and fingerprint contracts.</summary>
    public sealed class NntpSharedRabbitMqConnectivityTests
    {
        /// <summary>Validated connectivity CopyTo matches <see cref="RabbitMqOptions.AmqpConnectivityFingerprint"/>.</summary>
        [Fact]
        public void CopyTo_fingerprint_matches_live_options_fingerprint()
        {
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
                    RabbitMqPassword: "rmq-pass",
                    RabbitMqUsername: "rmq-user",
                    RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with
                    {
                        HostsCsv = "198.18.0.3,broker-b.example",
                        Port = 5671,
                        EnableSsl = true,
                        VirtualHost = "/nntp",
                        ManagementBaseUrl = "https://mgmt.example:15671",
                    },
                    XTraceKey: TestSharedCryptoKeys.XTraceKey,
                    AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey),
            ]);

            var options = new RabbitMqOptions
            {
                Hosts = ["127.0.0.1"],
                Port = 5672,
                EnableSsl = false,
                VirtualHost = "/",
                ChannelLeaseTimeoutSeconds = 60,
                RpcTimeoutSeconds = 30,
                ConnectionBlockedTimeoutSeconds = 30,
                WorkRequestMaxPayloadBytes = 1024,
                ChannelPoolSize = 512,
                MinConnections = 4,
                MaxConnections = 16,
                MaxPendingLeaseWaiters = 1024,
                ConnectionScaleDownIdleSeconds = 300,
                ScaleDownCooldownSeconds = 30,
                NetworkRecoveryIntervalSeconds = 5,
                PoolReconnectBaseDelayMs = 250,
                PoolReconnectMaxDelayMs = 30000,
                MinimumConnectionLifetimeSeconds = 300,
                PublishConfirmTimeoutSeconds = 10,
                MaximumShutdownDrainTimeoutSeconds = 30,
                DegradedThreshold = 0.75,
                UnhealthyThreshold = 5,
                RequestedHeartbeatSeconds = 60,
                SocketTimeoutSeconds = 30,
                RequestedChannelMax = 2047,
            };

            shared.CopyRabbitMqCredentialsTo(options);

            Assert.Equal(["198.18.0.3", "broker-b.example"], options.Hosts);
            Assert.Equal(5671, options.Port);
            Assert.True(options.EnableSsl);
            Assert.Equal("/nntp", options.VirtualHost);
            Assert.Equal("rmq-user", options.Username);
            Assert.Equal("rmq-pass", options.Password);
            Assert.Equal("https://mgmt.example:15671", options.Management.BaseUrl);
            Assert.Equal(shared.RabbitMqConnectivityFingerprint(), options.AmqpConnectivityFingerprint());
        }

        /// <summary>Credential-only snapshots (tests without connectivity columns) do not clobber Management.</summary>
        [Fact]
        public void CopyRabbitMqCredentialsTo_without_connectivity_preserves_management_url()
        {
            var options = new RabbitMqOptions
            {
                Management = new RabbitMqManagementOptions { BaseUrl = "http://198.18.0.3:15672" },
            };

            new NntpSharedConfiguration(
                MaxArticleBytes: 1,
                SiteName: "site",
                PrometheusUrl: null,
                AcmeDirectoryUrl: "https://acme.example/directory",
                AcmeRenewalThresholdDays: 30,
                CloudFlareZoneId: "zone",
                DnsSuffix: "example.net",
                AcmeAccount: "ops@example.net",
                AcmeCertificatePassword: "pfx",
                CloudFlareApiKey: "cf",
                RabbitMqPassword: "secret",
                RabbitMqUsername: "user",
                XTraceKey: TestSharedCryptoKeys.XTraceKey,
                AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey).CopyRabbitMqCredentialsTo(options);

            Assert.Equal("user", options.Username);
            Assert.Equal("secret", options.Password);
            Assert.Equal("http://198.18.0.3:15672", options.Management.BaseUrl);
            Assert.Empty(options.Hosts!);
        }

        /// <summary>Boundary values 1 and 65535 are accepted for <c>rabbitmqconsumerprefetchcount</c>.</summary>
        [Theory]
        [InlineData(1)]
        [InlineData(65535)]
        public void ParseConsumerPrefetchCount_accepts_bounds(long raw) =>
            Assert.Equal((ushort)raw, NntpSharedConfigurationReader.ParseConsumerPrefetchCount(raw));

        /// <summary>Out-of-range present values fail without mentioning credentials.</summary>
        [Theory]
        [InlineData(0)]
        [InlineData(65536)]
        [InlineData(-1)]
        public void ParseConsumerPrefetchCount_rejects_out_of_range(long raw)
        {
            var ex = Assert.Throws<InvalidOperationException>(
                () => NntpSharedConfigurationReader.ParseConsumerPrefetchCount(raw));
            Assert.Contains("rabbitmqconsumerprefetchcount", ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("Password", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Rejects an empty host CSV without echoing secrets.</summary>
        [Fact]
        public void Validate_rejects_empty_rabbitmq_hosts()
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                new NntpSharedConfigurationCandidate(
                    MaxArticleBytes: 1024,
                    SiteName: "news.example",
                    PrometheusUrl: null,
                    AcmeDirectoryUrl: "https://acme.example/directory",
                    AcmeRenewalThresholdDays: 30,
                    CloudFlareZoneId: "zone",
                    DnsSuffix: "example.net",
                    RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with { HostsCsv = "  " },
                    XTraceKey: TestSharedCryptoKeys.XTraceKey,
                    AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey),
            ]));

            Assert.Contains("rabbitmqhosts", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>Same-length credential rotation still changes the AMQP fingerprint.</summary>
        [Fact]
        public void RabbitMqConnectivityFingerprint_changes_when_password_rotates_at_same_length()
        {
            var first = ValidShared("password-one!");
            var second = ValidShared("password-two!");
            Assert.Equal(first.RabbitMqPassword.Length, second.RabbitMqPassword.Length);
            Assert.NotEqual(first.RabbitMqConnectivityFingerprint(), second.RabbitMqConnectivityFingerprint());
        }

        private static NntpSharedConfiguration ValidShared(string password) =>
            NntpSharedConfigurationReader.Validate(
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
                    RabbitMqPassword: password,
                    RabbitMqUsername: "rmq-user",
                    RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder,
                    XTraceKey: TestSharedCryptoKeys.XTraceKey,
                    AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey),
            ]);
    }
}
