using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Tests.NntpDb;

namespace VectorNNTPD.Common.Tests.Messaging.RabbitMq
{
    /// <summary>
    /// H1 regression: concurrent publication must never expose hybrid RabbitMQ configuration tuples.
    /// </summary>
    public sealed class RabbitMqSharedOptionsAtomicPublicationTests
    {
        /// <summary>
        /// Concurrent A/B publishers and readers never observe a mixed generation in one capture.
        /// </summary>
        [Fact]
        public async Task Concurrent_publish_and_read_never_observes_hybrid_tuple()
        {
            var store = new RabbitMqSharedOptionsStore(CreateGenerationA().CreateRabbitMqOptions());
            store.Publish(CreateGenerationA().CreateRabbitMqOptions(), mysqlPublished: true);

            var hybrids = new ConcurrentBagBlocker();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var publishA = Task.Run(
                () =>
                {
                    while (!cts.IsCancellationRequested)
                    {
                        _ = RabbitMqSharedOptionsPublication.PublishFromShared(store, CreateGenerationA());
                    }
                },
                CancellationToken.None);
            var publishB = Task.Run(
                () =>
                {
                    while (!cts.IsCancellationRequested)
                    {
                        _ = RabbitMqSharedOptionsPublication.PublishFromShared(store, CreateGenerationB());
                    }
                },
                CancellationToken.None);

            var readers = Enumerable.Range(0, 8).Select(readerId => Task.Run(
                () =>
                {
                    _ = readerId;
                    while (!cts.IsCancellationRequested)
                    {
                        var options = store.Value;
                        Observe(options, hybrids);
                        var runtime = options.ToRuntimeOptions();
                        var fingerprint = options.AmqpConnectivityFingerprint();
                        _ = runtime;
                        _ = fingerprint;
                        ObserveManagement(options, hybrids);
                    }
                },
                CancellationToken.None)).ToArray();

            await Task.Delay(750, CancellationToken.None);
            await cts.CancelAsync();
            await Task.WhenAll(readers.Append(publishA).Append(publishB));

            Assert.Empty(hybrids.Failures);
        }

        /// <summary>Invalid candidates leave the previous published options intact.</summary>
        [Fact]
        public void Failed_publication_leaves_previous_snapshot_intact()
        {
            var store = new RabbitMqSharedOptionsStore(RabbitMqOptions.CreateExclusivePlaceholder());
            var good = CreateGenerationA().CreateRabbitMqOptions();
            store.Publish(good, mysqlPublished: true);

            var invalid = CreateGenerationB().CreateRabbitMqOptions();
            invalid.Hosts = [];

            var ex = Assert.ThrowsAny<Exception>(
                () => RabbitMqSharedOptionsPublication.PublishFromShared(
                    store,
                    CreateGenerationB() with
                    {
                        RabbitMqConnectivity = CreateGenerationB().RabbitMqConnectivity with { HostsCsv = "   " },
                    }));
            Assert.Contains("rabbitmqhosts", ex.Message, StringComparison.OrdinalIgnoreCase);

            var broken = CreateGenerationB().CreateRabbitMqOptions();
            broken.Port = 0;
            var failures = new List<string>();
            RabbitMqOptionsValidator.ValidateConnection(broken, failures);
            Assert.NotEmpty(failures);
            // Do not Publish when validation fails — previous generation remains.
            Assert.Same(good, store.Value);
            Assert.Equal(["rmq-a1.example", "rmq-a2.example"], store.Value.Hosts!);
            Assert.Equal("user-a", store.Value.Username);
            Assert.Equal("https://mgmt-a.example:15672", store.Value.Management.BaseUrl);
        }

        /// <summary>Bootstrap Placeholder is not marked as MySQL-published.</summary>
        [Fact]
        public void Placeholder_bootstrap_is_not_mysql_published()
        {
            var store = new RabbitMqSharedOptionsStore(RabbitMqOptions.CreateExclusivePlaceholder());
            Assert.False(store.IsMysqlPublished);
            Assert.Equal(["Placeholder"], store.Value.Hosts!);

            _ = RabbitMqSharedOptionsPublication.PublishFromShared(store, CreateGenerationA());
            Assert.True(store.IsMysqlPublished);
            Assert.DoesNotContain("Placeholder", store.Value.Hosts!, StringComparer.OrdinalIgnoreCase);
        }

        /// <summary>DeepClone isolates nested Management so published snapshots do not share mutable nested state.</summary>
        [Fact]
        public void Deep_clone_does_not_share_nested_management_instance()
        {
            var original = CreateGenerationA().CreateRabbitMqOptions();
            var clone = original.DeepClone();
            Assert.NotSame(original, clone);
            Assert.NotSame(original.Management, clone.Management);
            clone.Management.BaseUrl = "https://mutated.example:1";
            Assert.Equal("https://mgmt-a.example:15672", original.Management.BaseUrl);
        }

        /// <summary>ToRuntimeOptions from one captured reference is generation-consistent.</summary>
        [Fact]
        public void ToRuntimeOptions_uses_single_captured_options_reference()
        {
            var store = new RabbitMqSharedOptionsStore(RabbitMqOptions.CreateExclusivePlaceholder());
            _ = RabbitMqSharedOptionsPublication.PublishFromShared(store, CreateGenerationA());
            var captured = store.Value;
            _ = RabbitMqSharedOptionsPublication.PublishFromShared(store, CreateGenerationB());

            var runtime = captured.ToRuntimeOptions();
            Assert.Equal(["rmq-a1.example", "rmq-a2.example"], runtime.Hosts);
            Assert.Equal("user-a", runtime.Username);
            Assert.Equal("pass-a", runtime.Password);
            Assert.Equal("/vhost-a", runtime.VirtualHost);
            Assert.False(runtime.EnableSsl);
            Assert.Equal(5671, runtime.Port);
        }

        private static void Observe(RabbitMqOptions options, ConcurrentBagBlocker hybrids)
        {
            var hosts = string.Join(',', options.Hosts ?? []);
            var username = options.Username ?? string.Empty;
            var password = options.Password ?? string.Empty;
            var vhost = options.VirtualHost ?? string.Empty;
            var tls = options.EnableSsl;
            var port = options.Port;
            var management = options.Management?.BaseUrl ?? string.Empty;
            var delivery = options.ArticleWorkDeliveryLimit;
            var payload = options.WorkRequestMaxPayloadBytes;

            var isA = hosts == "rmq-a1.example,rmq-a2.example"
                && username == "user-a"
                && password == "pass-a"
                && vhost == "/vhost-a"
                && tls == false
                && port == 5671
                && management == "https://mgmt-a.example:15672"
                && delivery == 9
                && payload == 2048;

            var isB = hosts == "rmq-b1.example,rmq-b2.example,rmq-b3.example"
                && username == "user-b"
                && password == "pass-b"
                && vhost == "/vhost-b"
                && tls == true
                && port == 5672
                && management == "https://mgmt-b.example:15671"
                && delivery == 11
                && payload == 4096;

            if (!isA && !isB)
            {
                hybrids.Failures.Add(
                    $"hosts={hosts}; user={username}; vhost={vhost}; tls={tls}; port={port}; mgmt={management}; delivery={delivery}; payload={payload}");
            }
        }

        private static void ObserveManagement(RabbitMqOptions options, ConcurrentBagBlocker hybrids)
        {
            var management = options.Management?.BaseUrl ?? string.Empty;
            var username = options.Username ?? string.Empty;
            var password = options.Password ?? string.Empty;
            var timeout = options.Management?.RequestTimeoutSeconds;

            var isA = management == "https://mgmt-a.example:15672"
                && username == "user-a"
                && password == "pass-a"
                && timeout == 5;

            var isB = management == "https://mgmt-b.example:15671"
                && username == "user-b"
                && password == "pass-b"
                && timeout == 9;

            if (!isA && !isB)
            {
                hybrids.Failures.Add($"mgmt={management}; user={username}; timeout={timeout}");
            }
        }

        private static NntpSharedConfiguration CreateGenerationA() =>
            new(
                1024,
                "news.a.example",
                null,
                "https://acme.example/directory",
                30,
                "zone-a",
                "example.net",
                AcmeAccount: "ops-a@example.net",
                AcmeCertificatePassword: "pfx-a",
                CloudFlareApiKey: "cf-a",
                RabbitMqPassword: "pass-a",
                RabbitMqUsername: "user-a",
                RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with
                {
                    HostsCsv = "rmq-a1.example,rmq-a2.example",
                    Port = 5671,
                    EnableSsl = false,
                    VirtualHost = "/vhost-a",
                    ManagementBaseUrl = "https://mgmt-a.example:15672",
                    ManagementRequestTimeoutSeconds = 5,
                },
                RabbitMqWorkload: NntpSharedRabbitMqWorkload.Placeholder with
                {
                    ArticleWorkDeliveryLimit = 9,
                    WorkRequestMaxPayloadBytes = 2048,
                    ConsumerPrefetchCount = 17,
                },
                XTraceKey: TestSharedCryptoKeys.XTraceKey,
                AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey);

        private static NntpSharedConfiguration CreateGenerationB() =>
            new(
                2048,
                "news.b.example",
                null,
                "https://acme.example/directory",
                14,
                "zone-b",
                "example.net",
                AcmeAccount: "ops-b@example.net",
                AcmeCertificatePassword: "pfx-b",
                CloudFlareApiKey: "cf-b",
                RabbitMqPassword: "pass-b",
                RabbitMqUsername: "user-b",
                RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with
                {
                    HostsCsv = "rmq-b1.example,rmq-b2.example,rmq-b3.example",
                    Port = 5672,
                    EnableSsl = true,
                    VirtualHost = "/vhost-b",
                    ManagementBaseUrl = "https://mgmt-b.example:15671",
                    ManagementRequestTimeoutSeconds = 9,
                },
                RabbitMqWorkload: NntpSharedRabbitMqWorkload.Placeholder with
                {
                    ArticleWorkDeliveryLimit = 11,
                    WorkRequestMaxPayloadBytes = 4096,
                    ConsumerPrefetchCount = 3,
                },
                XTraceKey: TestSharedCryptoKeys.XTraceKey,
                AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey);

        private sealed class ConcurrentBagBlocker
        {
            public ConcurrentBag<string> Failures { get; } = [];
        }
    }
}
