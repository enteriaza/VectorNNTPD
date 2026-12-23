using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.StorageService.Logging;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.NntpDb;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.NntpDb
{

    /// <summary>
    /// NntpDB shared-configuration projection, SQL shape, refresh, and stop contracts for Storage.
    /// </summary>
    public sealed class StorageServerNntpDbTests
    {
        [Fact]
        /// <summary>
        /// NntpDbOptionsValidator fails when ConnectionStrings:NntpDB is missing.
        /// </summary>
        public void Missing_connection_string_fails_shared_validation()
        {
            var result = new NntpDbOptionsValidator().Validate(null, new NntpDbOptions());
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static failure => failure.Contains("ConnectionStrings:NntpDB", StringComparison.Ordinal));
        }

        [Fact]
        /// <summary>
        /// Startup publishes MySQL shared config over JSON duplicates and redacts secrets from logs.
        /// </summary>
        public async Task Startup_publishes_shared_configuration_and_ignores_json_duplicates()
        {
            var storage = StorageServerTestOptions.CreateValid();
            storage.DnsSuffix = "ignored.example";
            storage.CloudFlareZoneId = "json-zone";
            storage.AcmeDirectoryUrl = "https://json.example/directory";
            storage.AcmeRenewalThresholdDays = 9;
            var acme = new AcmeCloudflareOptions
            {
                BindAddress = storage.BindAddress ?? ["*"],
                BindPort = storage.BindPort,
                BindPortTls = storage.BindPortTls ?? 1191,
                AcmeStateDir = storage.AcmeStateDir,
                IncludeNewsHostnameInCertificate = false,
            };
            var rabbit = new RabbitMqOptions { Username = "json-user", Password = "json-secret" };
            var source = new StorageServerRuntimeOptionsSource();
            var messages = new List<string>();
            using var loggerFactory = LoggerFactory.Create(builder => builder.AddProvider(new CollectingLoggerProvider(messages)));
            var connectivity = NntpSharedRabbitMqConnectivity.Placeholder with
            {
                HostsCsv = "198.18.0.3,broker-b.example",
                Port = 5671,
                EnableSsl = true,
                VirtualHost = "/storage",
                ManagementBaseUrl = "https://mgmt.example:15671",
                ManagementRequestTimeoutSeconds = 7,
            };
            var workload = NntpSharedRabbitMqWorkload.Placeholder with
            {
                ConsumerPrefetchCount = 42,
            };
            var factory = new FakeNntpDbConnectionFactory(FakeNntpDbConnectionFactory.SharedRow(
                dnsSuffix: "db-config.example",
                rabbitMqConnectivity: connectivity,
                rabbitMqWorkload: workload,
                rabbitMqUsername: "mysql-rmq-user",
                rabbitMqPassword: "mysql-rmq-secret"));
            var database = new NntpDbService(
                factory,
                Options.Create(new NntpDbOptions { ConnectionString = FakeNntpDbConnectionFactory.ConnectionString }),
                NullLogger<NntpDbService>.Instance);
            var shared = new StorageServerSharedConfigurationService(
                database,
                Options.Create(storage),
                Options.Create(acme),
                Options.Create(rabbit),
                source,
                loggerFactory.CreateLogger<StorageServerSharedConfigurationService>(),
                TimeProvider.System,
                TimeSpan.FromHours(1));

            await database.StartAsync(CancellationToken.None);
            await shared.StartAsync(CancellationToken.None);
            try
            {
                Assert.Equal("db-config.example", storage.DnsSuffix);
                Assert.Equal("cache01.db-config.example", storage.Fqdn);
                Assert.Equal("0123456789abcdef0123456789abcdef", storage.CloudFlareZoneId);
                Assert.Equal("https://acme-staging-v02.api.letsencrypt.org/directory", storage.AcmeDirectoryUrl);
                Assert.Equal(21, storage.AcmeRenewalThresholdDays);
                Assert.Equal(storage.Fqdn, acme.Fqdn);
                Assert.Equal(NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey, acme.CloudFlareApiKey);
                Assert.Equal(NntpSharedConfigurationColumns.PlaceholderAcmeAccount, acme.AcmeEmail);
                Assert.Equal("mysql-rmq-user", rabbit.Username);
                Assert.Equal("mysql-rmq-secret", rabbit.Password);
                Assert.NotNull(rabbit.Hosts);
                Assert.Equal(["198.18.0.3", "broker-b.example"], rabbit.Hosts);
                Assert.Equal(5671, rabbit.Port);
                Assert.True(rabbit.EnableSsl);
                Assert.Equal("/storage", rabbit.VirtualHost);
                Assert.Equal("https://mgmt.example:15671", rabbit.Management.BaseUrl);
                Assert.Equal(7, rabbit.Management.RequestTimeoutSeconds);
                Assert.Equal((ushort)42, rabbit.ConsumerPrefetchCount);
                Assert.True(source.IsPublished);
                Assert.Equal(storage.Fqdn, source.Current.Fqdn);
                Assert.DoesNotContain("news.usenet.ninja", source.Current.CertificateDomainNames);
                Assert.Equal("http://unused.example/metrics", shared.Current.PrometheusUrl);
                Assert.NotEqual(0, shared.Current.MaxArticleBytes);
                var published = string.Join('\n', messages);
                Assert.Contains("fqdn=cache01.db-config.example", published, StringComparison.Ordinal);
                Assert.DoesNotContain("maxartsize", published, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("sitename", published, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("prometheus", published, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("unused.example", published, StringComparison.OrdinalIgnoreCase);
                Assert.DoesNotContain("mysql-rmq-secret", published, StringComparison.Ordinal);
            }
            finally
            {
                await shared.StopAsync(CancellationToken.None);
                await database.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        /// <summary>
        /// Invalid shared row fails startup and leaves runtime options unpublished.
        /// </summary>
        public async Task Invalid_shared_row_fails_startup_without_publishing_runtime_options()
        {
            var storage = StorageServerTestOptions.CreateValid();
            var source = new StorageServerRuntimeOptionsSource();
            var row = FakeNntpDbConnectionFactory.SharedRow();
            row = row with { CloudFlareZoneId = " " };
            var database = new NntpDbService(
                new FakeNntpDbConnectionFactory(row),
                Options.Create(new NntpDbOptions { ConnectionString = FakeNntpDbConnectionFactory.ConnectionString }),
                NullLogger<NntpDbService>.Instance);
            var shared = new StorageServerSharedConfigurationService(
                database,
                Options.Create(storage),
                Options.Create(new AcmeCloudflareOptions { BindPortTls = 1191, AcmeStateDir = "certs" }),
                Options.Create(new RabbitMqOptions()),
                source,
                NullLogger<StorageServerSharedConfigurationService>.Instance,
                TimeProvider.System,
                TimeSpan.FromHours(1));

            await database.StartAsync(CancellationToken.None);
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => shared.StartAsync(CancellationToken.None));
            Assert.Contains("cloudflarezoneid", failure.Message, StringComparison.OrdinalIgnoreCase);
            Assert.False(source.IsPublished);
            await database.StopAsync(CancellationToken.None);
        }

        [Fact]
        /// <summary>
        /// Host registration binds NntpDB from the ConnectionStrings:NntpDB convention.
        /// </summary>
        public void Host_registration_uses_the_connection_string_convention()
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder([]);
            builder.Configuration.AddInMemoryCollection(StorageServerTestOptions.CreateValidConfigurationPairs());
            builder.Services.AddSingleton<ILocalIpAddressAssignee>(new FakeLocalIpAddressAssignee(assignAll: true));
            builder.ConfigureStorageServerLogging();
            builder.ConfigureStorageServerPlatformHosting();
            builder.AddStorageServerHosting();

            using var host = builder.Build();
            var options = host.Services.GetRequiredService<IOptions<NntpDbOptions>>().Value;
            Assert.Equal(FakeNntpDbConnectionFactory.ConnectionString, options.ConnectionString);
            Assert.NotNull(host.Services.GetRequiredService<NntpDbService>());
            Assert.NotNull(host.Services.GetRequiredService<StorageServerSharedConfigurationService>());
        }

        [Fact]
        /// <summary>
        /// Shared SELECT omits unused article/site columns, selects <c>prometheusurl</c> for the push exporter,
        /// and retains ACME/DNS/RabbitMQ columns.
        /// </summary>
        public void Shared_configuration_query_omits_unused_article_columns_but_selects_prometheusurl()
        {
            var sql = StorageServerSharedConfigurationReader.SelectSql;
            Assert.Contains("maxartsize", sql, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("sitename", sql, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("prometheusurl", sql, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("acmedirectoryurl", sql, StringComparison.Ordinal);
            Assert.Contains("acmerenewalthresholddays", sql, StringComparison.Ordinal);
            Assert.Contains("cloudflarezoneid", sql, StringComparison.Ordinal);
            Assert.Contains("dnssuffix", sql, StringComparison.Ordinal);
            Assert.Contains("acmeaccount", sql, StringComparison.Ordinal);
            Assert.Contains("acmecertpass", sql, StringComparison.Ordinal);
            Assert.Contains("cloudflareapikey", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqusername", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqpassword", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqhosts", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqport", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqenablessl", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqvirtualhost", sql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqmanagementbaseurl", sql, StringComparison.Ordinal);
        }

        [Fact]
        /// <summary>
        /// RabbitMQ columns appear complete and in the expected order after the shared prefix columns.
        /// </summary>
        public void Shared_configuration_query_selects_complete_ordered_rabbitmq_columns()
        {
            var expected = new[]
            {
                "rabbitmqpassword",
                "rabbitmqusername",
                "rabbitmqhosts",
                "rabbitmqport",
                "rabbitmqenablessl",
                "rabbitmqvirtualhost",
                "rabbitmqmanagementbaseurl",
                "rabbitmqmanagementrequesttimeoutseconds",
                "rabbitmqrequestedheartbeatseconds",
                "rabbitmqsockettimeoutseconds",
                "rabbitmqrpctimeoutseconds",
                "rabbitmqconnectionblockedtimeoutseconds",
                "rabbitmqnetworkrecoveryintervalseconds",
                "rabbitmqpoolreconnectbasedelayms",
                "rabbitmqpoolreconnectmaxdelayms",
                "rabbitmqrequestedchannelmax",
                "rabbitmqchannelleasetimeoutseconds",
                "rabbitmqchannelpoolsize",
                "rabbitmqminconnections",
                "rabbitmqmaxconnections",
                "rabbitmqmaxpendingleasewaiters",
                "rabbitmqconnectionscaledownidleseconds",
                "rabbitmqscaledowncooldownseconds",
                "rabbitmqminimumconnectionlifetimeseconds",
                "rabbitmqpublishconfirmtimeoutseconds",
                "rabbitmqmaximumshutdowndraintimeoutseconds",
                "rabbitmqdegradedthreshold",
                "rabbitmqunhealthythreshold",
                "rabbitmqworkrequestmaxpayloadbytes",
                "rabbitmqarticleworkdeliverylimit",
                "rabbitmqarticleworkqueuemaxlength",
                "rabbitmqarticleworkqueuemessagettlmilliseconds",
                "rabbitmqconsumerprefetchcount",
                "rabbitmqdiagnosticpayloadcorrelationid",
            };

            var selectList = StorageServerSharedConfigurationReader.SelectSql;
            var fromIndex = selectList.IndexOf(" FROM ", StringComparison.Ordinal);
            Assert.True(fromIndex > 0);
            var columns = selectList["SELECT ".Length..fromIndex]
                .Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);

            // Shared prefix: prometheusurl, acmedirectoryurl, acmerenewalthresholddays, cloudflarezoneid,
            // dnssuffix, acmeaccount, acmecertpass, cloudflareapikey.
            const int sharedPrefixColumns = 8;
            Assert.Equal(sharedPrefixColumns + expected.Length + 3, columns.Length);
            Assert.Equal(expected, columns[sharedPrefixColumns..^3]);
            Assert.Equal(["maxartsize", "xtracekey", "accountcacheencryptionkey"], columns[^3..]);
        }

        [Fact]
        /// <summary>
        /// Accept rejects empty rabbitmqhosts without including the password in the exception message.
        /// </summary>
        public void Accept_rejects_empty_rabbitmq_hosts_without_publishing_secrets()
        {
            var row = FakeNntpDbConnectionFactory.SharedRow(
                rabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with { HostsCsv = " " },
                rabbitMqPassword: "must-not-appear");
            var ex = Assert.Throws<InvalidOperationException>(() => StorageServerSharedConfigurationReader.Accept([row]));
            Assert.Contains("rabbitmqhosts", ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("must-not-appear", ex.Message, StringComparison.Ordinal);
        }

        [Fact]
        /// <summary>
        /// Periodic refresh updates mutable shared fields but keeps the startup runtime FQDN.
        /// </summary>
        public async Task Refresh_applies_required_columns_and_keeps_the_startup_fqdn()
        {
            var storage = StorageServerTestOptions.CreateValid();
            var acme = new AcmeCloudflareOptions { BindPortTls = 1191, AcmeStateDir = "certs" };
            var source = new StorageServerRuntimeOptionsSource();
            var factory = new FakeNntpDbConnectionFactory(FakeNntpDbConnectionFactory.SharedRow(dnsSuffix: "first.example"));
            var time = new FakeTimeProvider();
            var database = new NntpDbService(
                factory,
                Options.Create(new NntpDbOptions { ConnectionString = FakeNntpDbConnectionFactory.ConnectionString }),
                NullLogger<NntpDbService>.Instance);
            var shared = new StorageServerSharedConfigurationService(
                database,
                Options.Create(storage),
                Options.Create(acme),
                Options.Create(new RabbitMqOptions()),
                source,
                NullLogger<StorageServerSharedConfigurationService>.Instance,
                time,
                TimeSpan.FromSeconds(30));

            await database.StartAsync(CancellationToken.None);
            await shared.StartAsync(CancellationToken.None);
            try
            {
                Assert.Equal("cache01.first.example", source.Current.Fqdn);
                var opens = factory.OpenCount;
                factory.Row = FakeNntpDbConnectionFactory.SharedRow(
                    dnsSuffix: "second.example",
                    directoryUrl: "https://refreshed.example/directory");
                await WaitForRefreshAsync(time, () => factory.OpenCount > opens);
                Assert.Equal("second.example", storage.DnsSuffix);
                Assert.Equal("https://refreshed.example/directory", acme.AcmeDirectoryUrl);
                Assert.Equal("cache01.second.example", acme.Fqdn);
                Assert.Equal("cache01.first.example", source.Current.Fqdn);
                Assert.Equal("http://unused.example/metrics", shared.Current.PrometheusUrl);
            }
            finally
            {
                await shared.StopAsync(CancellationToken.None);
                await database.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        /// <summary>
        /// A failed refresh retains the last known good shared configuration.
        /// </summary>
        public async Task Refresh_failure_keeps_the_last_known_good_configuration()
        {
            var storage = StorageServerTestOptions.CreateValid();
            var acme = new AcmeCloudflareOptions { BindPortTls = 1191, AcmeStateDir = "certs" };
            var source = new StorageServerRuntimeOptionsSource();
            var factory = new FakeNntpDbConnectionFactory(FakeNntpDbConnectionFactory.SharedRow(dnsSuffix: "kept.example"));
            var time = new FakeTimeProvider();
            var database = new NntpDbService(
                factory,
                Options.Create(new NntpDbOptions { ConnectionString = FakeNntpDbConnectionFactory.ConnectionString }),
                NullLogger<NntpDbService>.Instance);
            var shared = new StorageServerSharedConfigurationService(
                database,
                Options.Create(storage),
                Options.Create(acme),
                Options.Create(new RabbitMqOptions()),
                source,
                NullLogger<StorageServerSharedConfigurationService>.Instance,
                time,
                TimeSpan.FromSeconds(30));

            await database.StartAsync(CancellationToken.None);
            await shared.StartAsync(CancellationToken.None);
            try
            {
                var opens = factory.OpenCount;
                factory.Row = factory.Row with { CloudFlareZoneId = " " };
                await WaitForRefreshAsync(time, () => factory.OpenCount > opens);
                Assert.Equal("kept.example", storage.DnsSuffix);
                Assert.Equal("kept.example", acme.DnsSuffix);
                Assert.Equal("cache01.kept.example", source.Current.Fqdn);
            }
            finally
            {
                await shared.StopAsync(CancellationToken.None);
                await database.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        /// <summary>
        /// StopAsync ignores caller cancellation while waiting for the refresh execution to end.
        /// </summary>
        public async Task Stop_ignores_caller_cancellation_of_the_execution_wait()
        {
            var (database, shared) = await CreateStartedSharedConfigurationAsync(TimeSpan.FromHours(1));
            try
            {
                using var cts = new CancellationTokenSource();
                cts.Cancel();
                await shared.StopAsync(cts.Token);
            }
            finally
            {
                await database.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        /// <summary>
        /// StopAsync propagates cancellation that belongs to the execution task itself.
        /// </summary>
        public async Task Stop_propagates_unrelated_execution_cancellation()
        {
            var (database, shared) = await CreateStartedSharedConfigurationAsync(TimeSpan.FromHours(1));
            try
            {
                using var foreign = new CancellationTokenSource();
                foreign.Cancel();
                SetExecution(shared, Task.FromCanceled(foreign.Token));

                var canceled = await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => shared.StopAsync(CancellationToken.None));
                Assert.Equal(foreign.Token, canceled.CancellationToken);
            }
            finally
            {
                await database.StopAsync(CancellationToken.None);
            }
        }

        /// <summary>
        /// Starts NntpDbService and StorageServerSharedConfigurationService with a fake shared row.
        /// </summary>
        /// <param name="interval">Refresh interval for the shared configuration service.</param>
        /// <returns>Started database and shared configuration pair.</returns>
        private static async Task<(NntpDbService Database, StorageServerSharedConfigurationService Shared)> CreateStartedSharedConfigurationAsync(
            TimeSpan interval)
        {
            var storage = StorageServerTestOptions.CreateValid();
            var source = new StorageServerRuntimeOptionsSource();
            var database = new NntpDbService(
                new FakeNntpDbConnectionFactory(FakeNntpDbConnectionFactory.SharedRow()),
                Options.Create(new NntpDbOptions { ConnectionString = FakeNntpDbConnectionFactory.ConnectionString }),
                NullLogger<NntpDbService>.Instance);
            var shared = new StorageServerSharedConfigurationService(
                database,
                Options.Create(storage),
                Options.Create(new AcmeCloudflareOptions { BindPortTls = 1191, AcmeStateDir = "certs" }),
                Options.Create(new RabbitMqOptions()),
                source,
                NullLogger<StorageServerSharedConfigurationService>.Instance,
                TimeProvider.System,
                interval);

            await database.StartAsync(CancellationToken.None);
            await shared.StartAsync(CancellationToken.None);
            return (database, shared);
        }

        /// <summary>
        /// Reflectively replaces the private refresh execution task for stop-propagation tests.
        /// </summary>
        /// <param name="shared">Shared configuration service instance.</param>
        /// <param name="execution">Task to assign to _execution.</param>
        private static void SetExecution(StorageServerSharedConfigurationService shared, Task execution)
        {
            var field = typeof(StorageServerSharedConfigurationService).GetField(
                "_execution",
                BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(field);
            field.SetValue(shared, execution);
        }

        /// <summary>
        /// Advances fake time until a refresh condition is observed or times out.
        /// </summary>
        /// <param name="time">Fake time provider driving the refresh loop.</param>
        /// <param name="condition">Condition indicating refresh occurred.</param>
        /// <exception cref="TimeoutException">Thrown when refresh does not occur in time.</exception>
        private static async Task WaitForRefreshAsync(FakeTimeProvider time, Func<bool> condition)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(2);
            while (!condition())
            {
                if (DateTime.UtcNow > deadline)
                {
                    throw new TimeoutException("Shared configuration did not refresh.");
                }

                time.Advance(TimeSpan.FromSeconds(30));
                await Task.Yield();
            }
        }

        /// <summary>
        /// Logger provider that appends formatted messages into a shared list.
        /// </summary>
        /// <param name="messages">Destination list for formatted log lines.</param>
        private sealed class CollectingLoggerProvider(List<string> messages) : ILoggerProvider
        {
            /// <inheritdoc />
            public ILogger CreateLogger(string categoryName) => new CollectingLogger(messages);

            /// <inheritdoc />
            public void Dispose()
            {
            }

            /// <summary>Logger that appends formatter output to <paramref name="messages"/>.</summary>
            /// <param name="messages">Shared message sink.</param>
            private sealed class CollectingLogger(List<string> messages) : ILogger
            {
                /// <inheritdoc />
                public IDisposable BeginScope<TState>(TState state)
                    where TState : notnull => NullScope.Instance;

                /// <inheritdoc />
                public bool IsEnabled(LogLevel logLevel) => true;

                /// <inheritdoc />
                public void Log<TState>(
                    LogLevel logLevel,
                    EventId eventId,
                    TState state,
                    Exception? exception,
                    Func<TState, Exception?, string> formatter) =>
                    messages.Add(formatter(state, exception));

                /// <summary>No-op logging scope.</summary>
                private sealed class NullScope : IDisposable
                {
                    /// <summary>Shared no-op scope instance.</summary>
                    public static readonly NullScope Instance = new();

                    /// <inheritdoc />
                    public void Dispose()
                    {
                    }
                }
            }
        }
    }
}
