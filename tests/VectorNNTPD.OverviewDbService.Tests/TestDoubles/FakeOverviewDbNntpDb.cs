using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.OverviewDbService.Tests.TestDoubles
{
    /// <summary>Opens an in-memory NntpDB session that returns configured <c>nntpsharedconfig</c> rows.</summary>
    internal sealed class FakeOverviewDbNntpDbConnectionFactory : INntpDbConnectionFactory
    {
        /// <summary>Non-secret test connection string that satisfies NntpDB validation.</summary>
        internal const string ConnectionString =
            "Server=127.0.0.1;Database=nntp;User ID=overviewdb;Password=db-secret-xyz";

        /// <summary>Explicit test <c>nntpsharedconfig.xtracekey</c>.</summary>
        internal const string TestXTraceKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        /// <summary>Explicit test <c>nntpsharedconfig.accountcacheencryptionkey</c>.</summary>
        internal const string TestAccountCacheEncryptionKey = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

        /// <summary>Creates a factory that returns a valid shared-configuration row.</summary>
        public FakeOverviewDbNntpDbConnectionFactory()
            : this([SharedRow()])
        {
        }

        /// <summary>Creates a factory that returns <paramref name="rows"/>.</summary>
        /// <param name="rows">Candidate rows presented to the Common reader.</param>
        public FakeOverviewDbNntpDbConnectionFactory(IReadOnlyList<NntpSharedConfigurationCandidate> rows) =>
            Rows = rows;

        /// <summary>Gets or sets the candidate rows returned by each session.</summary>
        public IReadOnlyList<NntpSharedConfigurationCandidate> Rows { get; set; }

        /// <summary>Gets or sets an exception thrown by <see cref="OpenAsync"/>.</summary>
        public Exception? OpenException { get; set; }

        /// <summary>Gets the number of successful opens.</summary>
        public int OpenCount { get; private set; }

        /// <inheritdoc />
        public Task<INntpDbSession> OpenAsync(string connectionString, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (OpenException is not null)
            {
                throw OpenException;
            }

            OpenCount++;
            return Task.FromResult<INntpDbSession>(new FakeOverviewDbNntpDbSession(this));
        }

        /// <summary>Builds a valid Common shared-configuration candidate.</summary>
        internal static NntpSharedConfigurationCandidate SharedRow(
            string? rabbitMqUsername = null,
            string? rabbitMqPassword = null,
            NntpSharedRabbitMqConnectivity? rabbitMqConnectivity = null) =>
            new(
                MaxArticleBytes: 5 * 1024 * 1024,
                SiteName: "vector",
                PrometheusUrl: "http://unused.example/metrics",
                AcmeDirectoryUrl: "https://acme-staging-v02.api.letsencrypt.org/directory",
                AcmeRenewalThresholdDays: 21,
                CloudFlareZoneId: "0123456789abcdef0123456789abcdef",
                DnsSuffix: "usenet.ninja",
                AcmeAccount: NntpSharedConfigurationColumns.PlaceholderAcmeAccount,
                AcmeCertificatePassword: NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword,
                CloudFlareApiKey: NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey,
                RabbitMqPassword: rabbitMqPassword ?? NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword,
                RabbitMqUsername: rabbitMqUsername ?? NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
                RabbitMqConnectivity: rabbitMqConnectivity ?? TestConnectivity(),
                RabbitMqWorkload: NntpSharedRabbitMqWorkload.Placeholder,
                XTraceKey: TestXTraceKey,
                AccountCacheEncryptionKey: TestAccountCacheEncryptionKey);

        /// <summary>Connectivity used by host tests. Hosts are not dialled when the RabbitMQ factory is a fake.</summary>
        internal static NntpSharedRabbitMqConnectivity TestConnectivity() =>
            NntpSharedRabbitMqConnectivity.Placeholder with { HostsCsv = "127.0.0.1" };
    }

    /// <summary>In-memory NntpDB session used by OverviewDB host tests.</summary>
    internal sealed class FakeOverviewDbNntpDbSession : INntpDbSession, INntpSharedConfigurationRowSource
    {
        private readonly FakeOverviewDbNntpDbConnectionFactory _factory;

        /// <summary>Creates a session over <paramref name="factory"/>.</summary>
        /// <param name="factory">Owning factory that supplies candidate rows.</param>
        public FakeOverviewDbNntpDbSession(FakeOverviewDbNntpDbConnectionFactory factory) => _factory = factory;

        /// <inheritdoc />
        public ValueTask<int> SelectOneAsync(CancellationToken cancellationToken) => new(1);

        /// <inheritdoc />
        public ValueTask<IReadOnlyList<NntpSharedConfigurationCandidate>> ReadCandidatesAsync(
            CancellationToken cancellationToken) =>
            new(_factory.Rows);

        /// <inheritdoc />
        public MySqlCommand CreateCommand() =>
            throw new NotSupportedException("The fake session does not execute SQL.");

        /// <inheritdoc />
        public ValueTask<MySqlTransaction> BeginTransactionAsync(CancellationToken cancellationToken) =>
            throw new NotSupportedException("The fake session does not begin transactions.");

        /// <inheritdoc />
        public ValueTask<MySqlTransaction> BeginTransactionAsync(
            System.Data.IsolationLevel isolationLevel,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("The fake session does not begin transactions.");

        /// <inheritdoc />
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
