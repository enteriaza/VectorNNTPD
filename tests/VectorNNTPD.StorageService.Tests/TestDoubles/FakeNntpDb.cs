using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{

    /// <summary>
    /// Opens an in-memory NntpDB session that returns one <c>nntpsharedconfig</c> row.
    /// </summary>
    internal sealed class FakeNntpDbConnectionFactory : INntpDbConnectionFactory
    {
        /// <summary>
        /// Exposes ConnectionString for test assertions and scripting.
        /// </summary>
        internal const string ConnectionString =
            "Server=127.0.0.1;Database=nntp;User ID=nntparticles;Password=db-secret-xyz";

        /// <summary>Explicit test <c>nntpsharedconfig.xtracekey</c> stored by this fake database.</summary>
        internal const string TestXTraceKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

        /// <summary>Explicit test <c>nntpsharedconfig.accountcacheencryptionkey</c> stored by this fake database.</summary>
        internal const string TestAccountCacheEncryptionKey = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

        /// <summary>
        /// Creates a FakeNntpDbConnectionFactory instance for the surrounding test scenario.
        /// </summary>
        public FakeNntpDbConnectionFactory()
            : this(SharedRow())
        {
        }

        /// <summary>
        /// Creates a FakeNntpDbConnectionFactory instance for the surrounding test scenario.
        /// </summary>
        /// <param name="row">The row argument.</param>
        public FakeNntpDbConnectionFactory(NntpSharedConfigurationCandidate row) => Row = row;

        /// <summary>
        /// Exposes Row for test assertions and scripting.
        /// </summary>
        public NntpSharedConfigurationCandidate Row { get; set; }

        /// <summary>
        /// Exposes OpenCount for test assertions and scripting.
        /// </summary>
        public int OpenCount { get; private set; }

        /// <summary>
        /// Verifies open.
        /// </summary>
        /// <param name="connectionString">The connectionString argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public Task<INntpDbSession> OpenAsync(string connectionString, CancellationToken cancellationToken)
        {
            OpenCount++;
            return Task.FromResult<INntpDbSession>(new FakeNntpDbSession(this));
        }

        /// <summary>
        /// Supports SharedRow for the surrounding StorageService test.
        /// </summary>
        /// <param name="ninja">The ninja argument.</param>
        /// <param name="zoneId">Cloudflare zone id (ignored by the no-op double).</param>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        internal static NntpSharedConfigurationCandidate SharedRow(
            string dnsSuffix = "usenet.ninja",
            string zoneId = "0123456789abcdef0123456789abcdef",
            string directoryUrl = "https://acme-staging-v02.api.letsencrypt.org/directory",
            NntpSharedRabbitMqConnectivity? rabbitMqConnectivity = null,
            NntpSharedRabbitMqWorkload? rabbitMqWorkload = null,
            string? rabbitMqUsername = null,
            string? rabbitMqPassword = null) =>
            new(
                MaxArticleBytes: 5 * 1024 * 1024,
                SiteName: null,
                PrometheusUrl: "http://unused.example/metrics",
                AcmeDirectoryUrl: directoryUrl,
                AcmeRenewalThresholdDays: 21,
                CloudFlareZoneId: zoneId,
                DnsSuffix: dnsSuffix,
                AcmeAccount: NntpSharedConfigurationColumns.PlaceholderAcmeAccount,
                AcmeCertificatePassword: NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword,
                CloudFlareApiKey: NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey,
                RabbitMqPassword: rabbitMqPassword ?? NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword,
                RabbitMqUsername: rabbitMqUsername ?? NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
                RabbitMqConnectivity: rabbitMqConnectivity,
                RabbitMqWorkload: rabbitMqWorkload,
                XTraceKey: TestXTraceKey,
                AccountCacheEncryptionKey: TestAccountCacheEncryptionKey);
    }

    /// <summary>
    /// FakeNntpDbSession test support type.
    /// </summary>
    internal sealed class FakeNntpDbSession : INntpDbSession, INntpSharedConfigurationRowSource
    {
        /// <summary>
        /// Verifies factory.
        /// </summary>
        private readonly FakeNntpDbConnectionFactory _factory;

        /// <summary>
        /// Creates a FakeNntpDbSession instance for the surrounding test scenario.
        /// </summary>
        /// <param name="factory">Recording or fake RabbitMQ connection factory.</param>
        public FakeNntpDbSession(FakeNntpDbConnectionFactory factory) => _factory = factory;

        /// <summary>
        /// Verifies select one.
        /// </summary>
        /// <param name="new">The new argument.</param>
        public ValueTask<int> SelectOneAsync(CancellationToken cancellationToken) => new(1);

        /// <summary>
        /// Verifies read candidates.
        /// </summary>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public ValueTask<IReadOnlyList<NntpSharedConfigurationCandidate>> ReadCandidatesAsync(
            CancellationToken cancellationToken) =>
            new(new[] { _factory.Row });

        /// <summary>
        /// Supports CreateCommand for the surrounding StorageService test.
        /// </summary>
        public MySqlCommand CreateCommand() =>
            throw new NotSupportedException("The fake session does not execute SQL.");

        /// <summary>
        /// Verifies begin transaction.
        /// </summary>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public ValueTask<MySqlTransaction> BeginTransactionAsync(CancellationToken cancellationToken) =>
            throw new NotSupportedException("The fake session does not begin transactions.");

        /// <summary>
        /// Verifies begin transaction.
        /// </summary>
        /// <param name="isolationLevel">The isolationLevel argument.</param>
        /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
        public ValueTask<MySqlTransaction> BeginTransactionAsync(
            System.Data.IsolationLevel isolationLevel,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("The fake session does not begin transactions.");

        /// <summary>
        /// Releases owned resources and deletes temporary directories when configured.
        /// </summary>
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
