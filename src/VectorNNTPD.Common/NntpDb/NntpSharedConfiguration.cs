using System.Globalization;
using System.Text;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// One immutable <c>nntpsharedconfig</c> row. Values are the database values; bytes are not converted.
    /// </summary>
    /// <param name="MaxArticleBytes"><c>maxartsize</c> in bytes, 1 to <see cref="NntpSharedConfigurationColumns.MaxArticleBytesMaximum"/>.</param>
    /// <param name="SiteName">Path tracker component from <c>sitename</c>.</param>
    /// <param name="PrometheusUrl"><c>prometheusurl</c>, or <see langword="null"/> when the column is null. Stored only.</param>
    /// <param name="AcmeDirectoryUrl">Absolute HTTP or HTTPS <c>acmedirectoryurl</c>.</param>
    /// <param name="AcmeRenewalThresholdDays">Positive <c>acmerenewalthresholddays</c>.</param>
    /// <param name="CloudFlareZoneId">Non-empty <c>cloudflarezoneid</c>.</param>
    /// <param name="DnsSuffix">Canonical <c>dnssuffix</c>.</param>
    /// <param name="AcmeAccount">Trimmed <c>acmeaccount</c> contact email.</param>
    /// <param name="AcmeCertificatePassword"><c>acmecertpass</c>. Secret. Never log.</param>
    /// <param name="CloudFlareApiKey"><c>cloudflareapikey</c>. Secret. Never log.</param>
    /// <param name="RabbitMqPassword"><c>rabbitmqpassword</c>. Secret. Never log.</param>
    /// <param name="RabbitMqUsername">Trimmed <c>rabbitmqusername</c>.</param>
    /// <param name="RabbitMqConnectivity">Shared AMQP and Management connectivity columns.</param>
    /// <param name="RabbitMqWorkload">Shared RabbitMQ workload / reserved columns (not Serilog sink targets).</param>
    /// <param name="XTraceKey"><c>xtracekey</c>. Secret. Never log.</param>
    /// <param name="AccountCacheEncryptionKey"><c>accountcacheencryptionkey</c>. Secret. Never log.</param>
    /// <remarks>
    /// NNTPD and BackFiller publish <paramref name="AcmeAccount"/>, <paramref name="AcmeCertificatePassword"/>,
    /// <paramref name="CloudFlareApiKey"/>, <paramref name="RabbitMqUsername"/>, and <paramref name="RabbitMqPassword"/>
    /// from this row. Do not log those five values. RabbitMQ settings are MySQL-exclusive.
    /// </remarks>
    internal readonly record struct NntpSharedConfiguration(
        int MaxArticleBytes,
        string SiteName,
        string? PrometheusUrl,
        string AcmeDirectoryUrl,
        int AcmeRenewalThresholdDays,
        string CloudFlareZoneId,
        string DnsSuffix,
        string AcmeAccount = NntpSharedConfigurationColumns.PlaceholderAcmeAccount,
        string AcmeCertificatePassword = NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword,
        string CloudFlareApiKey = NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey,
        string RabbitMqPassword = NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword,
        string RabbitMqUsername = NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
        NntpSharedRabbitMqConnectivity RabbitMqConnectivity = default,
        NntpSharedRabbitMqWorkload RabbitMqWorkload = default,
        string? XTraceKey = null,
        string? AccountCacheEncryptionKey = null)
    {
        /// <summary>
        /// Copies the ACME directory, renewal threshold, account email, certificate password,
        /// Cloudflare API key, zone id, and DNS suffix onto <paramref name="options"/>.
        /// </summary>
        /// <param name="options">Options instance that ACME and Cloudflare read.</param>
        internal void CopyAcmeDnsTo(AcmeCloudflareOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            options.AcmeDirectoryUrl = AcmeDirectoryUrl;
            options.AcmeRenewalThresholdDays = AcmeRenewalThresholdDays;
            options.AcmeEmail = AcmeAccount;
            options.AcmeCertificatePassword = AcmeCertificatePassword;
            options.CloudFlareApiKey = CloudFlareApiKey;
            options.CloudFlareZoneId = CloudFlareZoneId;
            options.DnsSuffix = DnsSuffix;
        }

        /// <summary>
        /// Copies all shared RabbitMQ settings from MySQL onto <paramref name="options"/>.
        /// </summary>
        /// <param name="options">
        /// Options instance mutated in place. Prefer <see cref="CreateRabbitMqOptions"/> /
        /// <see cref="CreateCredentialUpdatedRabbitMqOptions"/> for publication so shared live
        /// options are never field-mutated under concurrent readers.
        /// </param>
        /// <remarks>
        /// MySQL is the exclusive authority. When connectivity columns are omitted (unit-test candidates),
        /// only username/password are written so fixtures can supply the rest explicitly.
        /// Safe when <paramref name="options"/> is a private candidate not yet published.
        /// </remarks>
        internal void CopyRabbitMqCredentialsTo(RabbitMqOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);

            if (RabbitMqConnectivity.HostsCsv is null)
            {
                options.Username = RabbitMqUsername;
                options.Password = RabbitMqPassword;
                return;
            }

            RabbitMqConnectivity.CopyTo(options, RabbitMqUsername, RabbitMqPassword);
            var workload = RabbitMqWorkload.ChannelLeaseTimeoutSeconds == 0
                ? NntpSharedRabbitMqWorkload.Placeholder
                : RabbitMqWorkload;
            workload.CopyTo(options);
        }

        /// <summary>
        /// Builds a new complete <see cref="RabbitMqOptions"/> from this MySQL snapshot (connectivity required).
        /// </summary>
        /// <returns>A new options graph ready to validate and publish atomically.</returns>
        /// <exception cref="InvalidOperationException"><see cref="RabbitMqConnectivity"/> has no <c>HostsCsv</c>.</exception>
        /// <remarks>
        /// Does not mutate any previously published options. Callers must validate then
        /// <see cref="RabbitMqSharedOptionsStore.Publish"/>.
        /// </remarks>
        internal RabbitMqOptions CreateRabbitMqOptions()
        {
            if (RabbitMqConnectivity.HostsCsv is null)
            {
                throw new InvalidOperationException(
                    "CreateRabbitMqOptions requires nntpsharedconfig RabbitMQ connectivity columns.");
            }

            var options = new RabbitMqOptions();
            CopyRabbitMqCredentialsTo(options);
            return options;
        }

        /// <summary>
        /// Builds a new options graph from <paramref name="previous"/> with only username/password replaced.
        /// </summary>
        /// <param name="previous">Previously published options (not mutated).</param>
        /// <returns>Deep clone of <paramref name="previous"/> with credentials from this snapshot.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="previous"/> is null.</exception>
        /// <remarks>
        /// Used when unit-test shared snapshots omit connectivity columns. Production MySQL rows include hosts.
        /// </remarks>
        internal RabbitMqOptions CreateCredentialUpdatedRabbitMqOptions(RabbitMqOptions previous)
        {
            ArgumentNullException.ThrowIfNull(previous);
            var next = previous.DeepClone();
            next.Username = RabbitMqUsername;
            next.Password = RabbitMqPassword;
            return next;
        }

        /// <summary>
        /// Non-secret fingerprint of AMQP-affecting shared RabbitMQ connectivity and credentials.
        /// </summary>
        /// <remarks>
        /// Format matches <see cref="RabbitMqOptions.AmqpConnectivityFingerprint"/> after
        /// <see cref="CopyRabbitMqCredentialsTo"/>. Credential contribution is a process-local
        /// <see cref="HashCode"/> so same-length rotations still trigger reconnect without logging secrets.
        /// </remarks>
        internal string RabbitMqConnectivityFingerprint()
        {
            var connectivity = RabbitMqConnectivity.HostsCsv is null
                ? NntpSharedRabbitMqConnectivity.Placeholder
                : RabbitMqConnectivity;
            var hosts = string.Join(',', connectivity.ParseHosts());
            var credentialHash = HashCode.Combine(RabbitMqUsername, RabbitMqPassword);
            return string.Create(
                CultureInfo.InvariantCulture,
                $"{hosts}|{connectivity.Port}|{connectivity.EnableSsl}|{connectivity.VirtualHost}|{connectivity.RequestedHeartbeatSeconds}|{connectivity.SocketTimeoutSeconds}|{connectivity.RpcTimeoutSeconds}|{connectivity.ConnectionBlockedTimeoutSeconds}|{connectivity.NetworkRecoveryIntervalSeconds}|{connectivity.PoolReconnectBaseDelayMs}|{connectivity.PoolReconnectMaxDelayMs}|{connectivity.RequestedChannelMax}|{credentialHash}");
        }

        /// <summary>Builds <c>{prefix}{serverId:00}.{DnsSuffix}</c> and rejects a name that is not a DNS FQDN of at most 253 characters.</summary>
        /// <param name="prefix">Fixed application prefix.</param>
        /// <param name="serverId">Validated server id.</param>
        /// <returns>The application FQDN for this snapshot.</returns>
        /// <exception cref="InvalidOperationException"><see cref="DnsSuffix"/> does not produce a usable FQDN.</exception>
        internal string RequireApplicationFqdn(string prefix, int serverId)
        {
            var fqdn = ApplicationFqdn.Build(prefix, serverId, DnsSuffix);
            if (fqdn.Length > ApplicationFqdn.MaximumLength || Uri.CheckHostName(fqdn) != UriHostNameType.Dns)
            {
                throw new InvalidOperationException("nntpsharedconfig.dnssuffix produces an invalid application FQDN.");
            }

            return fqdn;
        }

        /// <summary>
        /// Writes the generated record members with the five do-not-log values replaced by <see cref="SecretRedaction.Marker"/>.
        /// </summary>
        /// <param name="builder">Builder used by the generated <c>ToString</c>.</param>
        /// <returns><see langword="true"/>; members were written.</returns>
        private bool PrintMembers(StringBuilder builder)
        {
            builder.Append("MaxArticleBytes = ").Append(MaxArticleBytes)
                .Append(", SiteName = ").Append(SiteName)
                .Append(", PrometheusUrl = ").Append(PrometheusUrl)
                .Append(", AcmeDirectoryUrl = ").Append(AcmeDirectoryUrl)
                .Append(", AcmeRenewalThresholdDays = ").Append(AcmeRenewalThresholdDays)
                .Append(", CloudFlareZoneId = ").Append(CloudFlareZoneId)
                .Append(", DnsSuffix = ").Append(DnsSuffix)
                .Append(", AcmeAccount = ").AppendSecret(AcmeAccount)
                .Append(", AcmeCertificatePassword = ").AppendSecret(AcmeCertificatePassword)
                .Append(", CloudFlareApiKey = ").AppendSecret(CloudFlareApiKey)
                .Append(", RabbitMqPassword = ").AppendSecret(RabbitMqPassword)
                .Append(", RabbitMqUsername = ").AppendSecret(RabbitMqUsername)
                .Append(", RabbitMqConnectivity = ").Append(RabbitMqConnectivity)
                .Append(", RabbitMqWorkload = ").Append(RabbitMqWorkload)
                .Append(", XTraceKey = ").AppendSecret(XTraceKey)
                .Append(", AccountCacheEncryptionKey = ").AppendSecret(AccountCacheEncryptionKey);
            return true;
        }
    }

    /// <summary>One unread <c>nntpsharedconfig</c> candidate before validation.</summary>
    /// <param name="MaxArticleBytes">Raw <c>maxartsize</c> before the 1 to 10 MiB range check.</param>
    /// <param name="SiteName">Raw <c>sitename</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="PrometheusUrl">Raw <c>prometheusurl</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="AcmeDirectoryUrl">Raw <c>acmedirectoryurl</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="AcmeRenewalThresholdDays">Raw <c>acmerenewalthresholddays</c> before the positive-int check.</param>
    /// <param name="CloudFlareZoneId">Raw <c>cloudflarezoneid</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="DnsSuffix">Raw <c>dnssuffix</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="AcmeAccount">Raw <c>acmeaccount</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="AcmeCertificatePassword">Raw <c>acmecertpass</c>, or <see langword="null"/> when the column is null. Secret.</param>
    /// <param name="CloudFlareApiKey">Raw <c>cloudflareapikey</c>, or <see langword="null"/> when the column is null. Secret.</param>
    /// <param name="RabbitMqPassword">Raw <c>rabbitmqpassword</c>, or <see langword="null"/> when the column is null. Secret.</param>
    /// <param name="RabbitMqUsername">Raw <c>rabbitmqusername</c>, or <see langword="null"/> when the column is null.</param>
    /// <param name="RabbitMqConnectivity">Raw shared AMQP/Management connectivity, or <see langword="null"/> when omitted by a test row source.</param>
    /// <param name="RabbitMqWorkload">Raw shared RabbitMQ workload columns, or <see langword="null"/> when omitted by a test row source.</param>
    /// <param name="XTraceKey">Raw <c>xtracekey</c>, or <see langword="null"/> when the column is null. Secret.</param>
    /// <param name="AccountCacheEncryptionKey">Raw <c>accountcacheencryptionkey</c>, or <see langword="null"/> when the column is null. Secret.</param>
    internal readonly record struct NntpSharedConfigurationCandidate(
        long MaxArticleBytes,
        string? SiteName,
        string? PrometheusUrl,
        string? AcmeDirectoryUrl,
        long AcmeRenewalThresholdDays,
        string? CloudFlareZoneId,
        string? DnsSuffix,
        string? AcmeAccount = NntpSharedConfigurationColumns.PlaceholderAcmeAccount,
        string? AcmeCertificatePassword = NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword,
        string? CloudFlareApiKey = NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey,
        string? RabbitMqPassword = NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword,
        string? RabbitMqUsername = NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
        NntpSharedRabbitMqConnectivity? RabbitMqConnectivity = null,
        NntpSharedRabbitMqWorkload? RabbitMqWorkload = null,
        string? XTraceKey = null,
        string? AccountCacheEncryptionKey = null)
    {
        /// <summary>
        /// Writes the generated record members with the five do-not-log values replaced by <see cref="SecretRedaction.Marker"/>.
        /// </summary>
        /// <param name="builder">Builder used by the generated <c>ToString</c>.</param>
        /// <returns><see langword="true"/>; members were written.</returns>
        private bool PrintMembers(StringBuilder builder)
        {
            builder.Append("MaxArticleBytes = ").Append(MaxArticleBytes)
                .Append(", SiteName = ").Append(SiteName)
                .Append(", PrometheusUrl = ").Append(PrometheusUrl)
                .Append(", AcmeDirectoryUrl = ").Append(AcmeDirectoryUrl)
                .Append(", AcmeRenewalThresholdDays = ").Append(AcmeRenewalThresholdDays)
                .Append(", CloudFlareZoneId = ").Append(CloudFlareZoneId)
                .Append(", DnsSuffix = ").Append(DnsSuffix)
                .Append(", AcmeAccount = ").AppendSecret(AcmeAccount)
                .Append(", AcmeCertificatePassword = ").AppendSecret(AcmeCertificatePassword)
                .Append(", CloudFlareApiKey = ").AppendSecret(CloudFlareApiKey)
                .Append(", RabbitMqPassword = ").AppendSecret(RabbitMqPassword)
                .Append(", RabbitMqUsername = ").AppendSecret(RabbitMqUsername)
                .Append(", RabbitMqConnectivity = ").Append(RabbitMqConnectivity)
                .Append(", RabbitMqWorkload = ").Append(RabbitMqWorkload)
                .Append(", XTraceKey = ").AppendSecret(XTraceKey)
                .Append(", AccountCacheEncryptionKey = ").AppendSecret(AccountCacheEncryptionKey);
            return true;
        }
    }

    /// <summary>Schema lengths and non-secret placeholders for omitted candidate fields.</summary>
    /// <remarks>
    /// Placeholders exist so callers that construct a candidate without the credential columns still
    /// satisfy validation. The SQL reader always passes the database values, including null.
    /// </remarks>
    internal static class NntpSharedConfigurationColumns
    {
        /// <summary>
        /// Largest accepted <c>maxartsize</c>, inclusive: 10 MiB. The value sizes the BackFiller NNTP
        /// article buffer, so it bounds a single upstream response's allocation.
        /// </summary>
        internal const int MaxArticleBytesMaximum = 10 * 1024 * 1024;

        /// <summary>Maximum <c>acmeaccount</c> length.</summary>
        internal const int AcmeAccountMaximumLength = 45;

        /// <summary>Maximum <c>acmecertpass</c> length.</summary>
        internal const int AcmeCertificatePasswordMaximumLength = 32;

        /// <summary>Maximum <c>cloudflareapikey</c> length.</summary>
        internal const int CloudFlareApiKeyMaximumLength = 45;

        /// <summary>Maximum <c>rabbitmqpassword</c> length.</summary>
        internal const int RabbitMqPasswordMaximumLength = 45;

        /// <summary>Maximum <c>rabbitmqusername</c> length.</summary>
        internal const int RabbitMqUsernameMaximumLength = 45;

        /// <summary>Non-secret stand-in used when a candidate omits <c>acmeaccount</c>.</summary>
        internal const string PlaceholderAcmeAccount = "ops@example.test";

        /// <summary>Non-secret stand-in used when a candidate omits <c>acmecertpass</c>.</summary>
        internal const string PlaceholderAcmeCertificatePassword = "pfx-placeholder";

        /// <summary>Non-secret stand-in used when a candidate omits <c>cloudflareapikey</c>.</summary>
        internal const string PlaceholderCloudFlareApiKey = "cf-api-key-placeholder";

        /// <summary>Non-secret stand-in used when a candidate omits <c>rabbitmqpassword</c>.</summary>
        internal const string PlaceholderRabbitMqPassword = "rmq-password-placeholder";

        /// <summary>Non-secret stand-in used when a candidate omits <c>rabbitmqusername</c>.</summary>
        internal const string PlaceholderRabbitMqUsername = "rmq-user";

    }

    /// <summary>
    /// Supplies candidate rows when the session is not a provider connection.
    /// Production MySQL sessions do not implement this; the reader executes the query itself.
    /// </summary>
    internal interface INntpSharedConfigurationRowSource
    {
        /// <summary>Returns every candidate the reader should validate, at most two.</summary>
        /// <param name="cancellationToken">Token used to cancel the read.</param>
        /// <returns>Zero, one, or two candidates. A second candidate makes the configuration invalid.</returns>
        ValueTask<IReadOnlyList<NntpSharedConfigurationCandidate>> ReadCandidatesAsync(
            CancellationToken cancellationToken);
    }

    /// <summary>Published <see cref="NntpSharedConfiguration"/> used by one application.</summary>
    internal interface INntpSharedConfigurationCatalogue
    {
        /// <summary>Gets the last published snapshot.</summary>
        /// <exception cref="InvalidOperationException">No snapshot has been published.</exception>
        NntpSharedConfiguration Current { get; }
    }
}
