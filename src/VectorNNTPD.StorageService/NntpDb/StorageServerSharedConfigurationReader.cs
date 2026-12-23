using System.Globalization;
using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.StorageService.NntpDb
{

    /// <summary>
    /// Reads the <c>nntpsharedconfig</c> columns StorageServer applies.
    /// </summary>
    /// <remarks>
    /// The query selects <c>prometheusurl</c> as its first column; the Storage Prometheus push exporter interprets it.
    /// The query selects <c>maxartsize</c> so TAKETHIS can enforce the shared article-size limit.
    /// <c>sitename</c> remains discarded.
    /// NNTPD and BackFiller keep the shared Common reader, which still selects those columns.
    /// This type does not create schema or run migrations. RabbitMQ settings are MySQL-exclusive.
    /// </remarks>
    internal static class StorageServerSharedConfigurationReader
    {
        /// <summary>
        /// Selects at most two rows so a second row is visible. A singleton table is still invalid when empty or duplicated.
        /// </summary>
        internal const string SelectSql =
            "SELECT prometheusurl, acmedirectoryurl, acmerenewalthresholddays, cloudflarezoneid, dnssuffix, acmeaccount, acmecertpass, cloudflareapikey, rabbitmqpassword, rabbitmqusername, "
            + "rabbitmqhosts, rabbitmqport, rabbitmqenablessl, rabbitmqvirtualhost, rabbitmqmanagementbaseurl, rabbitmqmanagementrequesttimeoutseconds, "
            + "rabbitmqrequestedheartbeatseconds, rabbitmqsockettimeoutseconds, rabbitmqrpctimeoutseconds, rabbitmqconnectionblockedtimeoutseconds, "
            + "rabbitmqnetworkrecoveryintervalseconds, rabbitmqpoolreconnectbasedelayms, rabbitmqpoolreconnectmaxdelayms, rabbitmqrequestedchannelmax, "
            + "rabbitmqchannelleasetimeoutseconds, rabbitmqchannelpoolsize, rabbitmqminconnections, rabbitmqmaxconnections, rabbitmqmaxpendingleasewaiters, "
            + "rabbitmqconnectionscaledownidleseconds, rabbitmqscaledowncooldownseconds, rabbitmqminimumconnectionlifetimeseconds, "
            + "rabbitmqpublishconfirmtimeoutseconds, rabbitmqmaximumshutdowndraintimeoutseconds, rabbitmqdegradedthreshold, rabbitmqunhealthythreshold, "
            + "rabbitmqworkrequestmaxpayloadbytes, rabbitmqarticleworkdeliverylimit, rabbitmqarticleworkqueuemaxlength, rabbitmqarticleworkqueuemessagettlmilliseconds, "
            + "rabbitmqconsumerprefetchcount, rabbitmqdiagnosticpayloadcorrelationid "
            + ", maxartsize, xtracekey, accountcacheencryptionkey FROM nntpsharedconfig LIMIT 2";

        /// <summary>Ordinal of <c>maxartsize</c> in <see cref="SelectSql"/>.</summary>
        private const int MaxArticleBytesOrdinal = 42;

        /// <summary>Ordinal of <c>xtracekey</c> in <see cref="SelectSql"/>.</summary>
        private const int XTraceKeyOrdinal = 43;

        /// <summary>Ordinal of <c>accountcacheencryptionkey</c> in <see cref="SelectSql"/>.</summary>
        private const int AccountCacheEncryptionKeyOrdinal = 44;

        /// <summary>Reads one StorageServer <c>nntpsharedconfig</c> row and validates the columns this host applies.</summary>
        /// <param name="session">Open NntpDB session or row-source test double.</param>
        /// <param name="cancellationToken">Cancels the query.</param>
        /// <returns>Validated shared configuration snapshot.</returns>
        internal static async ValueTask<NntpSharedConfiguration> ReadAsync(
            INntpDbSession session,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(session);
            if (session is INntpSharedConfigurationRowSource source)
            {
                return Accept(await source.ReadCandidatesAsync(cancellationToken).ConfigureAwait(false));
            }

            await using var command = session.CreateCommand();
            command.CommandText = SelectSql;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            var rows = new List<NntpSharedConfigurationCandidate>(2);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                rows.Add(ReadRow(reader));
                if (rows.Count > 1)
                {
                    break;
                }
            }

            return Accept(rows);
        }

        /// <summary>Validates one candidate after discarding <c>sitename</c> (<c>prometheusurl</c> and <c>maxartsize</c> are kept).</summary>
        /// <param name="rows">Candidate rows (empty, one, or more than one).</param>
        /// <returns>Validated shared configuration, or the Common validator's multi-row failure path.</returns>
        internal static NntpSharedConfiguration Accept(IReadOnlyList<NntpSharedConfigurationCandidate> rows)
        {
            ArgumentNullException.ThrowIfNull(rows);
            if (rows.Count != 1)
            {
                return NntpSharedConfigurationReader.Validate(rows);
            }

            return NntpSharedConfigurationReader.Validate([DiscardUnusedColumns(rows[0])]);
        }

        /// <summary>Maps the Storage-selected ordinal layout into a shared-configuration candidate.</summary>
        /// <param name="reader">Open data reader positioned on a <c>nntpsharedconfig</c> row.</param>
        /// <returns>
        /// Candidate with the raw <c>prometheusurl</c> and placeholder <c>maxartsize</c>/<c>sitename</c> values that
        /// <see cref="DiscardUnusedColumns"/> / validation replace.
        /// </returns>
        private static NntpSharedConfigurationCandidate ReadRow(MySqlDataReader reader)
        {
            var connectivity = new NntpSharedRabbitMqConnectivity(
                HostsCsv: reader.IsDBNull(10) ? string.Empty : reader.GetString(10),
                Port: ReadInt32(reader, 11),
                EnableSsl: !reader.IsDBNull(12) && Convert.ToInt64(reader.GetValue(12), CultureInfo.InvariantCulture) != 0,
                VirtualHost: reader.IsDBNull(13) ? string.Empty : reader.GetString(13),
                ManagementBaseUrl: reader.IsDBNull(14) ? null : reader.GetString(14),
                ManagementRequestTimeoutSeconds: ReadInt32(reader, 15),
                RequestedHeartbeatSeconds: ReadInt32(reader, 16, missing: -1),
                SocketTimeoutSeconds: ReadInt32(reader, 17),
                RpcTimeoutSeconds: ReadInt32(reader, 18),
                ConnectionBlockedTimeoutSeconds: ReadInt32(reader, 19),
                NetworkRecoveryIntervalSeconds: ReadInt32(reader, 20),
                PoolReconnectBaseDelayMs: ReadInt32(reader, 21),
                PoolReconnectMaxDelayMs: ReadInt32(reader, 22),
                RequestedChannelMax: ReadInt32(reader, 23));

            var workload = new NntpSharedRabbitMqWorkload(
                ChannelLeaseTimeoutSeconds: ReadInt32(reader, 24),
                ChannelPoolSize: ReadInt32(reader, 25),
                MinConnections: ReadInt32(reader, 26),
                MaxConnections: ReadInt32(reader, 27),
                MaxPendingLeaseWaiters: ReadInt32(reader, 28),
                ConnectionScaleDownIdleSeconds: ReadInt32(reader, 29),
                ScaleDownCooldownSeconds: ReadInt32(reader, 30),
                MinimumConnectionLifetimeSeconds: ReadInt32(reader, 31),
                PublishConfirmTimeoutSeconds: ReadInt32(reader, 32),
                MaximumShutdownDrainTimeoutSeconds: ReadInt32(reader, 33),
                DegradedThreshold: reader.IsDBNull(34)
                    ? 0d
                    : Convert.ToDouble(reader.GetValue(34), CultureInfo.InvariantCulture),
                UnhealthyThreshold: ReadInt32(reader, 35),
                WorkRequestMaxPayloadBytes: ReadInt32(reader, 36),
                ArticleWorkDeliveryLimit: ReadInt32(reader, 37),
                ArticleWorkQueueMaxLength: ReadInt32(reader, 38),
                ArticleWorkQueueMessageTtlMilliseconds: ReadInt32(reader, 39),
                ConsumerPrefetchCount: ReadPrefetch(reader, 40),
                DiagnosticPayloadCorrelationId: reader.IsDBNull(41) ? null : reader.GetString(41));

            return new(
                MaxArticleBytes: reader.IsDBNull(MaxArticleBytesOrdinal) ? 0 : Convert.ToInt64(reader.GetValue(MaxArticleBytesOrdinal), CultureInfo.InvariantCulture),
                SiteName: "unused",
                PrometheusUrl: reader.IsDBNull(0) ? null : reader.GetString(0),
                AcmeDirectoryUrl: reader.IsDBNull(1) ? null : reader.GetString(1),
                AcmeRenewalThresholdDays: reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2)),
                CloudFlareZoneId: reader.IsDBNull(3) ? null : reader.GetString(3),
                DnsSuffix: reader.IsDBNull(4) ? null : reader.GetString(4),
                AcmeAccount: reader.IsDBNull(5) ? null : reader.GetString(5),
                AcmeCertificatePassword: reader.IsDBNull(6) ? null : reader.GetString(6),
                CloudFlareApiKey: reader.IsDBNull(7) ? null : reader.GetString(7),
                RabbitMqPassword: reader.IsDBNull(8) ? null : reader.GetString(8),
                RabbitMqUsername: reader.IsDBNull(9) ? null : reader.GetString(9),
                RabbitMqConnectivity: connectivity,
                RabbitMqWorkload: workload,
                XTraceKey: reader.IsDBNull(XTraceKeyOrdinal) ? null : reader.GetString(XTraceKeyOrdinal),
                AccountCacheEncryptionKey: reader.IsDBNull(AccountCacheEncryptionKeyOrdinal) ? null : reader.GetString(AccountCacheEncryptionKeyOrdinal));
        }

        /// <summary>
        /// Replaces the unused <c>sitename</c> column with an inert placeholder so shared validation still runs.
        /// <c>prometheusurl</c> is kept for the Storage Prometheus push exporter, and <c>maxartsize</c> is kept for TAKETHIS.
        /// </summary>
        /// <param name="row">Candidate row from MySQL or a test source.</param>
        /// <returns>Candidate with <c>sitename</c> discarded and <c>prometheusurl</c> and <c>maxartsize</c> preserved.</returns>
        private static NntpSharedConfigurationCandidate DiscardUnusedColumns(NntpSharedConfigurationCandidate row) =>
            row with
            {
                SiteName = "unused",
            };

        /// <summary>Reads a 32-bit integer column, returning <paramref name="missing"/> for null or out-of-range values.</summary>
        /// <param name="reader">Open data reader.</param>
        /// <param name="ordinal">Zero-based column ordinal.</param>
        /// <param name="missing">Value used when the column is null or out of <see cref="int"/> range.</param>
        private static int ReadInt32(MySqlDataReader reader, int ordinal, int missing = 0)
        {
            if (reader.IsDBNull(ordinal))
            {
                return missing;
            }

            var value = Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);
            return value is < int.MinValue or > int.MaxValue ? missing : (int)value;
        }

        /// <summary>Reads optional consumer prefetch, parsing through the shared RabbitMQ validator.</summary>
        /// <param name="reader">Open data reader.</param>
        /// <param name="ordinal">Zero-based column ordinal.</param>
        /// <returns>Parsed prefetch, or <see langword="null"/> when the column is null.</returns>
        private static ushort? ReadPrefetch(MySqlDataReader reader, int ordinal)
        {
            if (reader.IsDBNull(ordinal))
            {
                return null;
            }

            return NntpSharedConfigurationReader.ParseConsumerPrefetchCount(
                Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture));
        }
    }
}
