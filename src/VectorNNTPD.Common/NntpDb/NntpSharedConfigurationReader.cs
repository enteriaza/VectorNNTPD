using System.Globalization;
using MySqlConnector;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// Reads and validates one <c>nntpsharedconfig</c> row.
    /// </summary>
    /// <remarks>
    /// This type has no timer, background task, or application lifecycle.
    /// <c>maxartsize</c> is bytes, from 1 to <see cref="NntpSharedConfigurationColumns.MaxArticleBytesMaximum"/> inclusive;
    /// a value outside that range fails the load and is never clamped. <c>prometheusurl</c> is stored and is not interpreted.
    /// </remarks>
    internal static class NntpSharedConfigurationReader
    {
        /// <summary>
        /// Selects at most two rows so a second row is visible. A singleton table is still invalid when empty or duplicated.
        /// </summary>
        internal const string SelectSql =
            "SELECT maxartsize, sitename, prometheusurl, acmedirectoryurl, acmerenewalthresholddays, cloudflarezoneid, dnssuffix, acmeaccount, acmecertpass, cloudflareapikey, rabbitmqpassword, rabbitmqusername, "
            + "rabbitmqhosts, rabbitmqport, rabbitmqenablessl, rabbitmqvirtualhost, rabbitmqmanagementbaseurl, rabbitmqmanagementrequesttimeoutseconds, "
            + "rabbitmqrequestedheartbeatseconds, rabbitmqsockettimeoutseconds, rabbitmqrpctimeoutseconds, rabbitmqconnectionblockedtimeoutseconds, "
            + "rabbitmqnetworkrecoveryintervalseconds, rabbitmqpoolreconnectbasedelayms, rabbitmqpoolreconnectmaxdelayms, rabbitmqrequestedchannelmax, "
            + "rabbitmqchannelleasetimeoutseconds, rabbitmqchannelpoolsize, rabbitmqminconnections, rabbitmqmaxconnections, rabbitmqmaxpendingleasewaiters, "
            + "rabbitmqconnectionscaledownidleseconds, rabbitmqscaledowncooldownseconds, rabbitmqminimumconnectionlifetimeseconds, "
            + "rabbitmqpublishconfirmtimeoutseconds, rabbitmqmaximumshutdowndraintimeoutseconds, rabbitmqdegradedthreshold, rabbitmqunhealthythreshold, "
            + "rabbitmqworkrequestmaxpayloadbytes, rabbitmqarticleworkdeliverylimit, rabbitmqarticleworkqueuemaxlength, rabbitmqarticleworkqueuemessagettlmilliseconds, "
            + "rabbitmqconsumerprefetchcount, rabbitmqdiagnosticpayloadcorrelationid, "
            + "xtracekey, accountcacheencryptionkey "
            + "FROM nntpsharedconfig LIMIT 2";

        /// <summary>Ordinal of <c>xtracekey</c> in <see cref="SelectSql"/>.</summary>
        private const int XTraceKeyOrdinal = 44;

        /// <summary>Ordinal of <c>accountcacheencryptionkey</c> in <see cref="SelectSql"/>.</summary>
        private const int AccountCacheEncryptionKeyOrdinal = 45;

        /// <summary>Reads <c>nntpsharedconfig</c> from <paramref name="session"/> and validates the row.</summary>
        /// <param name="session">Open logical session.</param>
        /// <param name="cancellationToken">Token used to cancel the query.</param>
        /// <returns>The validated snapshot.</returns>
        /// <exception cref="InvalidOperationException">The row is missing, duplicated, or fails the audited contract.</exception>
        internal static ValueTask<NntpSharedConfiguration> ReadAsync(
            INntpDbSession session,
            CancellationToken cancellationToken) =>
            ReadAsync(session, transaction: null, cancellationToken);

        /// <summary>
        /// Reads <c>nntpsharedconfig</c> on <paramref name="session"/>, optionally enlisted in
        /// <paramref name="transaction"/> so a multi-query refresh shares one InnoDB snapshot.
        /// </summary>
        /// <param name="session">Open logical session.</param>
        /// <param name="transaction">
        /// Active transaction on <paramref name="session"/>, or <see langword="null"/> for an auto-commit read.
        /// </param>
        /// <param name="cancellationToken">Token used to cancel the query.</param>
        /// <returns>The validated snapshot.</returns>
        /// <exception cref="InvalidOperationException">The row is missing, duplicated, or fails the audited contract.</exception>
        internal static async ValueTask<NntpSharedConfiguration> ReadAsync(
            INntpDbSession session,
            MySqlTransaction? transaction,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(session);
            if (session is INntpSharedConfigurationRowSource source)
            {
                return Validate(await source.ReadCandidatesAsync(cancellationToken).ConfigureAwait(false));
            }

            await using var command = session.CreateCommand();
            if (transaction is not null)
            {
                command.Transaction = transaction;
            }

            command.CommandText = SelectSql;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            var rows = new List<NntpSharedConfigurationCandidate>(2);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var maxArticleBytes = reader.IsDBNull(0) ? 0L : Convert.ToInt64(reader.GetValue(0));
                var siteName = reader.IsDBNull(1) ? null : reader.GetString(1);
                var prometheusUrl = reader.IsDBNull(2) ? null : reader.GetString(2);
                var acmeDirectoryUrl = reader.IsDBNull(3) ? null : reader.GetString(3);
                var acmeRenewalThresholdDays = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4));
                var cloudFlareZoneId = reader.IsDBNull(5) ? null : reader.GetString(5);
                var dnsSuffix = reader.IsDBNull(6) ? null : reader.GetString(6);
                var acmeAccount = reader.IsDBNull(7) ? null : reader.GetString(7);
                var acmeCertificatePassword = reader.IsDBNull(8) ? null : reader.GetString(8);
                var cloudFlareApiKey = reader.IsDBNull(9) ? null : reader.GetString(9);
                var rabbitMqPassword = reader.IsDBNull(10) ? null : reader.GetString(10);
                var rabbitMqUsername = reader.IsDBNull(11) ? null : reader.GetString(11);
                var rabbitMqConnectivity = ReadRabbitMqConnectivity(reader, startingOrdinal: 12);
                var rabbitMqWorkload = ReadRabbitMqWorkload(reader, startingOrdinal: 26);
                rows.Add(new NntpSharedConfigurationCandidate(
                    maxArticleBytes,
                    siteName,
                    prometheusUrl,
                    acmeDirectoryUrl,
                    acmeRenewalThresholdDays,
                    cloudFlareZoneId,
                    dnsSuffix,
                    acmeAccount,
                    acmeCertificatePassword,
                    cloudFlareApiKey,
                    rabbitMqPassword,
                    rabbitMqUsername,
                    rabbitMqConnectivity,
                    rabbitMqWorkload,
                    reader.IsDBNull(XTraceKeyOrdinal) ? null : reader.GetString(XTraceKeyOrdinal),
                    reader.IsDBNull(AccountCacheEncryptionKeyOrdinal) ? null : reader.GetString(AccountCacheEncryptionKeyOrdinal)));
                if (rows.Count > 1)
                {
                    break;
                }
            }

            return Validate(rows);
        }

        /// <summary>Validates the audited <c>nntpsharedconfig</c> contract.</summary>
        /// <param name="rows">Candidates. Exactly one is required.</param>
        /// <returns>The validated snapshot.</returns>
        /// <exception cref="InvalidOperationException">The candidates are not one valid row.</exception>
        internal static NntpSharedConfiguration Validate(IReadOnlyList<NntpSharedConfigurationCandidate> rows)
        {
            ArgumentNullException.ThrowIfNull(rows);
            if (rows.Count == 0)
            {
                throw new InvalidOperationException("nntpsharedconfig has no row.");
            }

            if (rows.Count != 1)
            {
                throw new InvalidOperationException("nntpsharedconfig has more than one row.");
            }

            var row = rows[0];
            if (row.MaxArticleBytes is < 1 or > NntpSharedConfigurationColumns.MaxArticleBytesMaximum)
            {
                throw new InvalidOperationException(string.Create(
                    CultureInfo.InvariantCulture,
                    $"nntpsharedconfig.maxartsize is {row.MaxArticleBytes} bytes; it must be from 1 to {NntpSharedConfigurationColumns.MaxArticleBytesMaximum} bytes (10 MiB)."));
            }

            if (!ArticlePathCanonicalizer.IsValidSiteName(row.SiteName))
            {
                throw new InvalidOperationException("nntpsharedconfig.sitename is not a valid Path component.");
            }

            if (string.IsNullOrWhiteSpace(row.AcmeDirectoryUrl)
                || !Uri.TryCreate(row.AcmeDirectoryUrl.Trim(), UriKind.Absolute, out var directoryUri)
                || (directoryUri.Scheme != Uri.UriSchemeHttp && directoryUri.Scheme != Uri.UriSchemeHttps))
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.acmedirectoryurl must be an absolute HTTP or HTTPS URL.");
            }

            if (row.AcmeRenewalThresholdDays is < 1 or > int.MaxValue)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.acmerenewalthresholddays must be a positive 32-bit integer.");
            }

            if (string.IsNullOrWhiteSpace(row.CloudFlareZoneId))
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.cloudflarezoneid is required and cannot be empty.");
            }

            string dnsSuffix;
            try
            {
                dnsSuffix = ApplicationFqdn.CanonicalizeDnsSuffix(row.DnsSuffix!);
            }
            catch (ArgumentException)
            {
                throw new InvalidOperationException("nntpsharedconfig.dnssuffix is not a syntactically valid DNS name.");
            }

            if (!NntpdDnsName.IsValidSuffix(dnsSuffix) || dnsSuffix.Split('.').Length < 2)
            {
                throw new InvalidOperationException("nntpsharedconfig.dnssuffix is not a syntactically valid DNS name.");
            }

            var acmeAccount = RequireTrimmedCredential(
                row.AcmeAccount,
                "acmeaccount",
                NntpSharedConfigurationColumns.AcmeAccountMaximumLength);
            if (!AcmeCloudflareOptionsValidator.IsPlausibleEmail(acmeAccount))
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.acmeaccount must be a valid contact email address.");
            }

            var acmeCertificatePassword = RequireOpaqueCredential(
                row.AcmeCertificatePassword,
                "acmecertpass",
                NntpSharedConfigurationColumns.AcmeCertificatePasswordMaximumLength);
            var cloudFlareApiKey = RequireOpaqueCredential(
                row.CloudFlareApiKey,
                "cloudflareapikey",
                NntpSharedConfigurationColumns.CloudFlareApiKeyMaximumLength);
            var rabbitMqPassword = RequireOpaqueCredential(
                row.RabbitMqPassword,
                "rabbitmqpassword",
                NntpSharedConfigurationColumns.RabbitMqPasswordMaximumLength);
            var rabbitMqUsername = RequireTrimmedCredential(
                row.RabbitMqUsername,
                "rabbitmqusername",
                NntpSharedConfigurationColumns.RabbitMqUsernameMaximumLength);

            var rabbitMqConnectivity = ValidateRabbitMqConnectivity(
                row.RabbitMqConnectivity ?? NntpSharedRabbitMqConnectivity.Placeholder);
            var rabbitMqWorkload = ValidateRabbitMqWorkload(
                row.RabbitMqWorkload ?? NntpSharedRabbitMqWorkload.Placeholder);
            if (rabbitMqWorkload.ChannelLeaseTimeoutSeconds < rabbitMqConnectivity.RpcTimeoutSeconds)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqchannelleasetimeoutseconds must be >= rabbitmqrpctimeoutseconds.");
            }

            var xtraceKey = NntpSharedKeyEncoding.Require(row.XTraceKey, "xtracekey");
            var accountCacheEncryptionKey = NntpSharedKeyEncoding.Require(row.AccountCacheEncryptionKey, "accountcacheencryptionkey");

            return new NntpSharedConfiguration(
                (int)row.MaxArticleBytes,
                row.SiteName!,
                row.PrometheusUrl,
                row.AcmeDirectoryUrl.Trim(),
                (int)row.AcmeRenewalThresholdDays,
                row.CloudFlareZoneId.Trim(),
                dnsSuffix,
                acmeAccount,
                acmeCertificatePassword,
                cloudFlareApiKey,
                rabbitMqPassword,
                rabbitMqUsername,
                rabbitMqConnectivity,
                rabbitMqWorkload,
                xtraceKey,
                accountCacheEncryptionKey);
        }

        /// <summary>Reads shared RabbitMQ connectivity columns starting at <paramref name="startingOrdinal"/>.</summary>
        private static NntpSharedRabbitMqConnectivity ReadRabbitMqConnectivity(
            System.Data.Common.DbDataReader reader,
            int startingOrdinal)
        {
            var i = startingOrdinal;
            var hostsCsv = reader.IsDBNull(i) ? null : reader.GetString(i);
            i++;
            var port = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var enableSsl = !reader.IsDBNull(i) && Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture) != 0;
            i++;
            var virtualHost = reader.IsDBNull(i) ? null : reader.GetString(i);
            i++;
            var managementBaseUrl = reader.IsDBNull(i) ? null : reader.GetString(i);
            i++;
            var managementTimeout = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var heartbeat = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var socketTimeout = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var rpcTimeout = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var blockedTimeout = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var networkRecovery = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var reconnectBase = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var reconnectMax = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var channelMax = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);

            return new NntpSharedRabbitMqConnectivity(
                HostsCsv: hostsCsv ?? string.Empty,
                Port: port is < 1 or > int.MaxValue ? 0 : (int)port,
                EnableSsl: enableSsl,
                VirtualHost: virtualHost ?? string.Empty,
                ManagementBaseUrl: managementBaseUrl,
                ManagementRequestTimeoutSeconds: managementTimeout is < 1 or > int.MaxValue ? 0 : (int)managementTimeout,
                RequestedHeartbeatSeconds: heartbeat is < 0 or > int.MaxValue ? -1 : (int)heartbeat,
                SocketTimeoutSeconds: socketTimeout is < 1 or > int.MaxValue ? 0 : (int)socketTimeout,
                RpcTimeoutSeconds: rpcTimeout is < 1 or > int.MaxValue ? 0 : (int)rpcTimeout,
                ConnectionBlockedTimeoutSeconds: blockedTimeout is < 1 or > int.MaxValue ? 0 : (int)blockedTimeout,
                NetworkRecoveryIntervalSeconds: networkRecovery is < 1 or > int.MaxValue ? 0 : (int)networkRecovery,
                PoolReconnectBaseDelayMs: reconnectBase is < 1 or > int.MaxValue ? 0 : (int)reconnectBase,
                PoolReconnectMaxDelayMs: reconnectMax is < 1 or > int.MaxValue ? 0 : (int)reconnectMax,
                RequestedChannelMax: channelMax is < 1 or > int.MaxValue ? 0 : (int)channelMax);
        }

        /// <summary>Validates shared RabbitMQ connectivity ranges and host CSV shape.</summary>
        private static NntpSharedRabbitMqConnectivity ValidateRabbitMqConnectivity(NntpSharedRabbitMqConnectivity row)
        {
            _ = row.ParseHosts();

            if (row.Port is < 1 or > 65535)
            {
                throw new InvalidOperationException("nntpsharedconfig.rabbitmqport must be between 1 and 65535.");
            }

            if (string.IsNullOrWhiteSpace(row.VirtualHost))
            {
                throw new InvalidOperationException("nntpsharedconfig.rabbitmqvirtualhost is required and cannot be empty.");
            }

            if (row.ManagementBaseUrl is not null)
            {
                if (string.IsNullOrWhiteSpace(row.ManagementBaseUrl)
                    || !Uri.TryCreate(row.ManagementBaseUrl.Trim(), UriKind.Absolute, out var managementUri)
                    || (managementUri.Scheme != Uri.UriSchemeHttp && managementUri.Scheme != Uri.UriSchemeHttps)
                    || !string.IsNullOrEmpty(managementUri.UserInfo)
                    || !string.IsNullOrEmpty(managementUri.Query)
                    || !string.IsNullOrEmpty(managementUri.Fragment)
                    || managementUri.AbsolutePath is not ("/" or ""))
                {
                    throw new InvalidOperationException(
                        "nntpsharedconfig.rabbitmqmanagementbaseurl must be an absolute http or https URL without credentials, path, query, or fragment.");
                }
            }

            if (row.ManagementRequestTimeoutSeconds is < 1 or > 60)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqmanagementrequesttimeoutseconds must be between 1 and 60.");
            }

            if (row.RequestedHeartbeatSeconds is < 0 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqrequestedheartbeatseconds must be between 0 and 3600.");
            }

            if (row.SocketTimeoutSeconds is < 5 or > 600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqsockettimeoutseconds must be between 5 and 600.");
            }

            if (row.RpcTimeoutSeconds is < 1 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqrpctimeoutseconds must be between 1 and 3600.");
            }

            if (row.ConnectionBlockedTimeoutSeconds is < 5 or > 3600
                || row.ConnectionBlockedTimeoutSeconds < row.RpcTimeoutSeconds)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqconnectionblockedtimeoutseconds must be between 5 and 3600 and >= rabbitmqrpctimeoutseconds.");
            }

            if (row.NetworkRecoveryIntervalSeconds is < 1 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqnetworkrecoveryintervalseconds must be between 1 and 3600.");
            }

            if (row.PoolReconnectBaseDelayMs is < 50 or > 60000)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqpoolreconnectbasedelayms must be between 50 and 60000.");
            }

            if (row.PoolReconnectMaxDelayMs is < 50 or > 300000
                || row.PoolReconnectMaxDelayMs < row.PoolReconnectBaseDelayMs)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqpoolreconnectmaxdelayms must be between 50 and 300000 and >= rabbitmqpoolreconnectbasedelayms.");
            }

            if (row.RequestedChannelMax is < 1 or > 65535)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqrequestedchannelmax must be between 1 and 65535.");
            }

            return row with
            {
                HostsCsv = string.Join(',', row.ParseHosts()),
                VirtualHost = row.VirtualHost.Trim(),
                ManagementBaseUrl = row.ManagementBaseUrl?.Trim(),
            };
        }

        /// <summary>Reads shared RabbitMQ workload columns starting at <paramref name="startingOrdinal"/>.</summary>
        private static NntpSharedRabbitMqWorkload ReadRabbitMqWorkload(
            System.Data.Common.DbDataReader reader,
            int startingOrdinal)
        {
            var i = startingOrdinal;
            int ReadRequiredInt()
            {
                var value = reader.IsDBNull(i) ? 0L : Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture);
                i++;
                return value is < int.MinValue or > int.MaxValue ? 0 : (int)value;
            }

            var channelLease = ReadRequiredInt();
            var channelPool = ReadRequiredInt();
            var minConnections = ReadRequiredInt();
            var maxConnections = ReadRequiredInt();
            var maxPending = ReadRequiredInt();
            var scaleDownIdle = ReadRequiredInt();
            var scaleDownCooldown = ReadRequiredInt();
            var minLifetime = ReadRequiredInt();
            var publishConfirm = ReadRequiredInt();
            var shutdownDrain = ReadRequiredInt();
            var degraded = reader.IsDBNull(i) ? 0d : Convert.ToDouble(reader.GetValue(i), CultureInfo.InvariantCulture);
            i++;
            var unhealthy = ReadRequiredInt();
            var workRequestMax = ReadRequiredInt();
            var deliveryLimit = ReadRequiredInt();
            var queueMaxLength = ReadRequiredInt();
            var queueTtl = ReadRequiredInt();
            ushort? prefetch = reader.IsDBNull(i)
                ? null
                : ParseConsumerPrefetchCount(Convert.ToInt64(reader.GetValue(i), CultureInfo.InvariantCulture));

            i++;
            var diagnosticId = reader.IsDBNull(i) ? null : reader.GetString(i);

            return new NntpSharedRabbitMqWorkload(
                ChannelLeaseTimeoutSeconds: channelLease,
                ChannelPoolSize: channelPool,
                MinConnections: minConnections,
                MaxConnections: maxConnections,
                MaxPendingLeaseWaiters: maxPending,
                ConnectionScaleDownIdleSeconds: scaleDownIdle,
                ScaleDownCooldownSeconds: scaleDownCooldown,
                MinimumConnectionLifetimeSeconds: minLifetime,
                PublishConfirmTimeoutSeconds: publishConfirm,
                MaximumShutdownDrainTimeoutSeconds: shutdownDrain,
                DegradedThreshold: degraded,
                UnhealthyThreshold: unhealthy,
                WorkRequestMaxPayloadBytes: workRequestMax,
                ArticleWorkDeliveryLimit: deliveryLimit,
                ArticleWorkQueueMaxLength: queueMaxLength,
                ArticleWorkQueueMessageTtlMilliseconds: queueTtl,
                ConsumerPrefetchCount: prefetch,
                DiagnosticPayloadCorrelationId: diagnosticId);
        }

        /// <summary>
        /// Parses <c>nntpsharedconfig.rabbitmqconsumerprefetchcount</c>.
        /// </summary>
        /// <param name="raw">Non-null column value. SQL <c>NULL</c> must stay <see langword="null"/> before calling.</param>
        /// <returns>The prefetch count in the inclusive range 1–65535.</returns>
        /// <exception cref="InvalidOperationException">
        /// <paramref name="raw"/> is outside 1–65535. The numeric value is included; it is not a secret.
        /// </exception>
        /// <remarks>
        /// SQL <c>NULL</c> means prefetch unset. A present out-of-range value must fail startup rather than
        /// silently becoming unset.
        /// </remarks>
        internal static ushort ParseConsumerPrefetchCount(long raw)
        {
            if (raw is < 1 or > 65535)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqconsumerprefetchcount must be between 1 and 65535 when set.");
            }

            return (ushort)raw;
        }

        /// <summary>Validates workload ranges using the same bounds as <c>RabbitMqOptionsValidator</c>.</summary>
        private static NntpSharedRabbitMqWorkload ValidateRabbitMqWorkload(NntpSharedRabbitMqWorkload row)
        {
            if (row.ChannelLeaseTimeoutSeconds is < 1 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqchannelleasetimeoutseconds must be between 1 and 3600.");
            }

            if (row.ChannelPoolSize is < 1 or > 8192)
            {
                throw new InvalidOperationException("nntpsharedconfig.rabbitmqchannelpoolsize must be between 1 and 8192.");
            }

            if (row.MinConnections is < 1 or > 512 || row.MaxConnections is < 1 or > 512
                || row.MaxConnections < row.MinConnections)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqminconnections/maxconnections must be between 1 and 512 with max >= min.");
            }

            if (row.MaxPendingLeaseWaiters is < 0 or > 65536)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqmaxpendingleasewaiters must be between 0 and 65536.");
            }

            if (row.ConnectionScaleDownIdleSeconds is < 30 or > 86400)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqconnectionscaledownidleseconds must be between 30 and 86400.");
            }

            if (row.ScaleDownCooldownSeconds is < 0 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqscaledowncooldownseconds must be between 0 and 3600.");
            }

            if (row.MinimumConnectionLifetimeSeconds is < 30 or > 86400)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqminimumconnectionlifetimeseconds must be between 30 and 86400.");
            }

            if (row.PublishConfirmTimeoutSeconds is < 1 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqpublishconfirmtimeoutseconds must be between 1 and 3600.");
            }

            if (row.MaximumShutdownDrainTimeoutSeconds is < 1 or > 3600)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqmaximumshutdowndraintimeoutseconds must be between 1 and 3600.");
            }

            if (row.DegradedThreshold is <= 0 or > 1)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqdegradedthreshold must be greater than 0 and at most 1.");
            }

            if (row.UnhealthyThreshold is < 1 or > 120)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqunhealthythreshold must be between 1 and 120.");
            }

            if (row.WorkRequestMaxPayloadBytes is < 1 or > 4096)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqworkrequestmaxpayloadbytes must be between 1 and 4096.");
            }

            if (row.ArticleWorkDeliveryLimit is < 1 or > 1000)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqarticleworkdeliverylimit must be between 1 and 1000.");
            }

            if (row.ArticleWorkQueueMaxLength is < 1 or > 10_000_000)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqarticleworkqueuemaxlength must be between 1 and 10000000.");
            }

            if (row.ArticleWorkQueueMessageTtlMilliseconds is < 1 or > 86_400_000)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqarticleworkqueuemessagettlmilliseconds must be between 1 and 86400000.");
            }

            return row with
            {
                DiagnosticPayloadCorrelationId = string.IsNullOrWhiteSpace(row.DiagnosticPayloadCorrelationId)
                    ? null
                    : row.DiagnosticPayloadCorrelationId.Trim(),
            };
        }

        /// <summary>Rejects a blank credential and stores it without trimming.</summary>
        /// <param name="value">Column value. Null and white space are rejected.</param>
        /// <param name="column">Unqualified column name used in the exception. The value is never included.</param>
        /// <param name="maximumLength">Schema maximum length, inclusive.</param>
        /// <returns>The original value.</returns>
        private static string RequireOpaqueCredential(string? value, string column, int maximumLength)
        {
            if (string.IsNullOrWhiteSpace(value))
            {
                throw new InvalidOperationException($"nntpsharedconfig.{column} is required and cannot be empty.");
            }

            if (value.Length > maximumLength)
            {
                throw new InvalidOperationException($"nntpsharedconfig.{column} exceeds {maximumLength} characters.");
            }

            return value;
        }

        /// <summary>Rejects a blank credential and stores the trimmed value.</summary>
        /// <param name="value">Column value. Null and white space are rejected.</param>
        /// <param name="column">Unqualified column name used in the exception. The value is never included.</param>
        /// <param name="maximumLength">Schema maximum length of the trimmed value, inclusive.</param>
        /// <returns>The trimmed value.</returns>
        private static string RequireTrimmedCredential(string? value, string column, int maximumLength)
        {
            if (string.IsNullOrWhiteSpace(value))
            {
                throw new InvalidOperationException($"nntpsharedconfig.{column} is required and cannot be empty.");
            }

            var trimmed = value.Trim();
            if (trimmed.Length > maximumLength)
            {
                throw new InvalidOperationException($"nntpsharedconfig.{column} exceeds {maximumLength} characters.");
            }

            return trimmed;
        }
    }
}
