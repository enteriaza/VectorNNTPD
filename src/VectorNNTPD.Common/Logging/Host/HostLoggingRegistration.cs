using System.Globalization;

namespace VectorNNTPD.Common.Logging
{
    /// <summary>
    /// Identifies which host configuration section and application namespace the shared logging engine binds.
    /// </summary>
    /// <param name="ConfigurationSectionPath">
    /// Absolute configuration path of the logging section (for example <c>BackFiller:Logging</c>
    /// or <c>StorageServer:Logging</c>).
    /// </param>
    /// <param name="ApplicationNamespace">
    /// Host root namespace used for Serilog <c>MinimumLevel.Override</c>
    /// (for example <c>VectorNNTPD.BackFillerService</c>).
    /// </param>
    public readonly record struct HostLoggingRegistration(
        string ConfigurationSectionPath,
        string ApplicationNamespace)
    {
        /// <summary>Gets the configuration path used in validation and exception messages.</summary>
        public string PathPrefix
        {
            get
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(ConfigurationSectionPath);
                return ConfigurationSectionPath.Trim();
            }
        }
    }

    /// <summary>Shared validation for <see cref="HostLoggingOptions"/> used by host options validators.</summary>
    public static class HostLoggingValidation
    {
        /// <summary>
        /// Appends logging-section failures for <paramref name="logging"/> using <paramref name="pathPrefix"/> in messages.
        /// </summary>
        /// <param name="logging">Bound logging options. Null children are treated as defaults.</param>
        /// <param name="pathPrefix">Configuration path prefix such as <c>BackFiller:Logging</c>.</param>
        /// <param name="failures">Failure list to append. Not cleared.</param>
        public static void AppendFailures(HostLoggingOptions logging, string pathPrefix, ICollection<string> failures)
        {
            ArgumentNullException.ThrowIfNull(logging);
            ArgumentException.ThrowIfNullOrWhiteSpace(pathPrefix);
            ArgumentNullException.ThrowIfNull(failures);

            var prefix = pathPrefix.Trim();
            if (!HostLogLevelParser.TryParse(logging.LogLevel, out _))
            {
                failures.Add(
                    $"{prefix}:LogLevel must be one of Verbose, Debug, Information, Warning, Error, Fatal.");
            }

            if (logging.LogRetentionDays is < HostLoggingOptions.MinimumLogRetentionDays
                or > HostLoggingOptions.MaximumLogRetentionDays)
            {
                failures.Add(
                    $"{prefix}:LogRetentionDays must be an integer in the range {HostLoggingOptions.MinimumLogRetentionDays.ToString(CultureInfo.InvariantCulture)}\u2013{HostLoggingOptions.MaximumLogRetentionDays.ToString(CultureInfo.InvariantCulture)}.");
            }

            var file = logging.File ?? new HostFileLoggingTargetOptions();
            if (file.Enabled && string.IsNullOrWhiteSpace(file.LogDir))
            {
                failures.Add($"{prefix}:File:LogDir is required when file logging is enabled (old key: DirLogs).");
            }

            var rabbit = logging.RabbitMq ?? new HostRabbitMqLoggingTargetOptions();
            if (rabbit.Enabled)
            {
                if (string.IsNullOrWhiteSpace(rabbit.Exchange))
                {
                    failures.Add($"{prefix}:RabbitMQ:Exchange is required when RabbitMQ logging is enabled.");
                }

                if (string.IsNullOrWhiteSpace(rabbit.RoutingKey))
                {
                    failures.Add($"{prefix}:RabbitMQ:RoutingKey is required when RabbitMQ logging is enabled.");
                }
            }

            var syslog = logging.Syslog ?? new HostSyslogLoggingTargetOptions();
            if (!syslog.Enabled)
            {
                return;
            }

            if (string.IsNullOrWhiteSpace(syslog.Host))
            {
                failures.Add($"{prefix}:Syslog:Host is required when syslog logging is enabled.");
            }

            if (syslog.Port is < 1 or > 65535)
            {
                failures.Add($"{prefix}:Syslog:Port must be an integer in the range 1\u201365535.");
            }

            if (!string.Equals(syslog.Protocol?.Trim(), HostSyslogLoggingTargetOptions.UdpProtocol, StringComparison.OrdinalIgnoreCase)
                && !string.Equals(syslog.Protocol?.Trim(), HostSyslogLoggingTargetOptions.TcpProtocol, StringComparison.OrdinalIgnoreCase))
            {
                failures.Add($"{prefix}:Syslog:Protocol must be Udp or Tcp.");
            }
        }
    }
}
