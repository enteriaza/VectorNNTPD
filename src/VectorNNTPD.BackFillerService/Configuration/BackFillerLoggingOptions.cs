using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.BackFillerService.Configuration
{
    /// <summary>
    /// BackFiller bindable logging options. Behaviour is defined by Common <see cref="HostLoggingOptions"/>.
    /// </summary>
    internal sealed class BackFillerLoggingOptions : HostLoggingOptions
    {
        /// <inheritdoc cref="HostLoggingOptions.SectionName"/>
        internal new const string SectionName = HostLoggingOptions.SectionName;

        /// <inheritdoc cref="HostLoggingOptions.DefaultLogLevel"/>
        internal new const string DefaultLogLevel = HostLoggingOptions.DefaultLogLevel;

        /// <inheritdoc cref="HostLoggingOptions.DefaultLogRetentionDays"/>
        internal new const int DefaultLogRetentionDays = HostLoggingOptions.DefaultLogRetentionDays;

        /// <inheritdoc cref="HostLoggingOptions.MinimumLogRetentionDays"/>
        internal new const int MinimumLogRetentionDays = HostLoggingOptions.MinimumLogRetentionDays;

        /// <inheritdoc cref="HostLoggingOptions.MaximumLogRetentionDays"/>
        internal new const int MaximumLogRetentionDays = HostLoggingOptions.MaximumLogRetentionDays;
    }

    /// <summary>
    /// BackFiller file logging target. Behaviour is defined by Common <see cref="HostFileLoggingTargetOptions"/>.
    /// </summary>
    internal sealed class BackFillerFileLoggingTargetOptions : HostFileLoggingTargetOptions
    {
        /// <inheritdoc cref="HostFileLoggingTargetOptions.DefaultLogDir"/>
        internal new const string DefaultLogDir = HostFileLoggingTargetOptions.DefaultLogDir;
    }

    /// <summary>
    /// BackFiller RabbitMQ logging target. Behaviour is defined by Common <see cref="HostRabbitMqLoggingTargetOptions"/>.
    /// </summary>
    internal sealed class BackFillerRabbitMqLoggingTargetOptions : HostRabbitMqLoggingTargetOptions
    {
    }

    /// <summary>
    /// BackFiller syslog logging target. Behaviour is defined by Common <see cref="HostSyslogLoggingTargetOptions"/>.
    /// </summary>
    internal sealed class BackFillerSyslogLoggingTargetOptions : HostSyslogLoggingTargetOptions
    {
        /// <inheritdoc cref="HostSyslogLoggingTargetOptions.UdpProtocol"/>
        internal new const string UdpProtocol = HostSyslogLoggingTargetOptions.UdpProtocol;

        /// <inheritdoc cref="HostSyslogLoggingTargetOptions.TcpProtocol"/>
        internal new const string TcpProtocol = HostSyslogLoggingTargetOptions.TcpProtocol;
    }
}
