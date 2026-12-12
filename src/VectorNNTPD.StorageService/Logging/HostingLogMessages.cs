namespace VectorNNTPD.StorageService.Logging
{
    /// <summary>
    /// Source-generated structured log messages for Generic Host integration events.
    /// </summary>
    internal static partial class HostingLogMessages
    {
        /// <summary>Information: host is starting the StorageServer application.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ApplicationName">Host application name.</param>
        [LoggerMessage(
            EventId = 1200,
            Level = LogLevel.Information,
            Message = "Host starting application {ApplicationName}")]
        public static partial void HostStartingApplication(ILogger logger, string ApplicationName);

        /// <summary>Information: Common application lifecycle reached Running.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ElapsedMs">Milliseconds from host start to Running.</param>
        [LoggerMessage(
            EventId = 1201,
            Level = LogLevel.Information,
            Message = "Application entered Running state after {ElapsedMs} ms. Host startup continuing")]
        public static partial void ApplicationEnteredRunning(ILogger logger, long ElapsedMs);

        /// <summary>Information: hosted service execution canceled because the host is shutting down.</summary>
        /// <param name="logger">Hosting logger.</param>
        [LoggerMessage(
            EventId = 1202,
            Level = LogLevel.Information,
            Message = "Hosted service execution canceled due to host shutdown")]
        public static partial void HostedServiceExecutionCanceled(ILogger logger);

        /// <summary>Critical: an application service terminated unexpectedly while the host was running.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="exception">Unexpected termination fault.</param>
        [LoggerMessage(
            EventId = 1203,
            Level = LogLevel.Critical,
            Message = "Background hosted service observed unexpected application-service termination")]
        public static partial void UnexpectedApplicationServiceTermination(ILogger logger, Exception exception);

        /// <summary>Information: host is stopping the StorageServer application.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ApplicationName">Host application name.</param>
        [LoggerMessage(
            EventId = 1204,
            Level = LogLevel.Information,
            Message = "Host stopping application {ApplicationName}")]
        public static partial void HostStoppingApplication(ILogger logger, string ApplicationName);

        /// <summary>Information: application shutdown was requested exactly once.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ApplicationName">Host application name.</param>
        [LoggerMessage(
            EventId = 1205,
            Level = LogLevel.Information,
            Message = "Application shutdown requested exactly once for {ApplicationName}")]
        public static partial void ShutdownRequestedOnce(ILogger logger, string ApplicationName);

        /// <summary>Warning: unexpected termination observed while the stop-on-unexpected option is disabled.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="Option">Disabled option name.</param>
        [LoggerMessage(
            EventId = 1206,
            Level = LogLevel.Warning,
            Message = "Unexpected service termination observed, but {Option} is disabled")]
        public static partial void UnexpectedTerminationOptionDisabled(ILogger logger, string Option);

        /// <summary>Critical: requesting host stop after unexpected application-service termination.</summary>
        /// <param name="logger">Hosting logger.</param>
        [LoggerMessage(
            EventId = 1207,
            Level = LogLevel.Critical,
            Message = "Requesting host stop due to unexpected application-service termination")]
        public static partial void RequestingHostStop(ILogger logger);

        /// <summary>Error: application shutdown completed with failure.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="exception">Shutdown failure.</param>
        [LoggerMessage(
            EventId = 1208,
            Level = LogLevel.Error,
            Message = "Application shutdown completed with failure")]
        public static partial void ShutdownCompletedWithFailure(ILogger logger, Exception exception);

        /// <summary>Information: Serilog host logging initialized after bootstrap handoff.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="Application">Application name.</param>
        /// <param name="Provider">Logging provider name.</param>
        /// <param name="Category">Logger category.</param>
        /// <param name="Environment">Hosting environment name.</param>
        /// <param name="ContentRoot">Content root path.</param>
        [LoggerMessage(
            EventId = 1209,
            Level = LogLevel.Information,
            Message = "Application logging initialized Application={Application} Provider={Provider} Category={Category} Environment={Environment} ContentRoot={ContentRoot}")]
        public static partial void LoggingInitialized(
            ILogger logger,
            string Application,
            string Provider,
            string Category,
            string Environment,
            string ContentRoot);

        /// <summary>Debug: StorageServer bind-address tokens and resolved IPv4/IPv6 lists.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="Tokens">Configured bind-address tokens.</param>
        /// <param name="IPv4">Resolved IPv4 addresses.</param>
        /// <param name="IPv6">Resolved IPv6 addresses.</param>
        [LoggerMessage(
            EventId = 1210,
            Level = LogLevel.Debug,
            Message = "StorageServer bind addresses configured Tokens={Tokens} IPv4={IPv4} IPv6={IPv6}")]
        public static partial void BindAddressesConfigured(ILogger logger, string Tokens, string IPv4, string IPv6);

        /// <summary>Debug: planned TLS listener endpoints after address planning.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="Endpoints">Planned endpoint list text.</param>
        [LoggerMessage(
            EventId = 1211,
            Level = LogLevel.Debug,
            Message = "StorageServer TLS listener endpoints planned Endpoints={Endpoints}")]
        public static partial void TlsListenerEndpointsPlanned(ILogger logger, string Endpoints);

        /// <summary>Debug: Cloudflare DNS A/AAAA addresses resolved for publication.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="IPv4">Resolved A records text.</param>
        /// <param name="IPv6">Resolved AAAA records text.</param>
        [LoggerMessage(
            EventId = 1212,
            Level = LogLevel.Debug,
            Message = "StorageServer Cloudflare DNS addresses A={IPv4} AAAA={IPv6}")]
        public static partial void CloudflareDnsAddressesResolved(ILogger logger, string IPv4, string IPv6);
    }
}
