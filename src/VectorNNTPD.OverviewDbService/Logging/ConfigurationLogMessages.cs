namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>Source-generated configuration bootstrap diagnostics. No secrets are logged.</summary>
    internal static partial class ConfigurationLogMessages
    {
        /// <summary>Information: environment, content root, and JSON sources used at startup.</summary>
        [LoggerMessage(
            EventId = 1300,
            Level = LogLevel.Information,
            Message = "OverviewDB configuration bootstrap Environment={Environment} ContentRoot={ContentRoot} EnvironmentFile={EnvironmentFile} EnvironmentFilePresent={EnvironmentFilePresent} JsonFiles={JsonFiles}")]
        public static partial void BootstrapEnvironment(
            ILogger logger,
            string Environment,
            string ContentRoot,
            string EnvironmentFile,
            bool EnvironmentFilePresent,
            string JsonFiles);

        /// <summary>Information: effective store settings after bind. Paths are not secrets.</summary>
        [LoggerMessage(
            EventId = 1301,
            Level = LogLevel.Information,
            Message = "OverviewDB effective store configuration DataDirectory={DataDirectory} CommitIntervalMs={CommitIntervalMs} MaxPendingRecords={MaxPendingRecords} MaxPendingBatches={MaxPendingBatches} MaxPendingBytes={MaxPendingBytes} MaxSegmentBytes={MaxSegmentBytes}")]
        public static partial void BootstrapStore(
            ILogger logger,
            string DataDirectory,
            int CommitIntervalMs,
            int MaxPendingRecords,
            int MaxPendingBatches,
            int MaxPendingBytes,
            long MaxSegmentBytes);

        /// <summary>Information: NntpDB presence. Numbered membership consume requires RabbitMQ. The connection string is not logged.</summary>
        [LoggerMessage(
            EventId = 1302,
            Level = LogLevel.Information,
            Message = "OverviewDB shared dependencies NntpDbConfigured={NntpDbConfigured} MembershipRequiresRabbitMq=true")]
        public static partial void BootstrapSharedDependencies(ILogger logger, bool NntpDbConfigured);
    }
}
