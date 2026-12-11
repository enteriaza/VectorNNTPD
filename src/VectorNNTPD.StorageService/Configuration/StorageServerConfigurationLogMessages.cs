namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>Source-generated StorageService configuration bootstrap log messages.</summary>
    internal static partial class StorageServerConfigurationLogMessages
    {
        [LoggerMessage(
            EventId = 2960,
            Level = LogLevel.Information,
            Message = "StorageService configuration bootstrap (environment={Environment} contentRoot={ContentRoot} environmentJson={EnvironmentJsonFile} environmentJsonPresent={EnvironmentJsonPresent} jsonSources={JsonSources})")]
        public static partial void BootstrapEnvironment(
            ILogger logger,
            string Environment,
            string ContentRoot,
            string EnvironmentJsonFile,
            bool EnvironmentJsonPresent,
            string JsonSources);

        [LoggerMessage(
            EventId = 2961,
            Level = LogLevel.Information,
            Message = "StorageSpool effective configuration (environment={Environment} hot={HotDirectory} hotMaxBytes={HotMaxBytes} jbodCount={JbodCount} environmentJsonPresent={EnvironmentJsonPresent})")]
        public static partial void BootstrapStorageSpool(
            ILogger logger,
            string Environment,
            string HotDirectory,
            long HotMaxBytes,
            int JbodCount,
            bool EnvironmentJsonPresent);

        [LoggerMessage(
            EventId = 2962,
            Level = LogLevel.Information,
            Message = "StorageSpool effective JBOD path (index={Index} path={Path})")]
        public static partial void BootstrapJbodPath(ILogger logger, int Index, string Path);
    }
}
