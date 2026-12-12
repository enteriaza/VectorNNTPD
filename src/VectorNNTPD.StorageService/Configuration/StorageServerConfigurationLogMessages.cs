namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>Source-generated StorageService configuration bootstrap log messages.</summary>
    internal static partial class StorageServerConfigurationLogMessages
    {
        /// <summary>
        /// Information: records host environment, content root, environment JSON file name/presence,
        /// and registered JSON configuration source paths after bootstrap.
        /// </summary>
        /// <param name="logger">Logger that emits the event when Information is enabled.</param>
        /// <param name="Environment">Hosting environment name (<c>Development</c>, <c>Production</c>, …).</param>
        /// <param name="ContentRoot">Host content-root path used to resolve JSON files.</param>
        /// <param name="EnvironmentJsonFile">Environment-specific JSON file name expected under the content root.</param>
        /// <param name="EnvironmentJsonPresent"><see langword="true"/> when that environment JSON file exists on disk.</param>
        /// <param name="JsonSources">Comma-separated registered JSON configuration file paths.</param>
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

        /// <summary>
        /// Information: records the effective <c>StorageSpool</c> hot directory, logical max bytes,
        /// JBOD entry count, and whether the environment JSON overlay was present.
        /// </summary>
        /// <param name="logger">Logger that emits the event when Information is enabled.</param>
        /// <param name="Environment">Hosting environment name.</param>
        /// <param name="HotDirectory">Bound hot-spool directory path (may be empty when unbound).</param>
        /// <param name="HotMaxBytes">Bound hot-spool logical retention target in bytes.</param>
        /// <param name="JbodCount">Number of bound JBOD path entries.</param>
        /// <param name="EnvironmentJsonPresent"><see langword="true"/> when the environment JSON file exists.</param>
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

        /// <summary>
        /// Information: records one effective JBOD root path by configuration index.
        /// </summary>
        /// <param name="logger">Logger that emits the event when Information is enabled.</param>
        /// <param name="Index">Zero-based index in <c>StorageServer:StorageSpool:ROCache</c>.</param>
        /// <param name="Path">Bound JBOD root path for that index (trimmed; empty when missing).</param>
        [LoggerMessage(
            EventId = 2962,
            Level = LogLevel.Information,
            Message = "StorageSpool effective JBOD path (index={Index} path={Path})")]
        public static partial void BootstrapJbodPath(ILogger logger, int Index, string Path);
    }
}
