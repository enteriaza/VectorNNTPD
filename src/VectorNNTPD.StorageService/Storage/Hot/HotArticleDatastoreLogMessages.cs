namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>Source-generated hot datastore logs (no message-IDs or article payloads).</summary>
    internal static partial class HotArticleDatastoreLogMessages
    {
        /// <summary>
        /// Information (EventId 7400): filesystem capacity observed for the hot path at startup.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="HotPath">Resolved hot directory path.</param>
        /// <param name="VolumeKey">Filesystem volume key from the capacity probe.</param>
        /// <param name="FilesystemTotalBytes">Probed filesystem total bytes.</param>
        /// <param name="FilesystemAvailableBytes">Probed filesystem available bytes.</param>
        /// <param name="RetentionMaxBytes">Configured logical hot retention ceiling.</param>
        [LoggerMessage(
            EventId = 7400,
            Level = LogLevel.Information,
            Message = "Hot segment datastore capacity (path={HotPath} volumeKey={VolumeKey} fsTotal={FilesystemTotalBytes} fsAvailable={FilesystemAvailableBytes} retentionMaxBytes={RetentionMaxBytes})")]
        internal static partial void CapacityObserved(
            ILogger logger,
            string HotPath,
            string VolumeKey,
            long FilesystemTotalBytes,
            long FilesystemAvailableBytes,
            long RetentionMaxBytes);

        /// <summary>
        /// Information (EventId 7405): hot segment datastore finished open and is ready for I/O.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        [LoggerMessage(
            EventId = 7405,
            Level = LogLevel.Information,
            Message = "Hot segment datastore ready")]
        internal static partial void Ready(ILogger logger);

        /// <summary>
        /// Error (EventId 7406): hot datastore startup failed; host startup fails closed.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="Error">Non-secret failure summary.</param>
        [LoggerMessage(
            EventId = 7406,
            Level = LogLevel.Error,
            Message = "Hot segment datastore startup failed (error={Error})")]
        internal static partial void StartupFailed(ILogger logger, string Error);

        /// <summary>
        /// Information (EventId 7407): article publish completed (status only; no Message-ID or payload).
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="ByteCount">Published or observed article byte length.</param>
        /// <param name="Status">Publish status name.</param>
        [LoggerMessage(
            EventId = 7407,
            Level = LogLevel.Information,
            Message = "Hot article published (bytes={ByteCount} status={Status})")]
        internal static partial void ArticlePublished(ILogger logger, long ByteCount, string Status);
    }
}
