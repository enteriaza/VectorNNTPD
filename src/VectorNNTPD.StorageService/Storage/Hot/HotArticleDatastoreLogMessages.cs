namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>Source-generated hot datastore logs (no message-IDs or article payloads).</summary>
    internal static partial class HotArticleDatastoreLogMessages
    {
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

        [LoggerMessage(
            EventId = 7405,
            Level = LogLevel.Information,
            Message = "Hot segment datastore ready")]
        internal static partial void Ready(ILogger logger);

        [LoggerMessage(
            EventId = 7406,
            Level = LogLevel.Error,
            Message = "Hot segment datastore startup failed (error={Error})")]
        internal static partial void StartupFailed(ILogger logger, string Error);

        [LoggerMessage(
            EventId = 7407,
            Level = LogLevel.Information,
            Message = "Hot article published (bytes={ByteCount} status={Status})")]
        internal static partial void ArticlePublished(ILogger logger, long ByteCount, string Status);
    }
}
