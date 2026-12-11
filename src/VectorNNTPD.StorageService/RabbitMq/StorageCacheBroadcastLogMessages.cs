namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>Source-generated <c>cache.broadcast</c> fleet consumer log messages.</summary>
    internal static partial class StorageCacheBroadcastLogMessages
    {
        [LoggerMessage(
            EventId = 2980,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet consumer ready (queue={Queue} generation={Generation})")]
        public static partial void Ready(ILogger logger, string Queue, long Generation);

        [LoggerMessage(
            EventId = 2981,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet consumer session replaced (queue={Queue} generation={Generation})")]
        public static partial void SessionReplaced(ILogger logger, string Queue, long Generation);

        [LoggerMessage(
            EventId = 2982,
            Level = LogLevel.Error,
            Message = "Storage cache.broadcast fleet consumer session attach failed (generation={Generation})")]
        public static partial void SessionAttachFailed(ILogger logger, Exception exception, long Generation);

        [LoggerMessage(
            EventId = 2983,
            Level = LogLevel.Error,
            Message = "RabbitMQ connection is not ready for Storage cache.broadcast fleet consume")]
        public static partial void ConnectionNotReady(ILogger logger);

        [LoggerMessage(
            EventId = 2984,
            Level = LogLevel.Warning,
            Message = "Rejected Storage fleet advertisement payload ({Reason})")]
        public static partial void PayloadRejected(ILogger logger, string Reason);

        [LoggerMessage(
            EventId = 2985,
            Level = LogLevel.Error,
            Message = "Storage cache.broadcast fleet delivery handling failed")]
        public static partial void DeliveryFailed(ILogger logger, Exception exception);

        [LoggerMessage(
            EventId = 2986,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet consumer stopped")]
        public static partial void Stopped(ILogger logger);

        [LoggerMessage(
            EventId = 2987,
            Level = LogLevel.Information,
            Message = "Storage fleet peer advertisement applied (fqdn={Fqdn} serverId={ServerId} totalBytes={TotalBytes} availableBytes={AvailableBytes})")]
        public static partial void PeerAdvertisementApplied(
            ILogger logger,
            string Fqdn,
            int ServerId,
            long TotalBytes,
            long AvailableBytes);

        [LoggerMessage(
            EventId = 2988,
            Level = LogLevel.Debug,
            Message = "Storage fleet ignored self advertisement (fqdn={Fqdn})")]
        public static partial void SelfAdvertisementIgnored(ILogger logger, string Fqdn);

        [LoggerMessage(
            EventId = 2989,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet queue declared (queue={Queue} queueType={QueueType} configuredHosts={ConfiguredHosts})")]
        public static partial void QueueDeclared(
            ILogger logger,
            string Queue,
            string QueueType,
            int ConfiguredHosts);
    }
}
