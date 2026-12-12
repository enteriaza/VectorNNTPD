namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Source-generated <c>cache.broadcast</c> fleet consumer log messages.
    /// Never logs credentials or article payloads. Emission is subject to logger filtering.
    /// </summary>
    /// <remarks>
    /// Some members historically named a dedicated fleet consumer session; StorageService now
    /// consumes broadcast on the shared exclusive <c>cache.{fqdn}</c> queue. Message templates are
    /// preserved for operational continuity.
    /// </remarks>
    internal static partial class StorageCacheBroadcastLogMessages
    {
        /// <summary>Logs event 2980 (information): fleet broadcast consume path is ready.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive shared cache queue name.</param>
        /// <param name="Generation">RabbitMQ connection generation.</param>
        [LoggerMessage(
            EventId = 2980,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet consumer ready (queue={Queue} generation={Generation})")]
        public static partial void Ready(ILogger logger, string Queue, long Generation);

        /// <summary>Logs event 2981 (information): broadcast consume session was replaced.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive shared cache queue name.</param>
        /// <param name="Generation">New RabbitMQ connection generation.</param>
        [LoggerMessage(
            EventId = 2981,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet consumer session replaced (queue={Queue} generation={Generation})")]
        public static partial void SessionReplaced(ILogger logger, string Queue, long Generation);

        /// <summary>Logs event 2982 (error): broadcast consume session attach failed.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Attach failure exception.</param>
        /// <param name="Generation">Connection generation that failed attach.</param>
        [LoggerMessage(
            EventId = 2982,
            Level = LogLevel.Error,
            Message = "Storage cache.broadcast fleet consumer session attach failed (generation={Generation})")]
        public static partial void SessionAttachFailed(ILogger logger, Exception exception, long Generation);

        /// <summary>Logs event 2983 (error): RabbitMQ connection was not ready for broadcast consume.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        [LoggerMessage(
            EventId = 2983,
            Level = LogLevel.Error,
            Message = "RabbitMQ connection is not ready for Storage cache.broadcast fleet consume")]
        public static partial void ConnectionNotReady(ILogger logger);

        /// <summary>Logs event 2984 (warning): a fleet advertisement payload was rejected and ACK-dropped.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Reason">Non-secret rejection reason.</param>
        [LoggerMessage(
            EventId = 2984,
            Level = LogLevel.Warning,
            Message = "Rejected Storage fleet advertisement payload ({Reason})")]
        public static partial void PayloadRejected(ILogger logger, string Reason);

        /// <summary>
        /// Logs event 2985 (error): broadcast delivery handling failed (typically NACK without requeue).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Handling or NACK failure exception.</param>
        [LoggerMessage(
            EventId = 2985,
            Level = LogLevel.Error,
            Message = "Storage cache.broadcast fleet delivery handling failed")]
        public static partial void DeliveryFailed(ILogger logger, Exception exception);

        /// <summary>Logs event 2986 (information): broadcast fleet consumer stopped.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        [LoggerMessage(
            EventId = 2986,
            Level = LogLevel.Information,
            Message = "Storage cache.broadcast fleet consumer stopped")]
        public static partial void Stopped(ILogger logger);

        /// <summary>
        /// Logs event 2987 (information): a peer capacity advertisement changed registry fields.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Fqdn">Peer StorageService FQDN.</param>
        /// <param name="ServerId">Peer numeric server id.</param>
        /// <param name="TotalBytes">Advertised total bytes (Reader contract).</param>
        /// <param name="AvailableBytes">Advertised available bytes (Reader contract).</param>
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

        /// <summary>Logs event 2988 (debug): a self advertisement or self lifecycle announcement was ignored.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Fqdn">Local FQDN that matched the payload.</param>
        [LoggerMessage(
            EventId = 2988,
            Level = LogLevel.Debug,
            Message = "Storage fleet ignored self advertisement (fqdn={Fqdn})")]
        public static partial void SelfAdvertisementIgnored(ILogger logger, string Fqdn);

        /// <summary>Logs event 2989 (information): a fleet queue declare diagnostic (legacy session path).</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Queue name.</param>
        /// <param name="QueueType">Broker queue type.</param>
        /// <param name="ConfiguredHosts">Configured RabbitMQ host count.</param>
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
