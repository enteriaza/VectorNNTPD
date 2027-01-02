namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>
    /// Source-generated structured logs for OverviewDB RabbitMQ topology declaration.
    /// </summary>
    /// <remarks>
    /// These events record queue declaration against the existing publisher topology.
    /// They never include credentials or article payloads.
    /// </remarks>
    internal static partial class OverviewDbTopologyLogMessages
    {
        /// <summary>Information: OverviewDB is declaring <c>overviewdb.queue</c> on a connection generation.</summary>
        /// <param name="logger">Topology logger.</param>
        /// <param name="Queue">Queue name being declared.</param>
        /// <param name="Generation">Connection generation used for the declaration.</param>
        [LoggerMessage(
            EventId = 1510,
            Level = LogLevel.Information,
            Message = "OverviewDB RabbitMQ topology declaration starting Queue={Queue} Generation={Generation}")]
        public static partial void DeclarationStarting(ILogger logger, string Queue, long Generation);

        /// <summary>Information: <c>overviewdb.queue</c> was declared on a connection generation.</summary>
        /// <param name="logger">Topology logger.</param>
        /// <param name="Queue">Declared queue name.</param>
        /// <param name="Generation">Connection generation that accepted the declaration.</param>
        [LoggerMessage(
            EventId = 1511,
            Level = LogLevel.Information,
            Message = "OverviewDB declared RabbitMQ queue {Queue} Generation={Generation}")]
        public static partial void QueueDeclared(ILogger logger, string Queue, long Generation);

        /// <summary>Error: topology declaration failed. The original exception is preserved.</summary>
        /// <param name="logger">Topology logger.</param>
        /// <param name="exception">Broker or channel failure.</param>
        /// <param name="Queue">Queue name that failed to declare.</param>
        /// <param name="Generation">Connection generation used for the attempt.</param>
        /// <param name="Stage">Declaration stage that failed.</param>
        [LoggerMessage(
            EventId = 1512,
            Level = LogLevel.Error,
            Message = "OverviewDB RabbitMQ topology declaration failed Queue={Queue} Generation={Generation} Stage={Stage}")]
        public static partial void DeclarationFailed(
            ILogger logger,
            Exception exception,
            string Queue,
            long Generation,
            string Stage);

        /// <summary>Warning: a replacement generation requires topology re-declaration.</summary>
        /// <param name="logger">Topology logger.</param>
        /// <param name="Generation">Replacement connection generation.</param>
        [LoggerMessage(
            EventId = 1513,
            Level = LogLevel.Warning,
            Message = "OverviewDB RabbitMQ topology re-declaration required Generation={Generation}")]
        public static partial void ReplacementRequiresRedeclare(ILogger logger, long Generation);

        /// <summary>Information: topology was re-declared on a replacement generation.</summary>
        /// <param name="logger">Topology logger.</param>
        /// <param name="Queue">Declared queue name.</param>
        /// <param name="Generation">Replacement connection generation.</param>
        [LoggerMessage(
            EventId = 1514,
            Level = LogLevel.Information,
            Message = "OverviewDB re-declared RabbitMQ queue {Queue} Generation={Generation}")]
        public static partial void RedeclareSucceeded(ILogger logger, string Queue, long Generation);

        /// <summary>Error: topology re-declaration failed on a replacement generation.</summary>
        /// <param name="logger">Topology logger.</param>
        /// <param name="exception">Broker or channel failure.</param>
        /// <param name="Queue">Queue name that failed to declare.</param>
        /// <param name="Generation">Replacement connection generation.</param>
        [LoggerMessage(
            EventId = 1515,
            Level = LogLevel.Error,
            Message = "OverviewDB RabbitMQ topology re-declaration failed Queue={Queue} Generation={Generation}")]
        public static partial void RedeclareFailed(
            ILogger logger,
            Exception exception,
            string Queue,
            long Generation);

        /// <summary>Error: RabbitMQ connection is not ready for topology declaration.</summary>
        /// <param name="logger">Topology logger.</param>
        [LoggerMessage(
            EventId = 1516,
            Level = LogLevel.Error,
            Message = "RabbitMQ connection is not ready for OverviewDB topology declaration")]
        public static partial void ConnectionNotReady(ILogger logger);

        /// <summary>Information: topology service is stopping and releasing declaration resources.</summary>
        /// <param name="logger">Topology logger.</param>
        [LoggerMessage(
            EventId = 1517,
            Level = LogLevel.Information,
            Message = "OverviewDB RabbitMQ topology service stopping")]
        public static partial void Stopping(ILogger logger);

        /// <summary>Information: topology service stopped and unsubscribed from connection events.</summary>
        /// <param name="logger">Topology logger.</param>
        [LoggerMessage(
            EventId = 1518,
            Level = LogLevel.Information,
            Message = "OverviewDB RabbitMQ topology service stopped")]
        public static partial void Stopped(ILogger logger);
    }
}
