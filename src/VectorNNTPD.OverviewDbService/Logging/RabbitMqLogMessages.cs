namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>
    /// Source-generated structured logs for OverviewDB RabbitMQ connection observation.
    /// </summary>
    /// <remarks>
    /// Common <c>RabbitMqService</c> remains the connection owner and logs connect, loss, and reconnect.
    /// These events record OverviewDB supervision of that existing lifecycle.
    /// </remarks>
    internal static partial class OverviewDbRabbitMqLogMessages
    {
        /// <summary>Information: OverviewDB observed a usable RabbitMQ connection after the connection owner started.</summary>
        /// <param name="logger">RabbitMQ observation logger.</param>
        /// <param name="Generation">Current connection generation.</param>
        [LoggerMessage(
            EventId = 1500,
            Level = LogLevel.Information,
            Message = "OverviewDB observed RabbitMQ connection ready Generation={Generation}")]
        public static partial void ConnectionReady(ILogger logger, long Generation);

        /// <summary>Warning: OverviewDB observed a replacement RabbitMQ connection generation.</summary>
        /// <param name="logger">RabbitMQ observation logger.</param>
        /// <param name="Generation">Replacement connection generation.</param>
        [LoggerMessage(
            EventId = 1501,
            Level = LogLevel.Warning,
            Message = "OverviewDB observed RabbitMQ connection replacement Generation={Generation}")]
        public static partial void ConnectionReplaced(ILogger logger, long Generation);

        /// <summary>Information: OverviewDB stopped observing the RabbitMQ connection lifecycle.</summary>
        /// <param name="logger">RabbitMQ observation logger.</param>
        [LoggerMessage(
            EventId = 1502,
            Level = LogLevel.Information,
            Message = "OverviewDB stopped RabbitMQ connection observation")]
        public static partial void ObservationStopped(ILogger logger);

        /// <summary>Error: RabbitMQ connection owner started without a usable connection.</summary>
        /// <param name="logger">RabbitMQ observation logger.</param>
        [LoggerMessage(
            EventId = 1503,
            Level = LogLevel.Error,
            Message = "RabbitMQ connection owner started without a usable connection")]
        public static partial void ConnectionNotReady(ILogger logger);
    }
}
