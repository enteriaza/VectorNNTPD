namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Source-generated TAKETHIS pipeline logs (no Message-IDs or article payloads).
    /// </summary>
    internal static partial class StorageTakeThisPipelineLogMessages
    {
        /// <summary>
        /// Warning: hot-store publish threw; the pipeline settles the slot as <c>439</c> instead of abandoning it.
        /// </summary>
        /// <param name="logger">Pipeline logger.</param>
        /// <param name="exception">Unexpected publish fault.</param>
        /// <param name="ErrorType">Exception type name recorded as structured property <c>ErrorType</c>.</param>
        [LoggerMessage(
            EventId = 7601,
            Level = LogLevel.Warning,
            Message = "TAKETHIS publish threw; settling 439 (error={ErrorType})")]
        public static partial void PublishThrewSettlingRejected(ILogger logger, Exception exception, string ErrorType);

        /// <summary>
        /// Error: a terminal TAKETHIS status could not be written; the connection is fail-closed.
        /// </summary>
        /// <param name="logger">Pipeline logger.</param>
        /// <param name="exception">Emission fault that triggered fail-close.</param>
        /// <param name="ErrorType">Exception type name recorded as structured property <c>ErrorType</c>.</param>
        [LoggerMessage(
            EventId = 7602,
            Level = LogLevel.Error,
            Message = "TAKETHIS response emission failed; closing connection (error={ErrorType})")]
        public static partial void ResponseEmissionFailedClosingConnection(
            ILogger logger,
            Exception exception,
            string ErrorType);

        /// <summary>
        /// Error: settlement faulted and status emission also failed; the connection is fail-closed.
        /// </summary>
        /// <param name="logger">Pipeline logger.</param>
        /// <param name="exception">Original settlement fault.</param>
        /// <param name="ErrorType">Exception type name recorded as structured property <c>ErrorType</c>.</param>
        [LoggerMessage(
            EventId = 7603,
            Level = LogLevel.Error,
            Message = "TAKETHIS settlement fault; closing connection (error={ErrorType})")]
        public static partial void SettlementFaultClosingConnection(
            ILogger logger,
            Exception exception,
            string ErrorType);
    }
}
