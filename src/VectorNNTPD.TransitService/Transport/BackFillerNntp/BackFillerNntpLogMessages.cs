namespace VectorNNTPD.TransitService.Transport.BackFillerNntp
{
    /// <summary>
    /// Source-generated BackFiller NNTP cache client log messages. Connection lifecycle only; never article payload.
    /// </summary>
    internal static partial class BackFillerNntpLogMessages
    {
        [LoggerMessage(
            EventId = 2850,
            Level = LogLevel.Debug,
            Message = "BackFiller NNTP connection established to {Host}:{Port} processConnections={ProcessConnections}.")]
        public static partial void Established(ILogger logger, string Host, int Port, int ProcessConnections);

        [LoggerMessage(
            EventId = 2851,
            Level = LogLevel.Debug,
            Message = "BackFiller NNTP connection to {Host}:{Port} failed to establish: {Reason}.")]
        public static partial void EstablishFailed(ILogger logger, string Host, int Port, string Reason);

        [LoggerMessage(
            EventId = 2852,
            Level = LogLevel.Debug,
            Message = "BackFiller NNTP connection to {Host}:{Port} retired after {CompletedTransactions} transactions: {Reason}.")]
        public static partial void Retired(ILogger logger, string Host, int Port, string Reason, int CompletedTransactions);

        [LoggerMessage(
            EventId = 2853,
            Level = LogLevel.Debug,
            Message = "BackFiller NNTP endpoint {Host}:{Port} saturated pending={Pending}.")]
        public static partial void EndpointSaturated(ILogger logger, string Host, int Port, int Pending);

        [LoggerMessage(
            EventId = 2854,
            Level = LogLevel.Debug,
            Message = "BackFiller NNTP process connection limit reached for {Host}:{Port} processConnections={ProcessConnections}.")]
        public static partial void ProcessSaturated(ILogger logger, string Host, int Port, int ProcessConnections);

        [LoggerMessage(
            EventId = 2855,
            Level = LogLevel.Warning,
            Message = "BackFiller NNTP client stop deadline elapsed with {Admitted} retrievals still admitted.")]
        public static partial void StopDrainAbandoned(ILogger logger, int Admitted);

        [LoggerMessage(
            EventId = 2856,
            Level = LogLevel.Information,
            Message = "BackFiller NNTP client stopped established={Established} reused={Reused} retired={Retired} establishFailures={EstablishFailures} saturated={Saturated}.")]
        public static partial void Stopped(
            ILogger logger,
            long Established,
            long Reused,
            long Retired,
            long EstablishFailures,
            long Saturated);

        [LoggerMessage(
            EventId = 2857,
            Level = LogLevel.Debug,
            Message = "BackFiller NNTP reused connection to {Host}:{Port} was stale; retrying once on a new connection.")]
        public static partial void StaleConnectionRetry(ILogger logger, string Host, int Port);
    }
}
