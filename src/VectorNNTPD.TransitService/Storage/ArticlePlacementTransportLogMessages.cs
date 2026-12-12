using Microsoft.Extensions.Logging;

namespace VectorNNTPD.TransitService.Storage
{
    /// <summary>Source-generated logs for the long-lived placement connection. Not per DATA frame.</summary>
    internal static partial class ArticlePlacementTransportLogMessages
    {
        [LoggerMessage(
            EventId = 2640,
            Level = LogLevel.Information,
            Message = "Placement connection established fqdn={Fqdn} ListenerPort={ListenerPort} outstandingLimit={OutstandingLimit}")]
        public static partial void Established(ILogger logger, string Fqdn, int ListenerPort, int OutstandingLimit);

        [LoggerMessage(
            EventId = 2641,
            Level = LogLevel.Debug,
            Message = "Placement connection reused fqdn={Fqdn} ListenerPort={ListenerPort} activeTransfers={ActiveTransfers}")]
        public static partial void Reused(ILogger logger, string Fqdn, int ListenerPort, int ActiveTransfers);

        [LoggerMessage(
            EventId = 2642,
            Level = LogLevel.Warning,
            Message = "Placement reconnect deferred fqdn={Fqdn} ListenerPort={ListenerPort} backoffMs={BackoffMs} failure={Failure}")]
        public static partial void ReconnectDeferred(ILogger logger, string Fqdn, int ListenerPort, long BackoffMs, string Failure);

        [LoggerMessage(
            EventId = 2643,
            Level = LogLevel.Warning,
            Message = "Placement connection failed fqdn={Fqdn} ListenerPort={ListenerPort} failure={Failure}")]
        public static partial void ConnectionFailed(ILogger logger, string Fqdn, int ListenerPort, string Failure);

        [LoggerMessage(
            EventId = 2644,
            Level = LogLevel.Information,
            Message = "Placement connection closed fqdn={Fqdn} ListenerPort={ListenerPort} outstanding={Outstanding}")]
        public static partial void Closed(ILogger logger, string Fqdn, int ListenerPort, int Outstanding);

        [LoggerMessage(
            EventId = 2645,
            Level = LogLevel.Debug,
            Message = "Placement TAKETHIS completed fqdn={Fqdn} ListenerPort={ListenerPort} outcome={Outcome}")]
        public static partial void StoreCompleted(ILogger logger, string Fqdn, int ListenerPort, string Outcome);

        [LoggerMessage(
            EventId = 2646,
            Level = LogLevel.Warning,
            Message = "Placement TAKETHIS rejected fqdn={Fqdn} ListenerPort={ListenerPort} outcome={Outcome} failure={Failure}")]
        public static partial void StoreRejected(ILogger logger, string Fqdn, int ListenerPort, string Outcome, string? Failure);

        [LoggerMessage(
            EventId = 2647,
            Level = LogLevel.Warning,
            Message = "Placement TAKETHIS acknowledgement not observed fqdn={Fqdn} ListenerPort={ListenerPort}")]
        public static partial void StoreAmbiguous(ILogger logger, string Fqdn, int ListenerPort);

        [LoggerMessage(
            EventId = 2648,
            Level = LogLevel.Information,
            Message = "Placement transport shutdown outstanding={Outstanding}")]
        public static partial void Shutdown(ILogger logger, int Outstanding);
    }
}
