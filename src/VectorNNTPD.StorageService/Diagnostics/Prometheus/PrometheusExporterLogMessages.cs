namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>Source-generated logs for the Prometheus push exporter lifecycle.</summary>
    internal static partial class PrometheusExporterLogMessages
    {
        /// <summary>Export disabled because MySQL has no usable prometheusurl.</summary>
        [LoggerMessage(
            EventId = 9600,
            Level = LogLevel.Information,
            Message = "Prometheus metrics export disabled reason={Reason}")]
        public static partial void ExportDisabled(ILogger logger, string reason);

        /// <summary>Export enabled against a redacted destination.</summary>
        [LoggerMessage(
            EventId = 9601,
            Level = LogLevel.Information,
            Message = "Prometheus metrics export enabled destination={Destination} job={Job} instance={Instance} intervalMs={IntervalMs}")]
        public static partial void ExportEnabled(
            ILogger logger,
            string destination,
            string job,
            string instance,
            int intervalMs);

        /// <summary>Push delivery failed; Storage continues.</summary>
        [LoggerMessage(
            EventId = 9602,
            Level = LogLevel.Warning,
            Message = "Prometheus metrics push failed destination={Destination} errorType={ErrorType}")]
        public static partial void PushFailed(ILogger logger, string destination, string errorType);

        /// <summary>First successful push after export was enabled (or after prior failures).</summary>
        [LoggerMessage(
            EventId = 9603,
            Level = LogLevel.Information,
            Message = "Prometheus metrics push succeeded destination={Destination} job={Job} instance={Instance}")]
        public static partial void PushSucceeded(
            ILogger logger,
            string destination,
            string job,
            string instance);

        /// <summary>Push recovered after prior failures.</summary>
        [LoggerMessage(
            EventId = 9607,
            Level = LogLevel.Information,
            Message = "Prometheus metrics push recovered destination={Destination}")]
        public static partial void PushRecovered(ILogger logger, string destination);

        /// <summary>Destination URL changed; exporter reconfigured.</summary>
        [LoggerMessage(
            EventId = 9604,
            Level = LogLevel.Information,
            Message = "Prometheus metrics export reconfigured previous={Previous} next={Next}")]
        public static partial void ExportReconfigured(ILogger logger, string previous, string next);

        /// <summary>Exporter stopped.</summary>
        [LoggerMessage(
            EventId = 9605,
            Level = LogLevel.Information,
            Message = "Prometheus metrics export stopped")]
        public static partial void ExportStopped(ILogger logger);

        /// <summary>Exporter initialisation failed without stopping StorageService.</summary>
        [LoggerMessage(
            EventId = 9606,
            Level = LogLevel.Warning,
            Message = "Prometheus metrics exporter initialisation failed errorType={ErrorType}; StorageService continues without export")]
        public static partial void InitFailed(ILogger logger, string errorType);

        /// <summary>Graceful shutdown deleted this job/instance grouping from Pushgateway.</summary>
        [LoggerMessage(
            EventId = 9608,
            Level = LogLevel.Information,
            Message = "Prometheus Pushgateway grouping deleted destination={Destination} job={Job} instance={Instance}")]
        public static partial void GroupingDeleted(
            ILogger logger,
            string destination,
            string job,
            string instance);

        /// <summary>Graceful grouping DELETE failed; shutdown continues (stale heartbeat covers crashes).</summary>
        [LoggerMessage(
            EventId = 9609,
            Level = LogLevel.Warning,
            Message = "Prometheus Pushgateway grouping delete failed destination={Destination} job={Job} instance={Instance} errorType={ErrorType}")]
        public static partial void GroupingDeleteFailed(
            ILogger logger,
            string destination,
            string job,
            string instance,
            string errorType);
    }
}
