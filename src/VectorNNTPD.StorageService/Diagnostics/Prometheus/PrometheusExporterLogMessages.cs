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

        /// <summary>Push recovered after prior failures.</summary>
        [LoggerMessage(
            EventId = 9603,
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
    }
}
