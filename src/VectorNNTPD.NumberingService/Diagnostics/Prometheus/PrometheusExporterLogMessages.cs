namespace VectorNNTPD.NumberingService.Diagnostics.Prometheus
{
    /// <summary>Source-generated logs for the NumberingService Prometheus push exporter.</summary>
    internal static partial class PrometheusExporterLogMessages
    {
        /// <summary>Export disabled because MySQL has no usable prometheusurl.</summary>
        [LoggerMessage(
            EventId = 4300,
            Level = LogLevel.Information,
            Message = "Numbering Prometheus metrics export disabled reason={Reason}")]
        internal static partial void ExportDisabled(ILogger logger, string Reason);

        /// <summary>Export enabled against a redacted destination.</summary>
        [LoggerMessage(
            EventId = 4301,
            Level = LogLevel.Information,
            Message = "Numbering Prometheus metrics export enabled destination={Destination} job={Job} instance={Instance} intervalMs={IntervalMs}")]
        internal static partial void ExportEnabled(
            ILogger logger,
            string Destination,
            string Job,
            string Instance,
            int IntervalMs);

        /// <summary>Push delivery failed; numbering continues.</summary>
        [LoggerMessage(
            EventId = 4302,
            Level = LogLevel.Warning,
            Message = "Numbering Prometheus metrics push failed destination={Destination} errorType={ErrorType}")]
        internal static partial void PushFailed(ILogger logger, string Destination, string ErrorType);

        /// <summary>Exporter stopped.</summary>
        [LoggerMessage(
            EventId = 4303,
            Level = LogLevel.Information,
            Message = "Numbering Prometheus metrics export stopped")]
        internal static partial void ExportStopped(ILogger logger);
    }
}
