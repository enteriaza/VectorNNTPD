namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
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

        /// <summary>Push delivery failed; retrieval continues. The exception carries stack and inners.</summary>
        [LoggerMessage(
            EventId = 9602,
            Level = LogLevel.Warning,
            Message = "Prometheus metrics push failed destination={Destination} errorType={ErrorType} httpRequestError={HttpRequestError} statusCode={StatusCode} innerType={InnerType} innerMessage={InnerMessage} failureKind={FailureKind} elapsedMs={ElapsedMs} cancellationRequested={CancellationRequested} responseReceived={ResponseReceived}")]
        public static partial void PushFailed(
            ILogger logger,
            Exception exception,
            string destination,
            string errorType,
            string httpRequestError,
            string statusCode,
            string innerType,
            string innerMessage,
            string failureKind,
            double elapsedMs,
            bool cancellationRequested,
            bool responseReceived);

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

        /// <summary>Exporter initialisation failed without stopping BackFiller.</summary>
        [LoggerMessage(
            EventId = 9606,
            Level = LogLevel.Warning,
            Message = "Prometheus metrics exporter initialisation failed errorType={ErrorType}; BackFiller continues without export")]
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

        /// <summary>ICMP probe hosted service has started.</summary>
        [LoggerMessage(
            EventId = 9611,
            Level = LogLevel.Information,
            Message = "BackFiller ICMP probe started intervalSeconds={IntervalSeconds} timeoutMs={TimeoutMs} echoes={EchoCount}")]
        public static partial void IcmpProbeStarted(ILogger logger, int intervalSeconds, int timeoutMs, int echoCount);

        /// <summary>One ICMP probe failed; metrics record probe_success=0.</summary>
        [LoggerMessage(
            EventId = 9612,
            Level = LogLevel.Debug,
            Message = "BackFiller ICMP probe failed backbone={Backbone} host={Host} address={Address} errorType={ErrorType}")]
        public static partial void IcmpProbeFailed(
            ILogger logger,
            string backbone,
            string host,
            string address,
            string errorType);

        /// <summary>One ICMP burst finished; includes the resolved address that was pinged.</summary>
        [LoggerMessage(
            EventId = 9613,
            Level = LogLevel.Information,
            Message = "BackFiller ICMP probe result backbone={Backbone} host={Host} address={Address} family={Family} successes={Successes}/{Echoes} rttMs={RttMilliseconds}")]
        public static partial void IcmpProbeResult(
            ILogger logger,
            string backbone,
            string host,
            string address,
            string family,
            int successes,
            int echoes,
            double rttMilliseconds);

        /// <summary>Resolved ICMP target address changed for a backbone.</summary>
        [LoggerMessage(
            EventId = 9614,
            Level = LogLevel.Information,
            Message = "BackFiller ICMP probe target changed backbone={Backbone} host={Host} previous={PreviousAddress} current={CurrentAddress}")]
        public static partial void IcmpProbeTargetChanged(
            ILogger logger,
            string backbone,
            string host,
            string previousAddress,
            string currentAddress);

        /// <summary>Resolved ICMP target looks local or fake-IP; RTT may not reflect the provider edge.</summary>
        [LoggerMessage(
            EventId = 9615,
            Level = LogLevel.Warning,
            Message = "BackFiller ICMP probe resolved a suspicious address backbone={Backbone} host={Host} address={Address}")]
        public static partial void IcmpProbeSuspiciousAddress(
            ILogger logger,
            string backbone,
            string host,
            string address);
    }
}
