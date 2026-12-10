namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// Bounded terminal outcome labels for Article Work Prometheus counters.
    /// </summary>
    internal static class BackFillerPrometheusOutcomes
    {
        /// <summary>Successful retrieval retained and replyable as Found.</summary>
        internal const string Found = "found";

        /// <summary>Upstream reported the article missing.</summary>
        internal const string NotFound = "not_found";

        /// <summary>Provider or transport failure that settled as Failed.</summary>
        internal const string Failed = "failed";

        /// <summary>Validation / InvalidArticle terminal outcome.</summary>
        internal const string ValidationFailed = "validation_failed";

        /// <summary>Caller cancellation (requeue path); not a terminal broker ACK outcome.</summary>
        internal const string Cancelled = "cancelled";

        /// <summary>Any other terminal classification.</summary>
        internal const string Other = "other";
    }

    /// <summary>
    /// Bounded error-category labels for NNTP and pipeline failure counters.
    /// </summary>
    internal static class BackFillerPrometheusErrorCategories
    {
        /// <summary>Command or receive deadline expired.</summary>
        internal const string Timeout = "timeout";

        /// <summary>TCP connect or session establishment failure.</summary>
        internal const string Connection = "connection";

        /// <summary>Unexpected NNTP status or framing.</summary>
        internal const string Protocol = "protocol";

        /// <summary>IO / TLS / transport failure after connect.</summary>
        internal const string Transport = "transport";

        /// <summary>Article validation / MaxArticleBytes / separator.</summary>
        internal const string Validation = "validation";

        /// <summary>RabbitMQ publish or settlement failure.</summary>
        internal const string RabbitMq = "rabbitmq";

        /// <summary>Upstream disconnect / EOF.</summary>
        internal const string Disconnect = "disconnect";

        /// <summary>Catch-all bounded category.</summary>
        internal const string Other = "other";
    }
}
