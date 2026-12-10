namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// Bounded <c>status_class</c> labels for <c>backfiller_nntp_article_status_total</c>.
    /// </summary>
    /// <remarks>
    /// Derived from the parsed ARTICLE status code only. Raw response text is never used as a label.
    /// Distinct from <see cref="BackFillerPrometheusOutcomes"/> (Article Work terminal outcomes).
    /// </remarks>
    internal static class BackFillerPrometheusArticleStatusClasses
    {
        /// <summary>ARTICLE 220 — article follows.</summary>
        internal const string Follows = "follows";

        /// <summary>ARTICLE 430 — RFC 3977 no article with that Message-ID.</summary>
        internal const string NotFound = "not_found";

        /// <summary>
        /// Other successfully parsed ARTICLE status codes (including provider 451 processing aborts).
        /// </summary>
        internal const string Other = "other";
    }
}
