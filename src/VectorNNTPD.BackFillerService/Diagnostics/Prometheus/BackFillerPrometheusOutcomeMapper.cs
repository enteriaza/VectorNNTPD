using VectorNNTPD.BackFillerService.ArticleWork;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>Maps Article Work dispositions onto bounded Prometheus outcome labels.</summary>
    internal static class BackFillerPrometheusOutcomeMapper
    {
        /// <summary>
        /// Maps a terminal pipeline outcome to a Prometheus outcome label.
        /// </summary>
        /// <param name="outcome">Pipeline outcome.</param>
        /// <returns>One of <see cref="BackFillerPrometheusOutcomes"/>.</returns>
        internal static string FromArticleWorkOutcome(ArticleWorkOutcome outcome) =>
            outcome switch
            {
                ArticleWorkOutcome.Success => BackFillerPrometheusOutcomes.Found,
                ArticleWorkOutcome.ArticleNotFound => BackFillerPrometheusOutcomes.NotFound,
                ArticleWorkOutcome.InvalidArticle => BackFillerPrometheusOutcomes.ValidationFailed,
                ArticleWorkOutcome.InvalidRequest => BackFillerPrometheusOutcomes.ValidationFailed,
                ArticleWorkOutcome.Cancelled => BackFillerPrometheusOutcomes.Cancelled,
                ArticleWorkOutcome.ProviderFailure => BackFillerPrometheusOutcomes.Failed,
                ArticleWorkOutcome.UnexpectedFailure => BackFillerPrometheusOutcomes.Failed,
                ArticleWorkOutcome.RetentionRejected => BackFillerPrometheusOutcomes.Failed,
                _ => BackFillerPrometheusOutcomes.Other,
            };
    }
}
