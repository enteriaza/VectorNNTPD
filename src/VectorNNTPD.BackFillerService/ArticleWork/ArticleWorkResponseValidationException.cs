namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Thrown when an Article Work reply intent fails deterministic validation before the broker publish.
    /// </summary>
    /// <remarks>
    /// Serialization and reply-coordinate validation failures are not transient. The delivery pipeline settles
    /// them without requeue so classic queues cannot hot-loop NNTP retrieval on the same poison response.
    /// </remarks>
    internal sealed class ArticleWorkResponseValidationException : InvalidOperationException
    {
        /// <summary>Creates a validation failure with a fixed, non-secret reason.</summary>
        /// <param name="message">Operator-facing reason. Must not include credentials or article bodies.</param>
        public ArticleWorkResponseValidationException(string message)
            : base(message)
        {
        }
    }
}
