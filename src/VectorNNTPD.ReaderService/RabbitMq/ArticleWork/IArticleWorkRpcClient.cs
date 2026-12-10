namespace VectorNNTPD.ReaderService.RabbitMq.ArticleWork
{
    /// <summary>
    /// Reusable article-work RPC entry point for ARTICLE, HEAD, BODY, and STAT message-id lookups.
    /// </summary>
    /// <remarks>
    /// This boundary converts command-line Message-ID bytes into the JSON application payload.
    /// It does not retrieve article bytes or write NNTP success responses.
    /// </remarks>
    public interface IArticleWorkRpcClient
    {
        /// <summary>
        /// Runs the sequential Backfill Scheduler: selects one eligible backbone at a time
        /// (weighted by active consumer count), publishes one ArticleWork request per attempt,
        /// and returns on Success or a terminal not-found classification.
        /// </summary>
        /// <param name="messageId">Command-line Message-ID bytes, including angle brackets.</param>
        /// <param name="cancellationToken">
        /// The only bound on the wait. The caller supplies its time budget here (ARTICLE uses
        /// <see cref="ArticleWorkRetrievalDeadline"/>); the client has no local deadline.
        /// </param>
        /// <returns>The structured RPC result. Never includes article content.</returns>
        /// <exception cref="OperationCanceledException">
        /// <paramref name="cancellationToken"/> was cancelled, or the RPC service stopped, before a
        /// terminal outcome. Not mapped to not-found here.
        /// </exception>
        Task<ArticleWorkRpcResult> LookupByMessageIdAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken);
    }
}
