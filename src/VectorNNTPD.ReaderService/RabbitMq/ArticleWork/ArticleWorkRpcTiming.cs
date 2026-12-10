namespace VectorNNTPD.ReaderService.RabbitMq.ArticleWork
{
    /// <summary>Fixed article-work RPC deadlines. These are not configuration keys.</summary>
    internal static class ArticleWorkRpcTiming
    {
        /// <summary>
        /// Absolute customer wait for one BackFiller retrieval, measured from Article Work initiation through the
        /// BackFiller NNTP fetch. Enforced by <see cref="ArticleWorkRetrievalDeadline"/>, owned by the ARTICLE
        /// command; <see cref="ArticleWorkRpcClient"/> has no independent deadline and waits on the caller's token.
        /// </summary>
        internal static readonly TimeSpan HardRetrievalDeadline = ArticleWorkRetrievalDeadline.HardLimit;
    }
}
