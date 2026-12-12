using VectorNNTPD.Common.Articles;

namespace VectorNNTPD.TransitService.Transport.BackFillerNntp
{
    /// <summary>Outcome class of one BackFiller NNTP cache retrieval.</summary>
    public enum BackFillerNntpFetchKind
    {
        /// <summary>A complete <c>220</c> article was received, materialized as CanonicalV1, and matched the expected identity.</summary>
        Success = 0,

        /// <summary>
        /// The listener answered <c>430</c>, or the received article's Message-ID or ArticleId did not match the request.
        /// </summary>
        NotFound = 1,

        /// <summary>
        /// The article could not be retrieved now: <c>403</c>, another single-line status, connection or TLS failure,
        /// incomplete or malformed response, saturation, timeout, shutdown, or a materialization failure.
        /// </summary>
        Temporary = 2,

        /// <summary>The caller's cancellation token was cancelled before the retrieval completed.</summary>
        Cancelled = 3,
    }

    /// <summary>Result of <see cref="IBackFillerNntpArticleClient.FetchArticleAsync"/>.</summary>
    /// <remarks>
    /// <see cref="Record"/> is populated only for <see cref="BackFillerNntpFetchKind.Success"/>. By then the pooled
    /// connection has already been released, so writing the record to a customer does not hold BackFiller capacity.
    /// </remarks>
    public readonly record struct BackFillerNntpFetchResult
    {
        private BackFillerNntpFetchResult(BackFillerNntpFetchKind kind, ArticleRecord record, string? detail)
        {
            Kind = kind;
            Record = record;
            Detail = detail;
        }

        /// <summary>Gets the outcome class.</summary>
        public BackFillerNntpFetchKind Kind { get; }

        /// <summary>Gets the CanonicalV1 article when <see cref="Kind"/> is <see cref="BackFillerNntpFetchKind.Success"/>.</summary>
        public ArticleRecord Record { get; }

        /// <summary>Gets optional diagnostic text. Never contains article payload.</summary>
        public string? Detail { get; }

        /// <summary>Creates a success result carrying <paramref name="record"/>.</summary>
        /// <param name="record">CanonicalV1 record whose identity already matched the request.</param>
        /// <returns>A success result.</returns>
        public static BackFillerNntpFetchResult FromSuccess(ArticleRecord record) =>
            new(BackFillerNntpFetchKind.Success, record, null);

        /// <summary>Creates a not-found result.</summary>
        /// <param name="detail">Diagnostic text without payload.</param>
        /// <returns>A not-found result.</returns>
        public static BackFillerNntpFetchResult NotFound(string? detail) =>
            new(BackFillerNntpFetchKind.NotFound, default, detail);

        /// <summary>Creates a temporary-failure result.</summary>
        /// <param name="detail">Diagnostic text without payload.</param>
        /// <returns>A temporary-failure result.</returns>
        public static BackFillerNntpFetchResult Temporary(string? detail) =>
            new(BackFillerNntpFetchKind.Temporary, default, detail);

        /// <summary>Creates a cancelled result.</summary>
        /// <returns>A cancelled result.</returns>
        public static BackFillerNntpFetchResult Cancelled() =>
            new(BackFillerNntpFetchKind.Cancelled, default, null);
    }
}
