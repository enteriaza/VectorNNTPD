using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.ReaderService.Transport.BackFillerNntp
{
    /// <summary>
    /// Fetches an Article Work Success article from the BackFiller TLS NNTP cache listener named in that response.
    /// </summary>
    /// <remarks>
    /// StorageServer retrieval does not use this client. RequestId is not part of the NNTP exchange: the listener
    /// looks the article up by Message-ID only.
    /// </remarks>
    public interface IBackFillerNntpArticleClient
    {
        /// <summary>
        /// Sends one <c>ARTICLE &lt;message-id&gt;</c> on a pooled connection and materializes the response.
        /// </summary>
        /// <param name="fqdn">Lowercase dotted DNS name of the listener. Used for the TCP dial and as TLS SNI.</param>
        /// <param name="listenerPort">TLS NNTP cache listener port in the range 1–65535.</param>
        /// <param name="messageId">Exact Message-ID octets, including angle brackets.</param>
        /// <param name="expectedArticleId">ArticleId from the Success response. The received record must match it.</param>
        /// <param name="parser">Session parser used to rebuild CanonicalV1 from the destuffed response without adding a Path hop.</param>
        /// <param name="cancellationToken">
        /// Cancels this retrieval only. Cancellation during the response retires the connection because unread bytes may remain.
        /// </param>
        /// <returns>The classified result. Exceptions are not used for protocol or transport failures.</returns>
        Task<BackFillerNntpFetchResult> FetchArticleAsync(
            string fqdn,
            int listenerPort,
            ReadOnlyMemory<byte> messageId,
            ArticleId expectedArticleId,
            NntpArticleParser parser,
            CancellationToken cancellationToken);
    }
}
