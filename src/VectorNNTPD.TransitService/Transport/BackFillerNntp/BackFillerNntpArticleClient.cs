using System.Buffers;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Articles.Processing;
using VectorNNTPD.Common.Articles.Validation;
using VectorNNTPD.Common.Messaging.Cache;

namespace VectorNNTPD.TransitService.Transport.BackFillerNntp
{
    /// <summary>
    /// Pool-backed <see cref="IBackFillerNntpArticleClient"/>: lease, one <c>ARTICLE</c>, release, then materialize.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The lease is released as soon as the response is consumed, before CanonicalV1 materialization and before the
    /// caller writes to its customer, so pooled capacity is held only for the NNTP exchange.
    /// </para>
    /// <para>
    /// The listener sends its retained CanonicalV1 image dot-stuffed. The destuffed bytes are rebuilt with
    /// <see cref="ArticlePathMode.Normalize"/> so no Path hop is added here; the caller records this host's hop.
    /// </para>
    /// <para>
    /// One retry on a new connection is made only when a reused idle connection failed before any response byte
    /// arrived, which is how a listener restart or idle close shows up. The idle connections to that endpoint are
    /// closed first. No other failure is retried.
    /// </para>
    /// </remarks>
    internal sealed class BackFillerNntpArticleClient : IBackFillerNntpArticleClient
    {
        private readonly BackFillerNntpConnectionManager _manager;
        private readonly ILogger<BackFillerNntpArticleClient> _logger;

        public BackFillerNntpArticleClient(
            BackFillerNntpConnectionManager manager,
            ILogger<BackFillerNntpArticleClient> logger)
        {
            ArgumentNullException.ThrowIfNull(manager);
            ArgumentNullException.ThrowIfNull(logger);
            _manager = manager;
            _logger = logger;
        }

        /// <inheritdoc />
        public async Task<BackFillerNntpFetchResult> FetchArticleAsync(
            string fqdn,
            int listenerPort,
            ReadOnlyMemory<byte> messageId,
            ArticleId expectedArticleId,
            NntpArticleParser parser,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(parser);
            if (!CacheEndpointFields.IsCanonicalFqdn(fqdn))
            {
                return BackFillerNntpFetchResult.Temporary("BackFiller endpoint requires a lowercase dotted DNS fqdn.");
            }

            if (!CacheEndpointFields.IsCanonicalPort(listenerPort))
            {
                return BackFillerNntpFetchResult.Temporary("BackFiller endpoint requires a listenerPort in the range 1–65535.");
            }

            if (!NntpMessageIdValidation.IsValidMessageId(messageId.Span))
            {
                return BackFillerNntpFetchResult.Temporary("Message-ID is not a valid NNTP token.");
            }

            try
            {
                for (var attempt = 0; ; attempt++)
                {
                    var (lease, failure) = await _manager.AcquireAsync(fqdn, listenerPort, cancellationToken)
                        .ConfigureAwait(false);
                    if (lease is null)
                    {
                        return BackFillerNntpFetchResult.Temporary(failure);
                    }

                    BackFillerNntpTransaction transaction;
                    try
                    {
                        transaction = await lease.Connection.FetchArticleAsync(
                            messageId,
                            _manager.ArticleIoTimeout,
                            cancellationToken,
                            _manager.ShutdownToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        await _manager.ReleaseAsync(lease).ConfigureAwait(false);
                    }

                    if (transaction.Kind == BackFillerNntpTransactionKind.Failed
                        && transaction.NoResponseBytes
                        && lease.Reused
                        && attempt == 0)
                    {
                        BackFillerNntpLogMessages.StaleConnectionRetry(_logger, fqdn, listenerPort);
                        await _manager.RetireIdleAsync(fqdn, listenerPort).ConfigureAwait(false);
                        continue;
                    }

                    return Complete(in transaction, messageId.Span, expectedArticleId, parser);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return BackFillerNntpFetchResult.Cancelled();
            }
        }

        /// <summary>Maps a transaction to a fetch result, materializing and identity-checking an article.</summary>
        /// <remarks>Returns the rented article buffer on every path.</remarks>
        private static BackFillerNntpFetchResult Complete(
            in BackFillerNntpTransaction transaction,
            ReadOnlySpan<byte> messageId,
            ArticleId expectedArticleId,
            NntpArticleParser parser)
        {
            switch (transaction.Kind)
            {
                case BackFillerNntpTransactionKind.Article:
                    break;
                case BackFillerNntpTransactionKind.NotFound:
                    return BackFillerNntpFetchResult.NotFound(transaction.Detail);
                case BackFillerNntpTransactionKind.Cancelled:
                    return BackFillerNntpFetchResult.Cancelled();
                default:
                    return BackFillerNntpFetchResult.Temporary(transaction.Detail);
            }

            var buffer = transaction.ArticleBuffer!;
            ArticleRecordCreateResult created;
            try
            {
                created = ArticleRecordFactory.TryCreate(
                    parser,
                    buffer.AsMemory(0, transaction.ArticleLength),
                    ArticlePathMode.Normalize);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            if (!created.IsAccepted)
            {
                var reason = created.ParseFailure != NntpArticleParseFailureCode.None
                    ? created.ParseFailure.ToString()
                    : created.MaterializeFailure.ToString();
                return BackFillerNntpFetchResult.Temporary("BackFiller article did not materialize as CanonicalV1: " + reason);
            }

            var record = created.Record;
            if (record.ArtId != expectedArticleId
                || !NntpArticleIdentity.MatchesRequest(record.MessageId, messageId))
            {
                return BackFillerNntpFetchResult.NotFound("BackFiller article identity does not match the Article Work Success.");
            }

            return BackFillerNntpFetchResult.FromSuccess(record);
        }
    }
}
