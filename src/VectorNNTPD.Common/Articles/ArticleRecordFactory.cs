using System.Buffers;
using System.IO.Hashing;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Articles.Processing;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.Common.Articles
{
    /// <summary>
    /// Builds an <see cref="ArticleRecord"/> from destuffed article bytes.
    /// </summary>
    /// <remarks>
    /// Uses the existing Common parser, Diablo <see cref="ArticleTypeClassifier"/>, and
    /// Date/Path materializer. The materialized ArtData is headers, the separator, and a body
    /// with one stuffing dot on each line whose first content byte is <c>.</c>. The NNTP terminator
    /// is not stored. ArtHash is one-shot XXH3-64 of the logical stuffed bytes
    /// (<c>XxHash3.HashToUInt64</c>), not an incremental hash and not IEEE CRC-32.
    /// Article Work rents the canonical array from <see cref="ArrayPool{T}.Shared"/>.
    /// A null pool still allocates an exact-size array. Hash and field ranges use the logical length.
    /// The destuffed source buffer is not retained. FieldTable
    /// ranges are located on the materialized ArtData so Date/Path length changes cannot
    /// leave offsets pointing at the discarded source. Stuffing inserts bytes only in the body,
    /// so header ranges stay on the header bytes.
    /// This factory has no request Message-ID parameter and does not match an IHAVE/ARTICLE
    /// request. Request matching remains an ingestion/orchestration responsibility.
    /// NNTPD TAKETHIS and POST construct the record before queue admission.
    /// </remarks>
    public static class ArticleRecordFactory
    {
        /// <summary>
        /// Parses and materializes an article, recording a receiving-system Path hop.
        /// </summary>
        /// <param name="parser">Common article parser. Its local identity is the application FQDN.</param>
        /// <param name="destuffedArticle">Destuffed article bytes. Not retained after success. The returned ArtData is the stuffed form.</param>
        /// <returns>Accepted record referencing the stuffed ArtData buffer, or a failure classification.</returns>
        public static ArticleRecordCreateResult TryCreate(
            NntpArticleParser parser,
            ReadOnlyMemory<byte> destuffedArticle)
            => TryCreate(parser, destuffedArticle, ArticlePathMode.Traverse);

        /// <summary>
        /// Parses, classifies, and materializes destuffed article bytes into a CanonicalV1 record.
        /// </summary>
        /// <param name="parser">Common article parser. Its local identity is the application FQDN used by <see cref="ArticlePathMode.Traverse"/>.</param>
        /// <param name="destuffedArticle">Destuffed article bytes. Not retained after success. The returned ArtData is the stuffed form.</param>
        /// <param name="pathMode"><see cref="ArticlePathMode.Traverse"/> prepends the parser FQDN. <see cref="ArticlePathMode.Normalize"/> does not.</param>
        /// <param name="canonicalBufferPool">
        /// Pool for the canonical array. Null allocates an exact-size array.
        /// </param>
        /// <returns>Accepted record referencing the materialized ArtData buffer, or a failure classification.</returns>
        internal static ArticleRecordCreateResult TryCreate(
            NntpArticleParser parser,
            ReadOnlyMemory<byte> destuffedArticle,
            ArticlePathMode pathMode,
            ArrayPool<byte>? canonicalBufferPool = null)
            => TryCreate(
                parser,
                destuffedArticle,
                pathMode,
                ArticleResourceLimits.MaxArticleBytes,
                ArticlePathCanonicalizer.OrganizationalTrackerHost,
                canonicalBufferPool);

        /// <summary>
        /// Parses and materializes an article with one captured size limit and Path tracker.
        /// </summary>
        /// <param name="parser">Common article parser. Its local identity is the application FQDN.</param>
        /// <param name="destuffedArticle">Destuffed article bytes. Not retained after success. The returned ArtData is the stuffed form.</param>
        /// <param name="pathMode"><see cref="ArticlePathMode.Traverse"/> prepends the parser FQDN.</param>
        /// <param name="maxArticleBytes">Article-size boundary captured for this operation.</param>
        /// <param name="organizationalTrackerHost">Path tracker captured with <paramref name="maxArticleBytes"/>.</param>
        /// <param name="canonicalBufferPool">
        /// Pool for the canonical array. Null allocates an exact-size array.
        /// Article Work passes <see cref="ArrayPool{T}.Shared"/>.
        /// </param>
        /// <returns>Accepted record, or a failure classification.</returns>
        internal static ArticleRecordCreateResult TryCreate(
            NntpArticleParser parser,
            ReadOnlyMemory<byte> destuffedArticle,
            ArticlePathMode pathMode,
            int maxArticleBytes,
            ReadOnlySpan<byte> organizationalTrackerHost,
            ArrayPool<byte>? canonicalBufferPool = null)
        {
            ArgumentNullException.ThrowIfNull(parser);

            var parse = parser.Parse(destuffedArticle, maxArticleBytes, organizationalTrackerHost);
            if (!parse.IsAccepted)
            {
                return ArticleRecordCreateResult.RejectedParse(parse.FailureCode);
            }

            var materialize = NntpArticleCanonicalMaterializer.Materialize(
                in parse,
                pathMode,
                maxArticleBytes,
                organizationalTrackerHost,
                canonicalBufferPool);
            if (!materialize.IsAccepted || materialize.ArticleBytes is null)
            {
                return ArticleRecordCreateResult.RejectedMaterialize(materialize.FailureCode);
            }

            var artData = materialize.ArticleBytes;
            var length = materialize.CanonicalLength;
            CanonicalArticleBuffer? buffer = null;
            try
            {
                var logical = artData.AsSpan(0, length);
                var fields = ArticleFieldTable.Locate(logical, parse.SelectedDateHeaderName);
                var artId = ArticleId.FromMessageId(fields.MessageId.Slice(logical));
                var artHash = XxHash3.HashToUInt64(logical);
                var artType = ArticleTypeClassifier.Classify(parse.HeaderBytes.Span, parse.BodyBytes.Span);
                buffer = canonicalBufferPool is null
                    ? CanonicalArticleBuffer.Exact(artData)
                    : CanonicalArticleBuffer.Rented(artData, length, canonicalBufferPool);
                var record = new ArticleRecord(
                    artId,
                    artHash,
                    artType,
                    parse.BodyLineCount,
                    parse.CanonicalUtc,
                    ArticleParseStatus.CanonicalV1,
                    buffer,
                    fields);
                buffer = null;
                return ArticleRecordCreateResult.Accepted(record, parse.SelectedDateHeaderName);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                if (buffer is not null)
                {
                    buffer.ReleaseCreator();
                }
                else if (canonicalBufferPool is not null)
                {
                    canonicalBufferPool.Return(artData, clearArray: true);
                }

                throw;
            }
        }
    }

    /// <summary>
    /// Result of one article-record creation attempt.
    /// </summary>
    public readonly struct ArticleRecordCreateResult
    {
        /// <summary>
        /// Stores the acceptance flag, record, and failure codes exactly as the factory methods pass them.
        /// </summary>
        /// <param name="isAccepted"><see langword="true"/> only for <see cref="Accepted"/>.</param>
        /// <param name="record">Canonical record when accepted; otherwise <see langword="default"/>.</param>
        /// <param name="parseFailure">Parser failure, or <see cref="NntpArticleParseFailureCode.None"/> when parse succeeded.</param>
        /// <param name="materializeFailure">Materializer or transfer failure, or <see cref="NntpArticleCanonicalFailureCode.None"/> when that stage succeeded.</param>
        /// <param name="selectedDateHeaderName">Winning Date-family name, or <see cref="NntpArticleHeaderName.Unknown"/> when not accepted.</param>
        private ArticleRecordCreateResult(
            bool isAccepted,
            ArticleRecord record,
            NntpArticleParseFailureCode parseFailure,
            NntpArticleCanonicalFailureCode materializeFailure,
            NntpArticleHeaderName selectedDateHeaderName)
        {
            IsAccepted = isAccepted;
            Record = record;
            ParseFailure = parseFailure;
            MaterializeFailure = materializeFailure;
            SelectedDateHeaderName = selectedDateHeaderName;
        }

        /// <summary>Gets a value indicating whether a CanonicalV1 record was produced.</summary>
        public bool IsAccepted { get; }

        /// <summary>Gets the constructed record when accepted; otherwise default.</summary>
        public ArticleRecord Record { get; }

        /// <summary>Gets the parser failure when construction stopped at parse.</summary>
        public NntpArticleParseFailureCode ParseFailure { get; }

        /// <summary>Gets the materializer or transfer failure when construction stopped after parse.</summary>
        public NntpArticleCanonicalFailureCode MaterializeFailure { get; }

        /// <summary>
        /// Gets the Date-family header name selected during parse.
        /// <see cref="NntpArticleHeaderName.Unknown"/> when not accepted.
        /// </summary>
        internal NntpArticleHeaderName SelectedDateHeaderName { get; }

        /// <summary>Creates an accepted result that carries <paramref name="record"/> (no ArtData copy).</summary>
        internal static ArticleRecordCreateResult Accepted(
            ArticleRecord record,
            NntpArticleHeaderName selectedDateHeaderName = NntpArticleHeaderName.Unknown)
            => new(true, record, NntpArticleParseFailureCode.None, NntpArticleCanonicalFailureCode.None, selectedDateHeaderName);

        /// <summary>Creates a parse-rejected result with no ArtData.</summary>
        internal static ArticleRecordCreateResult RejectedParse(NntpArticleParseFailureCode parseFailure)
            => new(false, default, parseFailure, NntpArticleCanonicalFailureCode.None, NntpArticleHeaderName.Unknown);

        /// <summary>Creates a materialize-rejected result with no ArtData.</summary>
        internal static ArticleRecordCreateResult RejectedMaterialize(NntpArticleCanonicalFailureCode materializeFailure)
            => new(false, default, NntpArticleParseFailureCode.None, materializeFailure, NntpArticleHeaderName.Unknown);
    }
}
