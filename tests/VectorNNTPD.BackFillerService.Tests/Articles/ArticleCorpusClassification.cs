using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Articles.Processing;

namespace VectorNNTPD.BackFillerService.Tests.Articles
{
    /// <summary>
    /// Classifies raw stored articles the same way the corpus measurement pass does, without timings.
    /// Kept in the ordinary unit-test project so correctness stays under Coverlet.
    /// </summary>
    internal static class ArticleCorpusClassification
    {
        /// <summary>
        /// Classifies one article without recording timings.
        /// </summary>
        /// <param name="parser">Parser used for the corpus pass.</param>
        /// <param name="bytes">Article bytes.</param>
        /// <param name="reason">Parse or materialize failure text when the result is invalid.</param>
        /// <returns>Valid when canonical bytes were produced. Invalid when parse or materialize rejected the bytes.</returns>
        /// <remarks>
        /// Malformed articles return failure codes. This method does not catch exceptions.
        /// An unexpected failure fails the caller instead of being counted as a bad article.
        /// </remarks>
        internal static CorpusOutcome ClassifyArticle(NntpArticleParser parser, byte[] bytes, out string reason)
        {
            reason = "";
            var parsed = parser.Parse(bytes);
            if (!parsed.IsAccepted)
            {
                reason = "parse " + parsed.FailureCode;
                return CorpusOutcome.Invalid;
            }

            var materialized = NntpArticleCanonicalMaterializer.Materialize(
                in parsed,
                ArticlePathMode.Traverse);
            if (!materialized.IsAccepted || materialized.ArticleBytes is null)
            {
                reason = "materialize " + materialized.FailureCode;
                return CorpusOutcome.Invalid;
            }

            return CorpusOutcome.Valid;
        }

        /// <summary>
        /// Classifies a file-read failure that should be counted as an unreadable corpus file.
        /// </summary>
        /// <param name="exception">Exception from <see cref="File.ReadAllBytes(string)"/>.</param>
        /// <param name="reason">Read-failure text when this method returns <see langword="true"/>.</param>
        /// <returns>
        /// <see langword="true"/> for <see cref="IOException"/> and <see cref="UnauthorizedAccessException"/>.
        /// Any other exception returns <see langword="false"/> and must be rethrown by the caller.
        /// </returns>
        internal static bool TryClassifyReadFailure(Exception exception, out string reason)
        {
            if (exception is IOException or UnauthorizedAccessException)
            {
                reason = "read " + exception.GetType().Name;
                return true;
            }

            reason = "";
            return false;
        }

        /// <summary>Per-file classification bucket used by corpus correctness tests.</summary>
        internal enum CorpusOutcome
        {
            /// <summary>Parse and materialize succeeded.</summary>
            Valid,

            /// <summary>Article bytes were read but rejected by parse or materialize.</summary>
            Invalid,

            /// <summary>File could not be read or is empty; not treated as a malformed article.</summary>
            Unsupported,
        }
    }
}
