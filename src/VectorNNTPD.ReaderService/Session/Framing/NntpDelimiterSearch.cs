using System.Buffers;
using CommonDelimiterSearch = VectorNNTPD.Common.Nntp.Framing.NntpDelimiterSearch;

namespace VectorNNTPD.ReaderService.Session.Framing
{
    /// <summary>
    /// Reader session facade over the shared <see cref="CommonDelimiterSearch"/> implementation.
    /// </summary>
    /// <remarks>
    /// Behaviour is identical to the historical Reader-local scanner. The authoritative
    /// implementation lives in <c>VectorNNTPD.Common.Nntp.Framing</c> so Storage, Transit, and
    /// Reader share one terminator algorithm.
    /// </remarks>
    public static class NntpDelimiterSearch
    {
        /// <inheritdoc cref="CommonDelimiterSearch.Crlf"/>
        public static ReadOnlySpan<byte> Crlf => CommonDelimiterSearch.Crlf;

        /// <inheritdoc cref="CommonDelimiterSearch.FiveByteTerminator"/>
        public static ReadOnlySpan<byte> FiveByteTerminator => CommonDelimiterSearch.FiveByteTerminator;

        /// <inheritdoc cref="CommonDelimiterSearch.EmptyTerminator"/>
        public static ReadOnlySpan<byte> EmptyTerminator => CommonDelimiterSearch.EmptyTerminator;

        /// <inheritdoc cref="CommonDelimiterSearch.IndexOfCrlf"/>
        public static int IndexOfCrlf(ReadOnlySpan<byte> span) => CommonDelimiterSearch.IndexOfCrlf(span);

        /// <inheritdoc cref="CommonDelimiterSearch.IndexOfFiveByteTerminator"/>
        public static int IndexOfFiveByteTerminator(ReadOnlySpan<byte> span) =>
            CommonDelimiterSearch.IndexOfFiveByteTerminator(span);

        /// <inheritdoc cref="CommonDelimiterSearch.ArticleTerminatorLookbehind"/>
        public const int ArticleTerminatorLookbehind = CommonDelimiterSearch.ArticleTerminatorLookbehind;

        /// <inheritdoc cref="CommonDelimiterSearch.TryFindArticleTerminator"/>
        public static bool TryFindArticleTerminator(
            ReadOnlySequence<byte> buffer,
            bool atArticleStart,
            out int payloadBytes,
            out int consumedBytes) =>
            CommonDelimiterSearch.TryFindArticleTerminator(
                buffer,
                atArticleStart,
                out payloadBytes,
                out consumedBytes);

        /// <inheritdoc cref="CommonDelimiterSearch.StartsWithEmptyTerminator"/>
        public static bool StartsWithEmptyTerminator(ReadOnlySequence<byte> buffer) =>
            CommonDelimiterSearch.StartsWithEmptyTerminator(buffer);

        /// <inheritdoc cref="CommonDelimiterSearch.TryReadLine"/>
        public static bool TryReadLine(ref ReadOnlySequence<byte> buffer, out ReadOnlySequence<byte> lineBytes) =>
            CommonDelimiterSearch.TryReadLine(ref buffer, out lineBytes);

        /// <inheritdoc cref="CommonDelimiterSearch.IsTerminatorLine(ReadOnlySequence{byte})"/>
        public static bool IsTerminatorLine(ReadOnlySequence<byte> lineBytes) =>
            CommonDelimiterSearch.IsTerminatorLine(lineBytes);

        /// <inheritdoc cref="CommonDelimiterSearch.IsTerminatorLine(ReadOnlySpan{byte})"/>
        public static bool IsTerminatorLine(ReadOnlySpan<byte> line) =>
            CommonDelimiterSearch.IsTerminatorLine(line);

        /// <inheritdoc cref="CommonDelimiterSearch.FirstByte"/>
        public static int FirstByte(ReadOnlySequence<byte> sequence) =>
            CommonDelimiterSearch.FirstByte(sequence);
    }
}
