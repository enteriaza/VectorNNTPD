using System.Buffers;
using System.IO.Pipelines;

namespace VectorNNTPD.Common.Nntp.Framing
{
    /// <summary>
    /// Streams an NNTP multiline article from a <see cref="PipeReader"/> into a destination,
    /// preserving stuffed wire octets and omitting only the terminating framing marker.
    /// </summary>
    /// <remarks>
    /// Mirrors Transit <c>IHaveArticleReader</c>'s receive loop: <see cref="NntpDelimiterSearch.TryFindArticleTerminator"/>
    /// over <see cref="ReadOnlySequence{T}"/>, lookbehind of
    /// <see cref="NntpDelimiterSearch.ArticleTerminatorLookbehind"/> octets, and
    /// <c>AdvanceTo(consumed, examined)</c>. Unlike Transit receive, this path writes payload
    /// segments directly to the destination stream and does not materialize an owned buffer.
    /// Size accounting uses stuffed (stored) octets.
    /// </remarks>
    public static class NntpStuffedArticlePipeCopy
    {
        /// <summary>Outcome of a stuffed-article pipe copy.</summary>
        public enum Status
        {
            /// <summary>Terminator found; payload written; pipe advanced past terminator.</summary>
            Completed = 0,

            /// <summary>Pipe completed before a terminator appeared.</summary>
            Incomplete = 1,

            /// <summary>Stuffed payload exceeded <c>maxArticleBytes</c>; terminator still consumed when present.</summary>
            TooLarge = 2,
        }

        /// <summary>
        /// Copies one stuffed article (terminator omitted) from <paramref name="reader"/> to
        /// <paramref name="destination"/>.
        /// </summary>
        public static async ValueTask<(Status Status, long BytesWritten)> CopyToAsync(
            PipeReader reader,
            Stream destination,
            int maxArticleBytes,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(reader);
            ArgumentNullException.ThrowIfNull(destination);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxArticleBytes, 1);

            long written = 0;
            var atArticleStart = true;
            var exceeded = false;

            while (true)
            {
                var result = await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                var unread = result.Buffer;
                var examined = unread.End;

                if (NntpDelimiterSearch.TryFindArticleTerminator(
                        unread,
                        atArticleStart,
                        out var payloadBytes,
                        out var consumedBytes))
                {
                    if (payloadBytes > 0 && !exceeded)
                    {
                        written = await WritePayloadAsync(
                                destination,
                                unread.Slice(0, payloadBytes),
                                written,
                                maxArticleBytes,
                                cancellationToken)
                            .ConfigureAwait(false);
                        if (written < 0)
                        {
                            exceeded = true;
                            written = -written;
                        }
                    }

                    unread = unread.Slice(consumedBytes);
                    reader.AdvanceTo(unread.Start, unread.Start);
                    return (exceeded ? Status.TooLarge : Status.Completed, written);
                }

                var hold = (int)Math.Min(NntpDelimiterSearch.ArticleTerminatorLookbehind, unread.Length);
                var copyBytes = (int)unread.Length - hold;
                if (copyBytes > 0 && !exceeded)
                {
                    written = await WritePayloadAsync(
                            destination,
                            unread.Slice(0, copyBytes),
                            written,
                            maxArticleBytes,
                            cancellationToken)
                        .ConfigureAwait(false);
                    if (written < 0)
                    {
                        exceeded = true;
                        written = -written;
                    }

                    atArticleStart = false;
                    unread = unread.Slice(copyBytes);
                }
                else if (copyBytes > 0)
                {
                    atArticleStart = false;
                    unread = unread.Slice(copyBytes);
                }

                reader.AdvanceTo(unread.Start, examined);
                if (result.IsCompleted)
                {
                    return (Status.Incomplete, written);
                }
            }
        }

        /// <summary>
        /// Writes sequence octets to <paramref name="destination"/>. Returns cumulative written length,
        /// or the negated length when the size ceiling is exceeded (partial write may have occurred
        /// up to the ceiling).
        /// </summary>
        private static async ValueTask<long> WritePayloadAsync(
            Stream destination,
            ReadOnlySequence<byte> payload,
            long written,
            int maxArticleBytes,
            CancellationToken cancellationToken)
        {
            foreach (var segment in payload)
            {
                if (segment.IsEmpty)
                {
                    continue;
                }

                var remainingCeiling = maxArticleBytes - written;
                if (remainingCeiling <= 0)
                {
                    return -written;
                }

                if (segment.Length > remainingCeiling)
                {
                    await destination.WriteAsync(segment[..(int)remainingCeiling], cancellationToken)
                        .ConfigureAwait(false);
                    written += remainingCeiling;
                    return -written;
                }

                await destination.WriteAsync(segment, cancellationToken).ConfigureAwait(false);
                written += segment.Length;
            }

            return written;
        }
    }
}
