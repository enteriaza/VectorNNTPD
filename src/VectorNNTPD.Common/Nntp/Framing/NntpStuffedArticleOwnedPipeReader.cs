using System.Buffers;
using System.IO.Pipelines;

namespace VectorNNTPD.Common.Nntp.Framing
{
    /// <summary>
    /// Reads one NNTP multiline article from a <see cref="PipeReader"/> into an owned stuffed-wire buffer.
    /// </summary>
    /// <remarks>
    /// Mirrors Transit <c>IHaveArticleReader</c>'s framing loop (terminator search, lookbehind,
    /// <c>AdvanceTo</c>) but treats payload octets as opaque: no destuff, no header parse, and no
    /// destuffed size policy. The retained buffer is stuffed wire with the terminator omitted.
    /// Callers must not retain <see cref="ReadOnlySequence{T}"/> memory after this method returns.
    /// </remarks>
    public static class NntpStuffedArticleOwnedPipeReader
    {
        /// <summary>Initial owned-buffer capacity when the incoming article size is unknown.</summary>
        public const int InitialCapacity = 64 * 1024;

        /// <summary>Outcome of an owned stuffed-article pipe read.</summary>
        public enum Status : byte
        {
            /// <summary>Terminator found; payload owned; pipe advanced past terminator.</summary>
            Completed = 0,

            /// <summary>Pipe completed before a terminator appeared.</summary>
            Incomplete = 1,

            /// <summary>
            /// Stuffed payload exceeded <c>maxStuffedBytes</c>; terminator still consumed when present;
            /// <see cref="NntpStuffedArticleOwnedReadResult.Payload"/> is empty.
            /// </summary>
            TooLarge = 2,
        }

        /// <summary>
        /// Reads one stuffed article (terminator omitted) from <paramref name="reader"/> into an owned buffer.
        /// </summary>
        /// <param name="reader">Connection input. Advanced through the article terminator when found.</param>
        /// <param name="maxStuffedBytes">
        /// Safety ceiling on retained stuffed octets (terminator excluded). Storage does not use this as
        /// an NNTP article policy; pass a large bound to protect process memory.
        /// </param>
        /// <param name="cancellationToken">Cancels the pipe read.</param>
        public static async ValueTask<NntpStuffedArticleOwnedReadResult> ReadAsync(
            PipeReader reader,
            int maxStuffedBytes,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(reader);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxStuffedBytes, 1);

            var article = new OwnedWireBuffer(InitialCapacity);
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
                        Append(article, unread.Slice(0, payloadBytes), maxStuffedBytes, ref exceeded);
                    }

                    unread = unread.Slice(consumedBytes);
                    reader.AdvanceTo(unread.Start, unread.Start);
                    if (exceeded)
                    {
                        article.Dispose();
                        return new NntpStuffedArticleOwnedReadResult(Status.TooLarge, ReadOnlyMemory<byte>.Empty);
                    }

                    return new NntpStuffedArticleOwnedReadResult(Status.Completed, article.Take());
                }

                var hold = (int)Math.Min(NntpDelimiterSearch.ArticleTerminatorLookbehind, unread.Length);
                var copyBytes = (int)unread.Length - hold;
                if (copyBytes > 0)
                {
                    if (!exceeded)
                    {
                        Append(article, unread.Slice(0, copyBytes), maxStuffedBytes, ref exceeded);
                    }

                    atArticleStart = false;
                    unread = unread.Slice(copyBytes);
                }

                reader.AdvanceTo(unread.Start, examined);
                if (result.IsCompleted)
                {
                    article.Dispose();
                    return new NntpStuffedArticleOwnedReadResult(Status.Incomplete, ReadOnlyMemory<byte>.Empty);
                }
            }
        }

        private static void Append(
            OwnedWireBuffer article,
            ReadOnlySequence<byte> bytes,
            int maxStuffedBytes,
            ref bool exceeded)
        {
            if (exceeded || bytes.IsEmpty)
            {
                return;
            }

            foreach (var segment in bytes)
            {
                if (segment.IsEmpty)
                {
                    continue;
                }

                if (article.Written > maxStuffedBytes - segment.Length)
                {
                    exceeded = true;
                    return;
                }

                article.AppendRaw(segment.Span);
            }
        }

        private sealed class OwnedWireBuffer
        {
            private byte[] _buffer;
            private int _written;
            private bool _taken;

            public OwnedWireBuffer(int capacity)
            {
                _buffer = GC.AllocateUninitializedArray<byte>(capacity);
            }

            public int Written => _written;

            public void AppendRaw(ReadOnlySpan<byte> span)
            {
                EnsureCapacity(_written + span.Length);
                span.CopyTo(_buffer.AsSpan(_written));
                _written += span.Length;
            }

            public ReadOnlyMemory<byte> Take()
            {
                if (_taken)
                {
                    throw new InvalidOperationException("Owned wire buffer already taken.");
                }

                _taken = true;
                var memory = _buffer.AsMemory(0, _written);
                _buffer = [];
                _written = 0;
                return memory;
            }

            public void Dispose()
            {
                if (_taken)
                {
                    return;
                }

                _buffer = [];
                _written = 0;
            }

            private void EnsureCapacity(int required)
            {
                if (required <= _buffer.Length)
                {
                    return;
                }

                var next = _buffer.Length;
                while (next < required)
                {
                    next = next <= int.MaxValue / 2 ? next * 2 : int.MaxValue;
                }

                var grown = GC.AllocateUninitializedArray<byte>(next);
                _buffer.AsSpan(0, _written).CopyTo(grown);
                _buffer = grown;
            }
        }
    }

    /// <summary>Result of <see cref="NntpStuffedArticleOwnedPipeReader.ReadAsync"/>.</summary>
    /// <param name="Status">Framing outcome.</param>
    /// <param name="Payload">
    /// Owned stuffed wire (terminator omitted) when <see cref="NntpStuffedArticleOwnedPipeReader.Status.Completed"/>;
    /// otherwise empty. Caller owns the underlying array.
    /// </param>
    public readonly record struct NntpStuffedArticleOwnedReadResult(
        NntpStuffedArticleOwnedPipeReader.Status Status,
        ReadOnlyMemory<byte> Payload);
}
