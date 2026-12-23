using System.Buffers;
using System.IO.Pipelines;

namespace VectorNNTPD.Common.Nntp.Framing
{
    /// <summary>
    /// Reads one NNTP multiline article from a <see cref="PipeReader"/> into an owned stuffed-wire buffer.
    /// </summary>
    /// <remarks>
    /// Mirrors Transit <c>IHaveArticleReader</c>'s framing loop (terminator search, lookbehind,
    /// <c>AdvanceTo</c>). The retained buffer is stuffed wire with the terminator omitted.
    /// The overload that accepts <c>maxDestuffedBytes</c> also rejects an article whose destuffed
    /// length exceeds that ceiling.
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
        /// Safety ceiling on retained stuffed octets (terminator excluded).
        /// </param>
        /// <param name="cancellationToken">Cancels the pipe read.</param>
        public static ValueTask<NntpStuffedArticleOwnedReadResult> ReadAsync(
            PipeReader reader,
            int maxStuffedBytes,
            CancellationToken cancellationToken) =>
            ReadAsync(reader, maxStuffedBytes, budget: null, cancellationToken);

        /// <summary>
        /// Reads one stuffed article (terminator omitted) from <paramref name="reader"/> into an owned buffer,
        /// reserving receive-buffer capacity from <paramref name="budget"/> before that capacity is allocated.
        /// </summary>
        /// <param name="reader">Connection input. Advanced through the article terminator when found.</param>
        /// <param name="maxStuffedBytes">Safety ceiling on retained stuffed octets (terminator excluded).</param>
        /// <param name="budget">Optional shared receive-buffer budget. The caller releases a completed reservation.</param>
        /// <param name="cancellationToken">Cancels the pipe read or a budget wait.</param>
        public static async ValueTask<NntpStuffedArticleOwnedReadResult> ReadAsync(
            PipeReader reader,
            int maxStuffedBytes,
            INntpArticleBufferReservation? budget,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(reader);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxStuffedBytes, 1);

            return await ReadAsync(reader, maxStuffedBytes, maxStuffedBytes, budget, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Reads one stuffed article and rejects it when the destuffed article exceeds <paramref name="maxDestuffedBytes"/>.
        /// </summary>
        /// <param name="reader">Connection input. Advanced through the article terminator when found.</param>
        /// <param name="maxStuffedBytes">Safety ceiling on retained stuffed octets (terminator excluded).</param>
        /// <param name="maxDestuffedBytes">Configured destuffed article ceiling.</param>
        /// <param name="budget">Optional shared receive-buffer budget. The caller releases a completed reservation.</param>
        /// <param name="cancellationToken">Cancels the pipe read or a budget wait.</param>
        public static async ValueTask<NntpStuffedArticleOwnedReadResult> ReadAsync(
            PipeReader reader,
            int maxStuffedBytes,
            int maxDestuffedBytes,
            INntpArticleBufferReservation? budget,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(reader);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxStuffedBytes, 1);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxDestuffedBytes, 1);

            var initial = budget is null
                ? Math.Min(InitialCapacity, maxStuffedBytes)
                : maxStuffedBytes <= int.MaxValue - 2048 ? maxStuffedBytes + 2048 : maxStuffedBytes;
            var lease = budget?.CreateLease();
            if (lease is not null)
            {
                try
                {
                    await lease.ReserveAsync(initial, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    lease.EndReceive();
                    throw;
                }
            }

            var article = new OwnedWireBuffer(initial, lease, maxDestuffedBytes);
            try
            {
                return await ReadCoreAsync(reader, article, maxStuffedBytes, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                article.Dispose();
                throw;
            }
        }

        private static async ValueTask<NntpStuffedArticleOwnedReadResult> ReadCoreAsync(
            PipeReader reader,
            OwnedWireBuffer article,
            int maxStuffedBytes,
            CancellationToken cancellationToken)
        {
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
                        exceeded = await AppendAsync(article, unread.Slice(0, payloadBytes), maxStuffedBytes, cancellationToken).ConfigureAwait(false);
                    }

                    unread = unread.Slice(consumedBytes);
                    reader.AdvanceTo(unread.Start, unread.Start);
                    if (exceeded)
                    {
                        article.Dispose();
                        return new NntpStuffedArticleOwnedReadResult(Status.TooLarge, ReadOnlyMemory<byte>.Empty);
                    }

                    var reserved = article.Reserved;
                    var payload = article.Take();
                    article.EndReceive();
                    return new NntpStuffedArticleOwnedReadResult(Status.Completed, payload, reserved, article.Lease);
                }

                var hold = (int)Math.Min(NntpDelimiterSearch.ArticleTerminatorLookbehind, unread.Length);
                var copyBytes = (int)unread.Length - hold;
                if (copyBytes > 0)
                {
                    if (!exceeded)
                    {
                        exceeded = await AppendAsync(article, unread.Slice(0, copyBytes), maxStuffedBytes, cancellationToken).ConfigureAwait(false);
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

        private static async ValueTask<bool> AppendAsync(
            OwnedWireBuffer article,
            ReadOnlySequence<byte> bytes,
            int maxStuffedBytes,
            CancellationToken cancellationToken)
        {
            if (bytes.IsEmpty)
            {
                return false;
            }

            foreach (var segment in bytes)
            {
                if (segment.IsEmpty)
                {
                    continue;
                }

                if (article.Written > maxStuffedBytes - segment.Length)
                {
                    return true;
                }

                if (article.WouldExceedDestuffed(segment.Span))
                {
                    return true;
                }

                await article.EnsureCapacityAsync(article.Written + segment.Length, cancellationToken).ConfigureAwait(false);
                article.AppendRaw(segment.Span);
            }

            return false;
        }

        private sealed class OwnedWireBuffer
        {
            private byte[] _buffer;
            private int _written;
            private bool _taken;
            private readonly INntpArticleBufferLease? _lease;
            private readonly int _maxDestuffed;
            private int _reserved;
            private int _destuffed;
            private bool _atLineStart = true;
            private byte _previous;

            public OwnedWireBuffer(int capacity, INntpArticleBufferLease? lease, int maxDestuffed)
            {
                _lease = lease;
                _maxDestuffed = maxDestuffed;
                _reserved = lease is null ? 0 : capacity;
                _buffer = GC.AllocateUninitializedArray<byte>(capacity);
            }

            public bool WouldExceedDestuffed(ReadOnlySpan<byte> span)
            {
                var atLineStart = _atLineStart;
                var previous = _previous;
                var destuffed = _destuffed;
                foreach (var b in span)
                {
                    if (atLineStart && b == (byte)'.')
                    {
                        atLineStart = false;
                        previous = b;
                        continue;
                    }

                    atLineStart = previous == (byte)'\r' && b == (byte)'\n';
                    previous = b;
                    destuffed++;
                    if (destuffed > _maxDestuffed)
                    {
                        return true;
                    }
                }

                _atLineStart = atLineStart;
                _previous = previous;
                _destuffed = destuffed;
                return false;
            }

            public INntpArticleBufferLease? Lease => _lease;

            public void EndReceive() => _lease?.EndReceive();

            public int Reserved => _reserved;

            public int Written => _written;

            public void AppendRaw(ReadOnlySpan<byte> span)
            {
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

                if (_lease is not null && _reserved > 0)
                {
                    _lease.Release(_reserved);
                    _reserved = 0;
                    _lease.EndReceive();
                }

                _buffer = [];
                _written = 0;
            }

            public async ValueTask EnsureCapacityAsync(int required, CancellationToken cancellationToken)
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

                if (_lease is not null && next > _reserved)
                {
                    next = Math.Min(next, _reserved);
                    if (next < required)
                    {
                        throw new InvalidOperationException("Owned article buffer exceeded its reserved capacity.");
                    }
                }

                if (_lease is not null)
                {
                    var additional = next - _buffer.Length;
                    await _lease.ReserveAsync(additional, cancellationToken).ConfigureAwait(false);
                    _reserved += additional;
                }

                var grown = GC.AllocateUninitializedArray<byte>(next);
                _buffer.AsSpan(0, _written).CopyTo(grown);
                _buffer = grown;
            }
        }
    }

    /// <summary>Result of <see cref="NntpStuffedArticleOwnedPipeReader.ReadAsync(PipeReader, int, CancellationToken)"/>.</summary>
    /// <param name="Status">Framing outcome.</param>
    /// <param name="Payload">
    /// Owned stuffed wire (terminator omitted) when <see cref="NntpStuffedArticleOwnedPipeReader.Status.Completed"/>;
    /// otherwise empty. Caller owns the underlying array.
    /// </param>
    /// <param name="ReservedBytes">Receive-buffer octets reserved from an optional budget and still held by the caller.</param>
    /// <param name="Lease">Lease that still holds <paramref name="ReservedBytes"/> when framing completed.</param>
    public readonly record struct NntpStuffedArticleOwnedReadResult(
        NntpStuffedArticleOwnedPipeReader.Status Status,
        ReadOnlyMemory<byte> Payload,
        int ReservedBytes = 0,
        INntpArticleBufferLease? Lease = null);
}
