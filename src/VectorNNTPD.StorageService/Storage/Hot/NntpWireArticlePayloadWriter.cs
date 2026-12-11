using System.Buffers;
using VectorNNTPD.Common.Nntp.Framing;

namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Copies an NNTP multiline wire body into a destination, omitting only the terminating
    /// framing marker (<c>.\r\n</c> / <c>\r\n.\r\n</c>). Treats payload octets as opaque:
    /// does not destuff, parse, or enforce article-size policy.
    /// </summary>
    /// <remarks>
    /// Terminator location uses the shared <see cref="NntpDelimiterSearch.TryFindArticleTerminator"/>
    /// solely to delimit the TAKETHIS body on the wire (session framing). Lookbehind matches
    /// <see cref="NntpDelimiterSearch.ArticleTerminatorLookbehind"/>. Leftover octets after the
    /// terminator are written into the caller-supplied buffer (no <c>ToArray</c>).
    /// </remarks>
    internal static class NntpWireArticlePayloadWriter
    {
        /// <summary>
        /// Reads until the multiline terminator and writes opaque stuffed payload octets to the destination.
        /// </summary>
        /// <param name="readAsync">Transport read into a caller-owned scratch buffer.</param>
        /// <param name="scratch">Scratch buffer for network reads.</param>
        /// <param name="initialPending">Octets already buffered before this article body.</param>
        /// <param name="destination">Receives stuffed payload (terminator omitted).</param>
        /// <param name="leftoverBuffer">
        /// Receives octets that followed the terminator. Must be large enough for any pipelined
        /// remainder the session retains (command buffer capacity).
        /// </param>
        /// <param name="cancellationToken">Cancels the copy.</param>
        /// <returns>Number of leftover octets written into <paramref name="leftoverBuffer"/>.</returns>
        public static async Task<int> WriteAsync(
            Func<Memory<byte>, CancellationToken, ValueTask<int>> readAsync,
            Memory<byte> scratch,
            ReadOnlyMemory<byte> initialPending,
            Stream destination,
            Memory<byte> leftoverBuffer,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(readAsync);
            ArgumentNullException.ThrowIfNull(destination);

            var lookbehind = NntpDelimiterSearch.ArticleTerminatorLookbehind;
            var pending = ArrayPool<byte>.Shared.Rent(Math.Max(scratch.Length, lookbehind) + lookbehind);
            var pendingLength = 0;
            var atArticleStart = true;
            var carry = initialPending;
            try
            {
                while (true)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (!carry.IsEmpty)
                    {
                        EnsurePendingCapacity(ref pending, pendingLength, carry.Length);
                        carry.Span.CopyTo(pending.AsSpan(pendingLength));
                        pendingLength += carry.Length;
                        carry = ReadOnlyMemory<byte>.Empty;
                    }
                    else
                    {
                        var read = await readAsync(scratch, cancellationToken).ConfigureAwait(false);
                        if (read == 0)
                        {
                            throw new EndOfStreamException("NNTP TAKETHIS ended before multiline terminator.");
                        }

                        EnsurePendingCapacity(ref pending, pendingLength, read);
                        scratch.Span[..read].CopyTo(pending.AsSpan(pendingLength));
                        pendingLength += read;
                    }

                    var sequence = new ReadOnlySequence<byte>(pending.AsMemory(0, pendingLength));
                    if (NntpDelimiterSearch.TryFindArticleTerminator(
                            sequence,
                            atArticleStart,
                            out var payloadBytes,
                            out var consumedBytes))
                    {
                        if (payloadBytes > 0)
                        {
                            await EmitAsync(
                                    destination,
                                    pending.AsMemory(0, payloadBytes),
                                    cancellationToken)
                                .ConfigureAwait(false);
                        }

                        var leftoverLength = pendingLength - consumedBytes;
                        if (leftoverLength > leftoverBuffer.Length)
                        {
                            throw new InvalidOperationException("leftover-buffer-too-small");
                        }

                        if (leftoverLength > 0)
                        {
                            pending.AsSpan(consumedBytes, leftoverLength).CopyTo(leftoverBuffer.Span);
                        }

                        return leftoverLength;
                    }

                    var emit = pendingLength > lookbehind
                        ? pendingLength - lookbehind
                        : 0;
                    if (emit > 0)
                    {
                        await EmitAsync(
                                destination,
                                pending.AsMemory(0, emit),
                                cancellationToken)
                            .ConfigureAwait(false);
                        Buffer.BlockCopy(pending, emit, pending, 0, pendingLength - emit);
                        pendingLength -= emit;
                        atArticleStart = false;
                    }
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(pending);
            }
        }

        private static async ValueTask EmitAsync(
            Stream destination,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken)
        {
            if (payload.IsEmpty)
            {
                return;
            }

            // Prefer sync Write for PooledGrowingWriteStream (completes synchronously).
            if (destination is Segments.PooledGrowingWriteStream)
            {
                destination.Write(payload.Span);
                return;
            }

            await destination.WriteAsync(payload, cancellationToken).ConfigureAwait(false);
        }

        private static void EnsurePendingCapacity(ref byte[] pending, int used, int additional)
        {
            var required = used + additional;
            if (required <= pending.Length)
            {
                return;
            }

            var grown = ArrayPool<byte>.Shared.Rent(Math.Max(pending.Length * 2, required));
            Buffer.BlockCopy(pending, 0, grown, 0, used);
            ArrayPool<byte>.Shared.Return(pending);
            pending = grown;
        }
    }
}
