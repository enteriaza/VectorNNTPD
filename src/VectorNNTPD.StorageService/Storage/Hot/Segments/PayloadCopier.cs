namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Copies article payload octets into a segment record destination.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The framed publish path requires a durable copy into the active segment buffer: callers may reuse
    /// or mutate their source after <c>PublishAsync</c> returns, and dump/retrieval read the segment buffer.
    /// Ownership transfer of caller memory is therefore not permitted.
    /// </para>
    /// <para>
    /// Measured alternatives on 750 KiB into a LOH-backed segment at production payload offsets
    /// (<c>Span.CopyTo</c>, <c>Buffer.MemoryCopy</c>, <c>Unsafe.CopyBlockUnaligned</c>,
    /// <c>Buffer.BlockCopy</c>) were equivalent within noise (~16 GiB/s). Absolute destination offsets
    /// that happen to land on highly favourable alignments looked faster in isolation, but record
    /// layout places payloads at varying offsets (segment header 64 + record header 48 + prior
    /// records). Changing the persistent layout for alignment is out of scope for this optimisation.
    /// </para>
    /// <para>
    /// Implementation uses <see cref="ReadOnlySpan{T}.CopyTo"/> (no unsafe, no intermediate buffer).
    /// </para>
    /// </remarks>
    internal static class PayloadCopier
    {
        /// <summary>
        /// Copies <paramref name="source"/> into <paramref name="destination"/> (exact length).
        /// </summary>
        /// <param name="source">Payload octets to persist.</param>
        /// <param name="destination">Destination span; must be at least <paramref name="source"/>.Length.</param>
        public static void Copy(ReadOnlySpan<byte> source, Span<byte> destination)
        {
            if (destination.Length < source.Length)
            {
                throw new ArgumentException("Destination shorter than source.", nameof(destination));
            }

            if (source.Length == 0)
            {
                return;
            }

            source.CopyTo(destination);
        }
    }
}
