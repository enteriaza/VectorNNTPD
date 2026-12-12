namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Production NVMe hot-tier article store keyed by <see cref="HashedMessageId"/>.
    /// Implemented by <see cref="Segments.MemoryDumpSegmentStore"/>.
    /// </summary>
    public interface IHotArticleStore
    {
        /// <summary>Whether the store has completed startup initialization and is ready for I/O.</summary>
        bool IsReady { get; }

        /// <summary>
        /// Returns <see langword="true"/> when <paramref name="id"/> is present in the in-memory
        /// published article index. Lock-free; never queries SQLite or the filesystem.
        /// </summary>
        /// <remarks>
        /// Pending-delete and missing segments have already been removed from the index, so a hit
        /// means the article maps to a currently published, readable segment location (hot or cold).
        /// Returns <see langword="false"/> when the store is not ready.
        /// </remarks>
        bool ContainsPublished(HashedMessageId id);

        /// <summary>
        /// Publishes article bytes from <paramref name="content"/> under <paramref name="id"/>.
        /// Streams content; does not require the full article buffered in memory by the caller.
        /// </summary>
        ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken);

        /// <summary>
        /// Publishes by writing article octets directly into the store's active segment buffer.
        /// </summary>
        /// <param name="id">BLAKE3-256 article identity.</param>
        /// <param name="writeContent">
        /// Writes the complete article payload (<see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/>:
        /// stuffed octets, terminator omitted) to the provided stream. The store owns the stream
        /// lifetime; the callback must not dispose it. Byte count is observed via stream position.
        /// </param>
        /// <param name="cancellationToken">Cancels publish.</param>
        ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken);

        /// <summary>
        /// Publishes an already-framed opaque stuffed payload (terminator omitted) under <paramref name="id"/>.
        /// </summary>
        /// <remarks>
        /// Preferred TAKETHIS path after pipe framing has detached owned wire octets from the session RX task.
        /// </remarks>
        ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken);

        /// <summary>
        /// Opens a published article for sequential asynchronous reading
        /// (active memory, sealed memory, or published disk segment).
        /// </summary>
        ValueTask<HotArticleOpenResult> OpenReadAsync(HashedMessageId id, CancellationToken cancellationToken);
    }
}
