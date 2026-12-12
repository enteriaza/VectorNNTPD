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
        /// A hit covers live unpublished RAM segments as well as published hot and cold locations.
        /// Index install happens at TAKETHIS record commit, before <c>.hsg</c> dump and SQLite commit.
        /// Pending-delete segments are already unindexed. Returns <see langword="false"/> when not ready.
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
        /// Opens an article for sequential asynchronous reading from whichever tier currently holds it:
        /// live RAM (active/sealed/dumping), published hot NVMe, or published cold JBOD.
        /// </summary>
        /// <remarks>
        /// Resolves identity via the in-memory index only (no SQLite on this path). Prefer cold map,
        /// then hot disk, then live buffer with reader-ref protection. Returns
        /// <see cref="HotArticleOpenStatus.NotFound"/>, <see cref="HotArticleOpenStatus.Unavailable"/>,
        /// or <see cref="HotArticleOpenStatus.StorageError"/> without conflating those outcomes.
        /// Does not consult <c>StorageVolumeIoGate</c>: availability is path-specific (lease + open);
        /// cold filesystem faults map to <see cref="HotArticleOpenStatus.Unavailable"/> and hot
        /// filesystem faults to <see cref="HotArticleOpenStatus.StorageError"/>. An unrelated failed
        /// JBOD volume does not affect RAM or other healthy tiers.
        /// </remarks>
        ValueTask<HotArticleOpenResult> OpenReadAsync(HashedMessageId id, CancellationToken cancellationToken);
    }
}
