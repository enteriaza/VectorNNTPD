namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Production NVMe hot-tier article store keyed by <see cref="HashedMessageId"/>.
    /// Implemented by <see cref="Segments.MemoryDumpSegmentStore"/>.
    /// </summary>
    /// <remarks>
    /// After readiness, presence and <c>ARTICLE</c> serving use the in-memory published index only.
    /// SQLite is the durable authoritative index loaded at open; it is not queried on the hot
    /// TAKETHIS / ARTICLE path. Stored article octets use
    /// <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/>.
    /// </remarks>
    public interface IHotArticleStore
    {
        /// <summary>Whether the store has completed startup initialization and is ready for I/O.</summary>
        /// <value><see langword="true"/> after successful open; otherwise <see langword="false"/>.</value>
        bool IsReady { get; }

        /// <summary>
        /// Returns <see langword="true"/> when <paramref name="id"/> is present in the in-memory
        /// published article index. Lock-free; never queries SQLite, the filesystem, or volume health.
        /// </summary>
        /// <param name="id">BLAKE3-256 article identity.</param>
        /// <returns>
        /// <see langword="true"/> when the key is indexed (live unpublished RAM, published hot, or
        /// published cold); <see langword="false"/> when absent or the store is not ready.
        /// </returns>
        /// <remarks>
        /// <para>
        /// Index install happens at TAKETHIS record commit, before <c>.hsg</c> dump and SQLite commit.
        /// Pending-delete segments are already unindexed.
        /// </para>
        /// <para>
        /// A positive result is <strong>RAM-index presence</strong> for <c>cache.requests</c>, not a
        /// guarantee that a subsequent <see cref="OpenReadAsync"/> / ARTICLE will succeed. When the
        /// only physical copy is on a missing or unreadable path, the first failed disk open unindexes
        /// the segment; later presence lookups return <see langword="false"/>. An unrelated Failed
        /// JBOD volume does not clear presence for RAM or other healthy tiers.
        /// </para>
        /// </remarks>
        bool ContainsPublished(HashedMessageId id);

        /// <summary>
        /// Publishes article bytes from <paramref name="content"/> under <paramref name="id"/>.
        /// Streams content; does not require the full article buffered in memory by the caller.
        /// </summary>
        /// <param name="id">BLAKE3-256 article identity.</param>
        /// <param name="content">
        /// Readable stream of <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> octets
        /// (terminator omitted). The store does not dispose the stream.
        /// </param>
        /// <param name="knownLength">Optional content length hint; <see langword="null"/> when unknown.</param>
        /// <param name="cancellationToken">Cancels publish.</param>
        /// <returns>Terminal publish status and locator when applicable.</returns>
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
        /// <returns>Terminal publish status and locator when applicable.</returns>
        ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken);

        /// <summary>
        /// Publishes an already-framed opaque stuffed payload (terminator omitted) under <paramref name="id"/>.
        /// </summary>
        /// <param name="id">BLAKE3-256 article identity.</param>
        /// <param name="stuffedPayload">
        /// <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> octets; terminator omitted.
        /// </param>
        /// <param name="cancellationToken">Cancels publish.</param>
        /// <returns>Terminal publish status and locator when applicable.</returns>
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
        /// <param name="id">BLAKE3-256 article identity.</param>
        /// <param name="cancellationToken">Cancels the open.</param>
        /// <returns>
        /// Open outcome; when <see cref="HotArticleOpenStatus.Found"/>, the caller owns
        /// <see cref="HotArticleOpenResult.Stream"/>.
        /// </returns>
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
