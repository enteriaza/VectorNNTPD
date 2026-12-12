namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Stand-in used when the listener is constructed without a ready hot store (tests / not ready).
    /// </summary>
    /// <remarks>
    /// Always reports not ready. Presence checks miss; publish and open return
    /// <see cref="HotArticlePublishStatus.Unavailable"/> /
    /// <see cref="HotArticleOpenStatus.Unavailable"/> without I/O.
    /// </remarks>
    internal sealed class UnavailableHotArticleStore : IHotArticleStore
    {
        /// <summary>Shared singleton instance.</summary>
        /// <value>The process-wide unavailable stand-in.</value>
        public static UnavailableHotArticleStore Instance { get; } = new();

        /// <inheritdoc />
        public bool IsReady => false;

        /// <inheritdoc />
        public bool ContainsPublished(HashedMessageId id) => false;

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(
                new HotArticlePublishResult(HotArticlePublishStatus.Unavailable, null, 0, "hot-store-unavailable"));

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(
                new HotArticlePublishResult(HotArticlePublishStatus.Unavailable, null, 0, "hot-store-unavailable"));

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(
                new HotArticlePublishResult(HotArticlePublishStatus.Unavailable, null, 0, "hot-store-unavailable"));

        /// <inheritdoc />
        public ValueTask<HotArticleOpenResult> OpenReadAsync(
            HashedMessageId id,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(new HotArticleOpenResult(HotArticleOpenStatus.Unavailable, null, null));
    }
}
