using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Delegates to an inner <see cref="IHotArticleStore"/> while allowing tests to force
    /// <see cref="PublishAsync(HashedMessageId, ReadOnlyMemory{byte}, CancellationToken)"/> faults.
    /// </summary>
    internal sealed class ControllablePublishHotArticleStore : IHotArticleStore
    {
        /// <summary>
        /// Inner store that receives delegated calls.
        /// </summary>
        private readonly IHotArticleStore _inner;
        /// <summary>
        /// Optional framed-publish override callback.
        /// </summary>
        private Func<int, HashedMessageId, ReadOnlyMemory<byte>, CancellationToken, ValueTask<HotArticlePublishResult>>?
            _publishOverride;
        /// <summary>
        /// Invocation counter for framed PublishAsync.
        /// </summary>
        private int _publishCalls;

        /// <summary>
        /// Creates a ControllablePublishHotArticleStore instance for the surrounding test scenario.
        /// </summary>
        /// <param name="inner">Inner store that receives delegated calls.</param>
        public ControllablePublishHotArticleStore(IHotArticleStore inner)
        {
            ArgumentNullException.ThrowIfNull(inner);
            _inner = inner;
        }

        /// <inheritdoc />
        public bool IsReady => _inner.IsReady;

        /// <summary>
        /// Supports PublishCalls for the surrounding StorageService test.
        /// </summary>
        /// <param name="_publishCalls">The _publishCalls argument.</param>
        public int PublishCalls => Volatile.Read(ref _publishCalls);

        /// <summary>
        /// When set, replaces the framed-payload publish path. The first argument is the 1-based publish call index.
        /// Clear to resume delegating to the inner store.
        /// </summary>
        public Func<int, HashedMessageId, ReadOnlyMemory<byte>, CancellationToken, ValueTask<HotArticlePublishResult>>?
            PublishOverride
        {
            get => _publishOverride;
            set => _publishOverride = value;
        }

        /// <inheritdoc />
        public bool ContainsPublished(HashedMessageId id) => _inner.ContainsPublished(id);

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken) =>
            _inner.PublishAsync(id, content, knownLength, cancellationToken);

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken) =>
            _inner.PublishAsync(id, writeContent, cancellationToken);

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken)
        {
            var call = Interlocked.Increment(ref _publishCalls);
            var overridePublish = _publishOverride;
            if (overridePublish is not null)
            {
                return overridePublish(call, id, stuffedPayload, cancellationToken);
            }

            return _inner.PublishAsync(id, stuffedPayload, cancellationToken);
        }

        /// <summary>Publishes through the inner store, ignoring any active override.</summary>
        public ValueTask<HotArticlePublishResult> PublishThroughInnerAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken) =>
            _inner.PublishAsync(id, stuffedPayload, cancellationToken);

        /// <inheritdoc />
        public ValueTask<HotArticleOpenResult> OpenReadAsync(
            HashedMessageId id,
            CancellationToken cancellationToken) =>
            _inner.OpenReadAsync(id, cancellationToken);
    }
}
