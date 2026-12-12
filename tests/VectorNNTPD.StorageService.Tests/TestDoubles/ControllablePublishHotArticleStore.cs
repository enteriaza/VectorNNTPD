using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Delegates to an inner <see cref="IHotArticleStore"/> while allowing tests to force
    /// <see cref="PublishAsync(HashedMessageId, ReadOnlyMemory{byte}, CancellationToken)"/> faults.
    /// </summary>
    internal sealed class ControllablePublishHotArticleStore : IHotArticleStore
    {
        private readonly IHotArticleStore _inner;
        private Func<int, HashedMessageId, ReadOnlyMemory<byte>, CancellationToken, ValueTask<HotArticlePublishResult>>?
            _publishOverride;
        private int _publishCalls;

        public ControllablePublishHotArticleStore(IHotArticleStore inner)
        {
            ArgumentNullException.ThrowIfNull(inner);
            _inner = inner;
        }

        public bool IsReady => _inner.IsReady;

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

        public bool ContainsPublished(HashedMessageId id) => _inner.ContainsPublished(id);

        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken) =>
            _inner.PublishAsync(id, content, knownLength, cancellationToken);

        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken) =>
            _inner.PublishAsync(id, writeContent, cancellationToken);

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

        public ValueTask<HotArticleOpenResult> OpenReadAsync(
            HashedMessageId id,
            CancellationToken cancellationToken) =>
            _inner.OpenReadAsync(id, cancellationToken);
    }
}
