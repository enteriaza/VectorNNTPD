using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Feed-session test double that returns a scripted <see cref="HotArticleOpenResult"/> for ARTICLE.
    /// </summary>
    internal sealed class ScriptableOpenHotArticleStore : IHotArticleStore
    {
        /// <summary>
        /// Scripted OpenReadAsync result.
        /// </summary>
        private HotArticleOpenResult _openResult =
            new(HotArticleOpenStatus.NotFound, null, null);

        /// <summary>
        /// Invocation counter for OpenReadAsync.
        /// </summary>
        private int _openCalls;

        /// <inheritdoc />
        public bool IsReady { get; set; } = true;

        /// <summary>Number of <see cref="OpenReadAsync"/> invocations.</summary>
        public int OpenReadCalls => Volatile.Read(ref _openCalls);

        /// <summary>Configures the next <see cref="OpenReadAsync"/> outcome.</summary>
        public void SetOpenResult(HotArticleOpenResult result) => _openResult = result;

        /// <inheritdoc />
        public bool ContainsPublished(HashedMessageId id) => IsReady;

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        /// <inheritdoc />
        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        /// <inheritdoc />
        public ValueTask<HotArticleOpenResult> OpenReadAsync(
            HashedMessageId id,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _openCalls);
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(_openResult);
        }
    }
}
