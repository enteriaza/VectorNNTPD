using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>In-memory presence stub for <c>cache.requests</c> RPC tests (no segment I/O).</summary>
    internal sealed class PresenceHotArticleStore : IHotArticleStore
    {
        /// <summary>
        /// Set of message-id digests treated as present.
        /// </summary>
        private readonly HashSet<HashedMessageId> _present = [];
        /// <summary>
        /// Invocation counter for ContainsPublished.
        /// </summary>
        private int _containsCalls;
        /// <summary>
        /// 0/1 ready flag for IsReady.
        /// </summary>
        private int _ready = 1;

        /// <inheritdoc />
        public bool IsReady
        {
            get => Volatile.Read(ref _ready) == 1;
            set => Volatile.Write(ref _ready, value ? 1 : 0);
        }

        /// <summary>
        /// Supports ContainsPublishedCalls for the surrounding StorageService test.
        /// </summary>
        /// <param name="_containsCalls">The _containsCalls argument.</param>
        public int ContainsPublishedCalls => Volatile.Read(ref _containsCalls);

        /// <summary>
        /// Marks the message-id digest as present for ContainsPublished lookups.
        /// </summary>
        /// <param name="id">Hashed message-id digest under test.</param>
        public void Add(HashedMessageId id) => _present.Add(id);

        /// <inheritdoc />
        public bool ContainsPublished(HashedMessageId id)
        {
            Interlocked.Increment(ref _containsCalls);
            return IsReady && _present.Contains(id);
        }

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
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
