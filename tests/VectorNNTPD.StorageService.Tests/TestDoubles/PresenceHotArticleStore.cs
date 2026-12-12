using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>In-memory presence stub for <c>cache.requests</c> RPC tests (no segment I/O).</summary>
    internal sealed class PresenceHotArticleStore : IHotArticleStore
    {
        private readonly HashSet<HashedMessageId> _present = [];
        private int _containsCalls;
        private int _ready = 1;

        public bool IsReady
        {
            get => Volatile.Read(ref _ready) == 1;
            set => Volatile.Write(ref _ready, value ? 1 : 0);
        }

        public int ContainsPublishedCalls => Volatile.Read(ref _containsCalls);

        public void Add(HashedMessageId id) => _present.Add(id);

        public bool ContainsPublished(HashedMessageId id)
        {
            Interlocked.Increment(ref _containsCalls);
            return IsReady && _present.Contains(id);
        }

        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Stream content,
            long? knownLength,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            Func<Stream, CancellationToken, ValueTask> writeContent,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask<HotArticlePublishResult> PublishAsync(
            HashedMessageId id,
            ReadOnlyMemory<byte> stuffedPayload,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public ValueTask<HotArticleOpenResult> OpenReadAsync(
            HashedMessageId id,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }
}
