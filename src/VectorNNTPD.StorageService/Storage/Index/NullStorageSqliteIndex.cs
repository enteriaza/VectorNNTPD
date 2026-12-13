using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// No-op index used when <c>StorageServer:ArticleDB:Enabled</c> is false (tests / durability disabled).
    /// </summary>
    /// <remarks>
    /// Always reports closed. Mutating methods are no-ops; queries return empty / not-found.
    /// When this stand-in is registered, normal datastore open cannot load from SQLite and may
    /// fall back to a hot-directory scan suitable only for unit tests — not production startup.
    /// </remarks>
    public sealed class NullStorageSqliteIndex : IStorageSqliteIndex
    {
        /// <inheritdoc />
        public bool IsOpen => false;

        /// <inheritdoc />
        public string? DatabasePath => null;

        /// <inheritdoc />
        public Task OpenAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        /// <inheritdoc />
        public void CommitHotSegmentPublished(
            uint segmentId,
            string relativePath,
            long fileLengthBytes,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles,
            DateTimeOffset utcNow)
        {
        }

        /// <inheritdoc />
        public void CommitColdSegmentLocation(
            uint segmentId,
            string jbodVolumeId,
            string relativePath,
            long fileLengthBytes,
            DateTimeOffset utcNow)
        {
        }

        /// <inheritdoc />
        public void MarkSegmentPendingDelete(uint segmentId, DateTimeOffset utcNow)
        {
        }

        /// <inheritdoc />
        public void DeleteSegmentCascade(uint segmentId)
        {
        }

        /// <inheritdoc />
        public void MarkSegmentMissing(uint segmentId, DateTimeOffset utcNow)
        {
        }

        /// <inheritdoc />
        public IReadOnlyList<IndexedSegmentRow> ListPublishedSegments() => [];

        /// <inheritdoc />
        public IReadOnlyList<IndexedSegmentRow> ListAllSegments() => [];

        /// <inheritdoc />
        public uint GetMaxSegmentId() => 0;

        /// <inheritdoc />
        public bool TryGetSegment(uint segmentId, out IndexedSegmentRow row)
        {
            row = default;
            return false;
        }

        /// <inheritdoc />
        public bool TryGetArticle(HashedMessageId key, out IndexedArticleRow row)
        {
            row = default;
            return false;
        }

        /// <inheritdoc />
        public IReadOnlyList<IndexedArticleRow> ListArticlesForSegment(uint segmentId) => [];

        /// <inheritdoc />
        public IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> ListPublishedArticleEntries() => [];

        /// <inheritdoc />
        public long CountPublishedArticles() => 0;

        /// <inheritdoc />
        public long ForEachPublishedArticle(Action<HashedMessageId, uint, long, int> visitor)
        {
            ArgumentNullException.ThrowIfNull(visitor);
            return 0;
        }

        /// <inheritdoc />
        public void CommitRecoveredPublishedSegment(
            IndexedSegmentRow segment,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles)
        {
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
