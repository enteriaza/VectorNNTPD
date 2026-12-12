using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// Authoritative durable SQLite index for published segments and article locators.
    /// </summary>
    public interface IStorageSqliteIndex : IAsyncDisposable
    {
        /// <summary>True when the index is open and durability is enabled.</summary>
        bool IsOpen { get; }

        /// <summary>Resolved database path when open.</summary>
        string? DatabasePath { get; }

        /// <summary>Opens or creates the database, applies schema, configures WAL.</summary>
        Task OpenAsync(CancellationToken cancellationToken = default);

        /// <summary>
        /// After atomic hot <c>.hsg</c> publish: inserts the segment row and article rows
        /// (<c>INSERT OR IGNORE</c> for first-wins).
        /// </summary>
        void CommitHotSegmentPublished(
            uint segmentId,
            string relativePath,
            long fileLengthBytes,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles,
            DateTimeOffset utcNow);

        /// <summary>
        /// After successful cold publish: updates the authoritative segment location.
        /// Article rows are unchanged.
        /// </summary>
        void CommitColdSegmentLocation(
            uint segmentId,
            string jbodVolumeId,
            string relativePath,
            long fileLengthBytes,
            DateTimeOffset utcNow);

        /// <summary>Marks a segment pending delete (new lookups must not resolve).</summary>
        void MarkSegmentPendingDelete(uint segmentId, DateTimeOffset utcNow);

        /// <summary>
        /// Removes the segment and its articles after successful physical deletion.
        /// </summary>
        void DeleteSegmentCascade(uint segmentId);

        /// <summary>Marks a segment missing when the file cannot be found at reconciliation.</summary>
        void MarkSegmentMissing(uint segmentId, DateTimeOffset utcNow);

        /// <summary>Loads all Published segment rows.</summary>
        IReadOnlyList<IndexedSegmentRow> ListPublishedSegments();

        /// <summary>Loads all segment rows (any state).</summary>
        IReadOnlyList<IndexedSegmentRow> ListAllSegments();

        /// <summary>Maximum <c>segment_id</c> in the database (any state), or zero when empty.</summary>
        uint GetMaxSegmentId();

        /// <summary>Looks up a segment row.</summary>
        bool TryGetSegment(uint segmentId, out IndexedSegmentRow row);

        /// <summary>Looks up an article when its segment is Published.</summary>
        bool TryGetArticle(HashedMessageId key, out IndexedArticleRow row);

        /// <summary>Enumerates articles for a segment (any install state).</summary>
        IReadOnlyList<IndexedArticleRow> ListArticlesForSegment(uint segmentId);

        /// <summary>
        /// Enumerates Published article locators for rebuilding the in-memory cache (first-wins order).
        /// Prefer <see cref="CountPublishedArticles"/> + <see cref="ForEachPublishedArticle"/> for large indexes.
        /// </summary>
        IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> ListPublishedArticleEntries();

        /// <summary>Count of article rows whose segment is Published.</summary>
        long CountPublishedArticles();

        /// <summary>
        /// Streams published article locators without buffering the full result set.
        /// Returns the number of rows visited.
        /// </summary>
        long ForEachPublishedArticle(Action<HashedMessageId, uint, long, int> visitor);

        /// <summary>
        /// Inserts a recovered published segment + articles when the file exists but the DB lacks rows.
        /// </summary>
        void CommitRecoveredPublishedSegment(
            IndexedSegmentRow segment,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles);
    }
}
