using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// Authoritative durable SQLite index for published segments and article locators.
    /// </summary>
    /// <remarks>
    /// Normal StorageService startup loads the in-memory published index from this database only;
    /// it does not enumerate or parse published <c>.hsg</c> contents. Orphan published files without
    /// SQLite rows are left for an explicit offline <see cref="StorageIndexRebuilder"/> maintenance
    /// pass. Background reconciliation compares SQLite to disk read-only and does not call mutating
    /// members on this interface.
    /// </remarks>
    public interface IStorageSqliteIndex : IAsyncDisposable
    {
        /// <summary>True when the index is open and durability is enabled.</summary>
        /// <value><see langword="true"/> after a successful open when enabled.</value>
        bool IsOpen { get; }

        /// <summary>Resolved database path when open.</summary>
        /// <value>Absolute database path, or <see langword="null"/> when closed/disabled.</value>
        string? DatabasePath { get; }

        /// <summary>Opens or creates the database, applies schema, configures WAL.</summary>
        /// <param name="cancellationToken">Cancels open.</param>
        /// <returns>A completed task when open finishes (or when durability is disabled).</returns>
        Task OpenAsync(CancellationToken cancellationToken = default);

        /// <summary>
        /// After atomic hot <c>.hsg</c> publish: inserts the segment row and article rows
        /// (<c>INSERT OR IGNORE</c> for first-wins).
        /// </summary>
        /// <param name="segmentId">Published segment identity.</param>
        /// <param name="relativePath">Path relative to the hot root.</param>
        /// <param name="fileLengthBytes">Published file length.</param>
        /// <param name="articles">Article locators discovered at dump time.</param>
        /// <param name="utcNow">Commit timestamp.</param>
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
        /// <param name="segmentId">Segment identity.</param>
        /// <param name="jbodVolumeId">Cold volume id (<c>jbod-NNNN</c>).</param>
        /// <param name="relativePath">Path relative to the JBOD root.</param>
        /// <param name="fileLengthBytes">Published cold file length.</param>
        /// <param name="utcNow">Commit timestamp.</param>
        void CommitColdSegmentLocation(
            uint segmentId,
            string jbodVolumeId,
            string relativePath,
            long fileLengthBytes,
            DateTimeOffset utcNow);

        /// <summary>Marks a segment pending delete (new lookups must not resolve).</summary>
        /// <param name="segmentId">Segment to mark.</param>
        /// <param name="utcNow">Verification timestamp.</param>
        void MarkSegmentPendingDelete(uint segmentId, DateTimeOffset utcNow);

        /// <summary>
        /// Removes the segment and its articles after successful physical deletion.
        /// </summary>
        /// <param name="segmentId">Segment to remove.</param>
        void DeleteSegmentCascade(uint segmentId);

        /// <summary>
        /// Marks a segment missing when a mutating maintenance helper cannot find the file.
        /// Not used by read-only background discrepancy detection.
        /// </summary>
        /// <param name="segmentId">Segment to mark.</param>
        /// <param name="utcNow">Verification timestamp.</param>
        void MarkSegmentMissing(uint segmentId, DateTimeOffset utcNow);

        /// <summary>Loads all Published segment rows.</summary>
        /// <returns>Published segment rows; empty when closed.</returns>
        IReadOnlyList<IndexedSegmentRow> ListPublishedSegments();

        /// <summary>Loads all segment rows (any state).</summary>
        /// <returns>All segment rows; empty when closed.</returns>
        IReadOnlyList<IndexedSegmentRow> ListAllSegments();

        /// <summary>Maximum <c>segment_id</c> in the database (any state), or zero when empty.</summary>
        /// <returns>Highest segment id, or zero.</returns>
        uint GetMaxSegmentId();

        /// <summary>Looks up a segment row.</summary>
        /// <param name="segmentId">Segment identity.</param>
        /// <param name="row">Row when found.</param>
        /// <returns><see langword="true"/> when a row exists.</returns>
        bool TryGetSegment(uint segmentId, out IndexedSegmentRow row);

        /// <summary>Looks up an article when its segment is Published.</summary>
        /// <param name="key">BLAKE3-256 article identity.</param>
        /// <param name="row">Row when found under a Published segment.</param>
        /// <returns><see langword="true"/> when a Published locator exists.</returns>
        bool TryGetArticle(HashedMessageId key, out IndexedArticleRow row);

        /// <summary>Enumerates articles for a segment (any install state).</summary>
        /// <param name="segmentId">Owning segment.</param>
        /// <returns>Article rows for the segment; empty when closed.</returns>
        IReadOnlyList<IndexedArticleRow> ListArticlesForSegment(uint segmentId);

        /// <summary>
        /// Enumerates Published article locators for rebuilding the in-memory cache (first-wins order).
        /// Prefer <see cref="CountPublishedArticles"/> + <see cref="ForEachPublishedArticle"/> for large indexes.
        /// </summary>
        /// <returns>Published locators; empty when closed.</returns>
        IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> ListPublishedArticleEntries();

        /// <summary>Count of article rows whose segment is Published.</summary>
        /// <returns>Published article count; zero when closed.</returns>
        long CountPublishedArticles();

        /// <summary>
        /// Streams published article locators without buffering the full result set.
        /// Returns the number of rows visited.
        /// </summary>
        /// <param name="visitor">
        /// Invoked per published article with key, segment id, record offset, and payload length.
        /// </param>
        /// <returns>Number of rows visited.</returns>
        long ForEachPublishedArticle(Action<HashedMessageId, uint, long, int> visitor);

        /// <summary>
        /// Inserts a recovered published segment + articles when the file exists but the DB lacks rows.
        /// Used by explicit offline rebuild / maintenance import — not by normal startup.
        /// </summary>
        /// <param name="segment">Segment row to upsert.</param>
        /// <param name="articles">Article locators from a segment file scan.</param>
        void CommitRecoveredPublishedSegment(
            IndexedSegmentRow segment,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles);
    }
}
