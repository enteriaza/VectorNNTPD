namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Measured cost of <see cref="MemoryDumpSegmentStore.OpenAsync"/> for diagnostics and tests.
    /// Normal SQLite-backed startup must open zero published <c>.hsg</c> files.
    /// </summary>
    /// <param name="LoadedFromSqlite">
    /// True when published article/segment state was loaded from SQLite (no content scan).
    /// </param>
    /// <param name="SqliteLoadDuration">Time spent opening SQLite and loading published rows.</param>
    /// <param name="PublishedSegmentRowsLoaded">Published segment rows loaded from SQLite.</param>
    /// <param name="ArticleRowsLoaded">Published article locators loaded into the RAM cache.</param>
    /// <param name="HsgFilesOpened">Published <c>.hsg</c> files opened for read during startup.</param>
    /// <param name="SegmentBytesRead">Bytes read from published segment files during startup.</param>
    /// <param name="HotDirectoryEnumerationsForArticleIndex">
    /// Hot <c>*.hsg</c> directory enumerations used to rebuild article indexes (must be 0 with SQLite).
    /// </param>
    /// <param name="ColdDirectoryEnumerationsForArticleIndex">
    /// Cold <c>*.hsg</c> directory enumerations used to rebuild article indexes (must be 0 with SQLite).
    /// </param>
    /// <param name="OpenDuration">Wall-clock duration of <c>OpenAsync</c>.</param>
    public readonly record struct SegmentStoreStartupMetrics(
        bool LoadedFromSqlite,
        TimeSpan SqliteLoadDuration,
        int PublishedSegmentRowsLoaded,
        int ArticleRowsLoaded,
        int HsgFilesOpened,
        long SegmentBytesRead,
        int HotDirectoryEnumerationsForArticleIndex,
        int ColdDirectoryEnumerationsForArticleIndex,
        TimeSpan OpenDuration);
}
