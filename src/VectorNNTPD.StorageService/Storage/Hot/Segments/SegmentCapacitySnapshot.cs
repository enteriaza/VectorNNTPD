namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Point-in-time capacity accounting for the hot segment store.</summary>
    /// <param name="SegmentBytesAllocated">Sum of segment file lengths on disk.</param>
    /// <param name="PayloadBytes">Sum of indexed payload lengths.</param>
    /// <param name="RecordOverheadBytes">Indexed record overhead (header+trailer × count).</param>
    /// <param name="IndexedArticleCount">Number of authoritative index entries.</param>
    /// <param name="ActiveSegmentUnusedBytes">
    /// Soft unused capacity in active writers (<c>max(0, MaxSegmentBytes − length)</c> summed).
    /// </param>
    /// <param name="LogicalMaxBytes">Configured logical ceiling.</param>
    /// <param name="RemainingLogicalBytes">
    /// <c>max(0, LogicalMaxBytes − SegmentBytesAllocated)</c>.
    /// </param>
    public readonly record struct SegmentCapacitySnapshot(
        long SegmentBytesAllocated,
        long PayloadBytes,
        long RecordOverheadBytes,
        long IndexedArticleCount,
        long ActiveSegmentUnusedBytes,
        long LogicalMaxBytes,
        long RemainingLogicalBytes);
}
