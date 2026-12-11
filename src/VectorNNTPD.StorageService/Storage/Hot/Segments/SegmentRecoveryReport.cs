namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Outcome of scanning segment files and rebuilding the in-memory index.</summary>
    /// <param name="SegmentFilesScanned">Number of segment files discovered.</param>
    /// <param name="RecordsAccepted">Complete valid records that entered the index (first-wins).</param>
    /// <param name="DuplicateRecordsSkipped">Valid records whose digest already had an index entry.</param>
    /// <param name="IncompleteTrailingBytes">Bytes ignored at the end of segments (truncated records).</param>
    /// <param name="CorruptSegments">Segment ids that stopped early due to mid-file corruption.</param>
    /// <param name="HighestSegmentId">Maximum segment id observed, or zero when empty.</param>
    /// <param name="Elapsed">Wall-clock recovery duration.</param>
    /// <param name="Notes">Non-secret diagnostic notes (corruption details, etc.).</param>
    public sealed record SegmentRecoveryReport(
        int SegmentFilesScanned,
        long RecordsAccepted,
        long DuplicateRecordsSkipped,
        long IncompleteTrailingBytes,
        IReadOnlyList<uint> CorruptSegments,
        uint HighestSegmentId,
        TimeSpan Elapsed,
        IReadOnlyList<string> Notes);
}
