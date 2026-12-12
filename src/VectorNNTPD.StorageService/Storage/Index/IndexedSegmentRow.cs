namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>Durable segment location row in the authoritative SQLite index.</summary>
    /// <param name="SegmentId">Existing uint segment identity.</param>
    /// <param name="StorageVolumeId">
    /// Logical volume id: <see cref="StorageIndexConstants.HotVolumeId"/> for the NVMe root, or a
    /// <c>jbod-NNNN</c> id.
    /// </param>
    /// <param name="Tier">Hot or Cold.</param>
    /// <param name="RelativePath">
    /// Path relative to the volume root (hot: <c>seg-….hsg</c>; cold: <c>{shard}/seg-….hsg</c>).
    /// </param>
    /// <param name="FileName">Published file name.</param>
    /// <param name="FileLengthBytes">Published file length.</param>
    /// <param name="State">Lifecycle state.</param>
    /// <param name="CreatedUtc">First index insertion time.</param>
    /// <param name="PublishedUtc">Last successful publish/location commit.</param>
    /// <param name="LastVerifiedUtc">
    /// Last mutating maintenance verification timestamp when recorded; read-only background
    /// discrepancy detection does not update this field.
    /// </param>
    public readonly record struct IndexedSegmentRow(
        uint SegmentId,
        string StorageVolumeId,
        IndexedStorageTier Tier,
        string RelativePath,
        string FileName,
        long FileLengthBytes,
        IndexedSegmentState State,
        DateTimeOffset CreatedUtc,
        DateTimeOffset PublishedUtc,
        DateTimeOffset? LastVerifiedUtc);
}
