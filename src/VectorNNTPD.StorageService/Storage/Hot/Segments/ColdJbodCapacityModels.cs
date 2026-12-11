namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Per-JBOD cold capacity snapshot for diagnostics.</summary>
    /// <param name="VolumeId">Logical JBOD volume id.</param>
    /// <param name="JbodPath">Configured destination path.</param>
    /// <param name="VolumeCapacityBytes">Filesystem total from the capacity probe.</param>
    /// <param name="MaxFillPercent">Policy fill percent (80).</param>
    /// <param name="MaximumColdBytes">Policy ceiling.</param>
    /// <param name="ColdSegmentBytes">Published cold <c>.hsg</c> bytes (incl. pending-delete).</param>
    /// <param name="TemporaryMigrationBytes">Observed <c>.mig.tmp</c> bytes on this JBOD.</param>
    /// <param name="PendingDeleteBytes">Cold bytes tombstoned but not yet deleted.</param>
    /// <param name="ReservedBytes">Bytes reserved for in-flight migrations to this JBOD.</param>
    /// <param name="AccountedBytes">Segment + temp + reserved (pending included in segment).</param>
    /// <param name="FilesystemAvailableBytes">Probe free space.</param>
    /// <param name="SegmentCount">Published cold segments on this JBOD.</param>
    /// <param name="EvictionCount">Successful cold evictions on this JBOD (process lifetime).</param>
    /// <param name="OldestSegmentId">Oldest cold segment id when any exist.</param>
    /// <param name="AtCapacity">True when accounted usage has reached the policy ceiling.</param>
    public readonly record struct ColdJbodCapacitySnapshot(
        string VolumeId,
        string JbodPath,
        long VolumeCapacityBytes,
        int MaxFillPercent,
        long MaximumColdBytes,
        long ColdSegmentBytes,
        long TemporaryMigrationBytes,
        long PendingDeleteBytes,
        long ReservedBytes,
        long AccountedBytes,
        long FilesystemAvailableBytes,
        int SegmentCount,
        long EvictionCount,
        uint? OldestSegmentId,
        bool AtCapacity);

    /// <summary>Outcome of attempting to reserve cold capacity for a migration write.</summary>
    public readonly record struct ColdCapacityAcquireResult(
        bool Succeeded,
        string Reason,
        string Detail,
        ColdCapacityReservation? Reservation,
        ColdJbodCapacitySnapshot Snapshot);

    /// <summary>Held reservation against one JBOD's 80% cold budget.</summary>
    /// <param name="VolumeId">Destination volume.</param>
    /// <param name="JbodPath">Destination path.</param>
    /// <param name="ReservedBytes">Bytes reserved for the in-flight copy.</param>
    /// <param name="VolumeCapacityBytes">Filesystem total used for the ceiling.</param>
    /// <param name="MaximumColdBytes">Policy ceiling at acquire time.</param>
    public readonly record struct ColdCapacityReservation(
        string VolumeId,
        string JbodPath,
        long ReservedBytes,
        long VolumeCapacityBytes,
        long MaximumColdBytes);

    /// <summary>One published cold segment on a JBOD (inventory entry).</summary>
    /// <param name="SegmentId">Segment id (oldest-first order key).</param>
    /// <param name="Path">Cold <c>.hsg</c> path.</param>
    /// <param name="Length">Physical file length counted toward usage.</param>
    /// <param name="VolumeId">Owning JBOD volume id.</param>
    public readonly record struct ColdSegmentVictim(
        uint SegmentId,
        string Path,
        long Length,
        string VolumeId);
}
