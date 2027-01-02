namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Classified rebuild attempt outcome. Open is published only for <see cref="Completed"/>.</summary>
    public enum OverviewLocatorRebuildStatus
    {
        /// <summary>The shard was verified and transitioned to Open.</summary>
        Completed = 1,

        /// <summary>The attempt failed and the shard remains unavailable.</summary>
        Failed = 2,

        /// <summary>The caller cancelled the attempt. The shard remains unavailable.</summary>
        Cancelled = 3,

        /// <summary>The outcome is unknown. The shard remains unavailable.</summary>
        Indeterminate = 4,
    }

    /// <summary>Observable rebuild progress that does not expose mutable coordinator state.</summary>
    /// <param name="ShardId">Target shard identity.</param>
    /// <param name="Generation">Generation observed when the attempt started.</param>
    /// <param name="Phase">Current rebuild phase name.</param>
    /// <param name="PartitionsEnumerated">Authoritative partitions enumerated so far.</param>
    /// <param name="PartitionsVerified">Partitions whose memberships were read and rechecked.</param>
    /// <param name="ReferencesReconstructed">Unique membership references written to staging.</param>
    /// <param name="DuplicateReferences">Identical duplicate references collapsed.</param>
    /// <param name="Status">Null while the attempt is running.</param>
    public sealed record OverviewLocatorRebuildProgress(
        ulong ShardId,
        ulong Generation,
        string Phase,
        int PartitionsEnumerated,
        int PartitionsVerified,
        int ReferencesReconstructed,
        int DuplicateReferences,
        OverviewLocatorRebuildStatus? Status);

    /// <summary>Final rebuild result.</summary>
    /// <param name="ShardId">Target shard identity.</param>
    /// <param name="Status">Classified outcome.</param>
    /// <param name="Generation">Generation observed for the attempt.</param>
    /// <param name="PartitionsEnumerated">Authoritative partitions enumerated.</param>
    /// <param name="PartitionsVerified">Partitions verified.</param>
    /// <param name="ReferencesReconstructed">Unique reconstructed references.</param>
    /// <param name="DuplicateReferences">Identical duplicates collapsed.</param>
    /// <param name="FailureReason">Bounded reason. Empty on success. Never includes filesystem paths or Message-IDs.</param>
    public sealed record OverviewLocatorRebuildResult(
        ulong ShardId,
        OverviewLocatorRebuildStatus Status,
        ulong Generation,
        int PartitionsEnumerated,
        int PartitionsVerified,
        int ReferencesReconstructed,
        int DuplicateReferences,
        string FailureReason);

    /// <summary>Documented rebuild interruption points used by crash-recovery tests.</summary>
    internal enum LocatorRebuildCheckpoint
    {
        /// <summary>Shard is unavailable and fenced. Staging does not yet exist.</summary>
        BeforeStagingCreated = 1,

        /// <summary>Staging directory exists and the empty log is being created.</summary>
        DuringSegmentCreation = 2,

        /// <summary>Membership frames are being appended.</summary>
        DuringFrameAppend = 3,

        /// <summary>Frames were appended and the covering flush has not completed.</summary>
        AfterAppendBeforeFlush = 4,

        /// <summary>Staging was flushed. Inventory scan is incomplete.</summary>
        AfterFlushBeforeInventoryComplete = 5,

        /// <summary>Inventory scan finished. Verification has not started.</summary>
        AfterInventoryBeforeValidation = 6,

        /// <summary>Verification succeeded. Authoritative publication has not started.</summary>
        AfterValidationBeforePublication = 7,

        /// <summary>Authoritative directory replacement is in progress.</summary>
        DuringStoragePublication = 8,

        /// <summary>Replacement storage is published. Catalogue state is still Rebuilding.</summary>
        AfterPublicationBeforeOpen = 9,

        /// <summary>Catalogue is Open. The caller has not yet received success.</summary>
        AfterOpenBeforeSuccess = 10,
    }

    /// <summary>Test seam that can interrupt rebuild at a documented boundary.</summary>
    internal interface ILocatorRebuildObserver
    {
        /// <summary>Observes one rebuild checkpoint.</summary>
        /// <param name="checkpoint">Boundary reached.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the observer returns.</returns>
        Task OnCheckpointAsync(LocatorRebuildCheckpoint checkpoint, CancellationToken cancellationToken);
    }
}
