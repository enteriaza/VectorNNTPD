using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Production API that moves one physical locator shard to another registered OverviewDB server.
    /// </summary>
    /// <remarks>
    /// Movement preserves exact membership identities and article-number assignments. The catalogue
    /// ownership switch is the linearisation point. Staging files never prove completion.
    /// Cancellation after the switch never reverses ownership.
    /// </remarks>
    public interface IOverviewLocatorMovement
    {
        /// <summary>Starts or resumes movement of <paramref name="shardId"/> to <paramref name="destinationServerId"/>.</summary>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <param name="destinationServerId">Registered destination server.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The completed, failed, cancelled, or indeterminate outcome.</returns>
        Task<OverviewLocatorMoveResult> MoveAsync(
            ulong shardId,
            int destinationServerId,
            CancellationToken cancellationToken = default);

        /// <summary>Returns a snapshot of the current or last attempt for <paramref name="shardId"/>.</summary>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <returns>Progress when an attempt is known; otherwise <see langword="null"/>.</returns>
        OverviewLocatorMoveProgress? TryGetProgress(ulong shardId);

        /// <summary>Requests cancellation of an in-progress movement for <paramref name="shardId"/>.</summary>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <returns>
        /// <see langword="true"/> when cancellation was accepted before the ownership switch.
        /// <see langword="false"/> when there is no in-progress attempt or ownership has already switched.
        /// </returns>
        bool TryCancel(ulong shardId);

        /// <summary>Resumes unresolved local movement and destination-activation work after process start.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when recoverable movements have been inspected.</returns>
        Task RecoverAsync(CancellationToken cancellationToken = default);
    }

    /// <summary>Classified movement attempt outcome.</summary>
    public enum OverviewLocatorMoveStatus
    {
        /// <summary>Destination is the authoritative Open owner.</summary>
        Completed = 1,

        /// <summary>The attempt failed. The shard remains unavailable or was restored before the switch.</summary>
        Failed = 2,

        /// <summary>The caller cancelled before the ownership switch.</summary>
        Cancelled = 3,

        /// <summary>The outcome is unknown. Ownership is resolved only from the live primary.</summary>
        Indeterminate = 4,
    }

    /// <summary>Observable movement progress that does not expose mutable coordinator state.</summary>
    /// <param name="MovementId">Durable movement identity.</param>
    /// <param name="ShardId">Target shard identity.</param>
    /// <param name="DestinationServerId">Destination server identity.</param>
    /// <param name="Phase">Durable or in-progress phase name.</param>
    /// <param name="RecordsCopied">Membership references copied so far.</param>
    /// <param name="Status">Null while the attempt is running.</param>
    public sealed record OverviewLocatorMoveProgress(
        ulong MovementId,
        ulong ShardId,
        int DestinationServerId,
        string Phase,
        int RecordsCopied,
        OverviewLocatorMoveStatus? Status);

    /// <summary>Final movement result.</summary>
    /// <param name="MovementId">Durable movement identity, or zero when the request was rejected before recording.</param>
    /// <param name="ShardId">Target shard identity.</param>
    /// <param name="DestinationServerId">Destination server identity.</param>
    /// <param name="Status">Classified outcome.</param>
    /// <param name="Phase">Last durable phase observed.</param>
    /// <param name="RecordsCopied">Verified membership count.</param>
    /// <param name="FailureReason">Bounded reason. Empty on success. Never includes filesystem paths or Message-IDs.</param>
    public sealed record OverviewLocatorMoveResult(
        ulong MovementId,
        ulong ShardId,
        int DestinationServerId,
        OverviewLocatorMoveStatus Status,
        OverviewDbLocatorMovementPhase Phase,
        int RecordsCopied,
        string FailureReason);

    /// <summary>Documented movement interruption points used by crash-recovery tests.</summary>
    internal enum LocatorMoveCheckpoint
    {
        /// <summary>Movement identity recorded. Destination staging does not yet exist.</summary>
        AfterPrepareBeforeStaging = 1,

        /// <summary>Initial copy is in progress.</summary>
        DuringInitialCopy = 2,

        /// <summary>Initial copy finished. Source is still writable.</summary>
        AfterCopyBeforeQuiesce = 3,

        /// <summary>Source writes are blocked and in-flight operations are draining.</summary>
        DuringSourceDrain = 4,

        /// <summary>Source is drained. Final catch-up has not started.</summary>
        AfterDrainBeforeCatchUp = 5,

        /// <summary>Final catch-up is in progress.</summary>
        DuringCatchUp = 6,

        /// <summary>Destination copy is verified. Ownership has not switched.</summary>
        AfterVerifyBeforeSwitch = 7,

        /// <summary>Catalogue ownership has switched. Destination is not yet activated.</summary>
        AfterSwitchBeforeActivate = 8,

        /// <summary>Destination store is activated. Completion has not been recorded.</summary>
        AfterActivateBeforeComplete = 9,
    }

    /// <summary>Test seam that can interrupt movement at a documented boundary.</summary>
    internal interface ILocatorMoveObserver
    {
        /// <summary>Observes one movement checkpoint.</summary>
        /// <param name="checkpoint">Boundary reached.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the observer returns.</returns>
        Task OnCheckpointAsync(LocatorMoveCheckpoint checkpoint, CancellationToken cancellationToken);
    }
}
