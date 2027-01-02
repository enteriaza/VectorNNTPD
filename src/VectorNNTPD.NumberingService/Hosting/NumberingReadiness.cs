using VectorNNTPD.NumberingService.Heartbeat;

namespace VectorNNTPD.NumberingService.Hosting
{
    /// <summary>Producer-visible NumberingService readiness layered on Common lifecycle.</summary>
    /// <param name="Heartbeat">Readiness value written into the Redis heartbeat.</param>
    /// <param name="AcceptingBatches">True only when heartbeat readiness is Healthy, which is also the batch-admission gate used by the heartbeat publisher.</param>
    /// <param name="OwnershipHeld">Whether this process currently holds the owner lease.</param>
    /// <param name="RecoveryComplete">Whether ownership, checkpoint recovery, consumer start, and initial group-snapshot requests have completed.</param>
    /// <param name="RabbitMqReady">Whether RabbitMQ and both consumer channels are open.</param>
    /// <param name="AllocationReady">Whether ownership, recovery, checkpoints, callbacks, identity memory, and reservations allow allocation.</param>
    /// <param name="CheckpointWritable">Whether the checkpoint directory currently accepts durable writes.</param>
    /// <param name="MembershipStoreHealthy">Whether <c>membership.sqlite</c> is currently usable.</param>
    /// <param name="MembershipIndexRecovered">Whether the Bloom accelerator currently contains every committed identity.</param>
    internal readonly record struct NumberingReadiness(
        NumberingHeartbeatReadiness Heartbeat,
        bool AcceptingBatches,
        bool OwnershipHeld,
        bool RecoveryComplete,
        bool RabbitMqReady,
        bool AllocationReady,
        bool CheckpointWritable,
        bool MembershipStoreHealthy,
        bool MembershipIndexRecovered);
}
