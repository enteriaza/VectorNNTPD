using VectorNNTPD.NumberingService.Heartbeat;

namespace VectorNNTPD.NumberingService.Logging
{
    /// <summary>
    /// Source-generated NumberingService logs. Payloads, Message-IDs, credentials, and connection strings are never written.
    /// High-throughput allocation and publication paths emit Debug events only.
    /// Filtering can suppress any of these events.
    /// </summary>
    internal static partial class NumberingLogMessages
    {
        /// <summary>
        /// Information event 4100: numbering runtime started after ownership and recovery.
        /// Structured property: <c>OwnerGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4100, Level = LogLevel.Information, Message = "Numbering runtime started as owner generation {OwnerGeneration}")]
        internal static partial void RuntimeStarted(ILogger logger, ulong OwnerGeneration);

        /// <summary>
        /// Warning event 4101: numbering input was rejected.
        /// Structured property: <c>Reason</c>. Message-IDs and payloads are not logged.
        /// </summary>
        [LoggerMessage(EventId = 4101, Level = LogLevel.Warning, Message = "Rejected numbering input: {Reason}")]
        internal static partial void InputRejected(ILogger logger, string Reason);

        /// <summary>
        /// Warning event 4102: outbound numbering publication did not succeed.
        /// Structured property: <c>Status</c>.
        /// </summary>
        [LoggerMessage(EventId = 4102, Level = LogLevel.Warning, Message = "Numbering publication did not succeed; status {Status}")]
        internal static partial void PublicationUnsuccessful(ILogger logger, string Status);

        /// <summary>
        /// Error event 4103: a numbering runtime or simulator operation failed.
        /// The exception is logged; credentials and payloads are not included in the message template.
        /// </summary>
        [LoggerMessage(EventId = 4103, Level = LogLevel.Error, Message = "Numbering runtime failed")]
        internal static partial void RuntimeFailed(ILogger logger, Exception exception);

        /// <summary>Information event 4104: numbering RabbitMQ topology was declared.</summary>
        [LoggerMessage(EventId = 4104, Level = LogLevel.Information, Message = "Numbering topology declared")]
        internal static partial void TopologyDeclared(ILogger logger);

        /// <summary>
        /// Warning event 4105: numbering consumers are recovering after a connection or channel fault.
        /// Structured property: <c>ConnectionGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4105, Level = LogLevel.Warning, Message = "Numbering RabbitMQ consumers recovering for connection generation {ConnectionGeneration}")]
        internal static partial void ConsumersRecovering(ILogger logger, long ConnectionGeneration);

        /// <summary>
        /// Information event 4106: checkpoint recovery finished.
        /// Structured properties: <c>GroupCount</c>, <c>CheckpointCount</c>, <c>CorruptPartitions</c>.
        /// </summary>
        [LoggerMessage(EventId = 4106, Level = LogLevel.Information, Message = "Numbering checkpoint recovery restored {GroupCount} groups from {CheckpointCount} checkpoint records with {CorruptPartitions} corrupt partitions")]
        internal static partial void JournalLossRecovered(ILogger logger, int GroupCount, int CheckpointCount, int CorruptPartitions);

        /// <summary>Information event 4200: the development OverviewDB simulator started.</summary>
        [LoggerMessage(EventId = 4200, Level = LogLevel.Information, Message = "OverviewDB simulator started")]
        internal static partial void SimulatorStarted(ILogger logger);

        /// <summary>
        /// Warning event 4201: the simulator rejected an NMOB batch.
        /// Structured property: <c>Reason</c>.
        /// </summary>
        [LoggerMessage(EventId = 4201, Level = LogLevel.Warning, Message = "Simulator rejected NMOB: {Reason}")]
        internal static partial void SimulatorRejected(ILogger logger, string Reason);

        /// <summary>
        /// Warning event 4202: simulator consumers are recovering.
        /// Structured property: <c>ConnectionGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4202, Level = LogLevel.Warning, Message = "OverviewDB simulator consumers recovering for connection generation {ConnectionGeneration}")]
        internal static partial void SimulatorRecovering(ILogger logger, long ConnectionGeneration);

        /// <summary>
        /// Information event 4107: a dedicated RabbitMQ override is active.
        /// Structured properties: <c>Host</c>, <c>Port</c>, <c>VirtualHost</c>. Password is never logged.
        /// </summary>
        [LoggerMessage(EventId = 4107, Level = LogLevel.Information, Message = "Numbering RabbitMQ dedicated override active ({Host}:{Port}, vhost {VirtualHost})")]
        internal static partial void DedicatedRabbitMqOverride(ILogger logger, string Host, int Port, string VirtualHost);

        /// <summary>
        /// Warning event 4108: Redis heartbeat publication failed.
        /// Structured property: <c>Reason</c>.
        /// </summary>
        [LoggerMessage(EventId = 4108, Level = LogLevel.Warning, Message = "Numbering heartbeat publication failed: {Reason}")]
        internal static partial void HeartbeatPublishFailed(ILogger logger, string Reason);

        /// <summary>
        /// Information event 4109: ownership was acquired.
        /// Structured properties: <c>OwnerGeneration</c>, <c>LeaseSeconds</c>.
        /// </summary>
        [LoggerMessage(EventId = 4109, Level = LogLevel.Information, Message = "Numbering ownership acquired for generation {OwnerGeneration} with lease {LeaseSeconds} seconds")]
        internal static partial void OwnershipAcquired(ILogger logger, ulong OwnerGeneration, int LeaseSeconds);

        /// <summary>Warning event 4110: ownership acquisition failed. The exception is logged.</summary>
        [LoggerMessage(EventId = 4110, Level = LogLevel.Warning, Message = "Numbering ownership acquisition failed")]
        internal static partial void OwnershipAcquisitionFailed(ILogger logger, Exception exception);

        /// <summary>
        /// Warning event 4111: owner lease renewal failed.
        /// Structured property: <c>OwnerGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4111, Level = LogLevel.Warning, Message = "Numbering owner lease renewal failed for generation {OwnerGeneration}")]
        internal static partial void LeaseRenewalFailed(ILogger logger, ulong OwnerGeneration);

        /// <summary>
        /// Information event 4112: ownership release completed or was refused.
        /// Structured properties: <c>OwnerGeneration</c>, <c>Released</c>.
        /// </summary>
        [LoggerMessage(EventId = 4112, Level = LogLevel.Information, Message = "Numbering ownership released for generation {OwnerGeneration}; released={Released}")]
        internal static partial void OwnershipReleased(ILogger logger, ulong OwnerGeneration, bool Released);

        /// <summary>
        /// Information event 4113: numbering consumers started on the current connection generation.
        /// Structured property: <c>ConnectionGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4113, Level = LogLevel.Information, Message = "Numbering RabbitMQ consumers started for connection generation {ConnectionGeneration}")]
        internal static partial void ConsumersStarted(ILogger logger, long ConnectionGeneration);

        /// <summary>
        /// Information event 4114: consumer recovery completed.
        /// Structured property: <c>ConnectionGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4114, Level = LogLevel.Information, Message = "Numbering RabbitMQ consumer recovery completed for connection generation {ConnectionGeneration}")]
        internal static partial void ConsumersRecovered(ILogger logger, long ConnectionGeneration);

        /// <summary>Warning event 4115: a numbering RabbitMQ channel faulted and recovery was requested.</summary>
        [LoggerMessage(EventId = 4115, Level = LogLevel.Warning, Message = "Numbering RabbitMQ channel faulted; consumer recovery requested")]
        internal static partial void ChannelFaulted(ILogger logger);

        /// <summary>
        /// Warning event 4116: a checkpoint write failed and the checkpoint directory was marked unwritable.
        /// The exception is logged.
        /// </summary>
        [LoggerMessage(EventId = 4116, Level = LogLevel.Warning, Message = "Numbering checkpoint write failed; checkpoint directory marked unwritable")]
        internal static partial void CheckpointWriteFailed(ILogger logger, Exception exception);

        /// <summary>
        /// Debug event 4117: a checkpoint flush completed.
        /// Structured properties: <c>GroupCount</c>, <c>ElapsedMilliseconds</c>.
        /// </summary>
        [LoggerMessage(EventId = 4117, Level = LogLevel.Debug, Message = "Numbering checkpoint flush completed for {GroupCount} groups in {ElapsedMilliseconds} ms")]
        internal static partial void CheckpointFlushed(ILogger logger, int GroupCount, long ElapsedMilliseconds);

        /// <summary>
        /// Debug event 4118: one checkpoint partition was compacted.
        /// Structured properties: <c>PartitionId</c>, <c>GroupCount</c>.
        /// </summary>
        [LoggerMessage(EventId = 4118, Level = LogLevel.Debug, Message = "Numbering checkpoint partition {PartitionId} compacted with {GroupCount} groups")]
        internal static partial void CheckpointCompacted(ILogger logger, int PartitionId, int GroupCount);

        /// <summary>
        /// Debug event 4119: an NMIB input batch was accepted for allocation.
        /// Structured property: <c>BatchSize</c>.
        /// </summary>
        [LoggerMessage(EventId = 4119, Level = LogLevel.Debug, Message = "Numbering input batch accepted with {BatchSize} records")]
        internal static partial void InputBatchAccepted(ILogger logger, int BatchSize);

        /// <summary>
        /// Debug event 4120: a durable range reservation completed.
        /// Structured properties: <c>ReservationLow</c>, <c>ReservationHigh</c>, <c>ElapsedMilliseconds</c>.
        /// </summary>
        [LoggerMessage(EventId = 4120, Level = LogLevel.Debug, Message = "Numbering reservation completed for range {ReservationLow}-{ReservationHigh} in {ElapsedMilliseconds} ms")]
        internal static partial void ReservationCompleted(ILogger logger, ulong ReservationLow, ulong ReservationHigh, long ElapsedMilliseconds);

        /// <summary>Warning event 4121: a durable range reservation failed. The exception is logged.</summary>
        [LoggerMessage(EventId = 4121, Level = LogLevel.Warning, Message = "Numbering reservation failed")]
        internal static partial void ReservationFailed(ILogger logger, Exception exception);

        /// <summary>
        /// Information event 4122: heartbeat readiness changed.
        /// Structured properties: <c>PreviousReadiness</c>, <c>Readiness</c>, <c>OwnerGeneration</c>.
        /// Enum arguments are formatted by the generated logger after the Information level is enabled.
        /// The first publication uses <see cref="NumberingHeartbeatReadiness.None"/> as the previous value.
        /// </summary>
        [LoggerMessage(EventId = 4122, Level = LogLevel.Information, Message = "Numbering heartbeat readiness changed from {PreviousReadiness} to {Readiness} at generation {OwnerGeneration}")]
        internal static partial void HeartbeatReadinessChanged(
            ILogger logger,
            NumberingHeartbeatReadiness PreviousReadiness,
            NumberingHeartbeatReadiness Readiness,
            ulong OwnerGeneration);

        /// <summary>
        /// Information event 4123: a shutdown heartbeat was published.
        /// Structured property: <c>Readiness</c>.
        /// </summary>
        [LoggerMessage(EventId = 4123, Level = LogLevel.Information, Message = "Numbering heartbeat shutdown published {Readiness}")]
        internal static partial void HeartbeatShutdown(ILogger logger, string Readiness);

        /// <summary>Information event 4124: numbering allocator schema verification completed.</summary>
        [LoggerMessage(EventId = 4124, Level = LogLevel.Information, Message = "Numbering allocator schema verification completed")]
        internal static partial void SchemaVerified(ILogger logger);

        /// <summary>
        /// Warning event 4125: callback backlog reached the configured limit and input was paused.
        /// Structured properties: <c>CallbackBacklog</c>, <c>CallbackBacklogLimit</c>.
        /// </summary>
        [LoggerMessage(EventId = 4125, Level = LogLevel.Warning, Message = "Numbering callback backlog {CallbackBacklog} reached limit {CallbackBacklogLimit}; input paused")]
        internal static partial void CallbackBacklogPaused(ILogger logger, int CallbackBacklog, int CallbackBacklogLimit);

        /// <summary>
        /// Information event 4126: the numbering runtime is stopping.
        /// Structured property: <c>OwnerGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4126, Level = LogLevel.Information, Message = "Numbering runtime stopping; ownership generation {OwnerGeneration}")]
        internal static partial void RuntimeStopping(ILogger logger, ulong OwnerGeneration);

        /// <summary>
        /// Warning event 4127: allocation failed at a named stage.
        /// Structured property: <c>FailureStage</c>. The exception is logged.
        /// </summary>
        [LoggerMessage(EventId = 4127, Level = LogLevel.Warning, Message = "Numbering allocation failed at stage {FailureStage}")]
        internal static partial void AllocationFailed(ILogger logger, Exception exception, string FailureStage);

        /// <summary>
        /// Information event 4128: a publisher channel was created.
        /// Structured property: <c>ChannelGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4128, Level = LogLevel.Information, Message = "Numbering publisher channel created for generation {ChannelGeneration}")]
        internal static partial void PublisherChannelCreated(ILogger logger, long ChannelGeneration);

        /// <summary>
        /// Information event 4129: a publisher channel was retired.
        /// Structured property: <c>ChannelGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4129, Level = LogLevel.Information, Message = "Numbering publisher channel retired for generation {ChannelGeneration}")]
        internal static partial void PublisherChannelRetired(ILogger logger, long ChannelGeneration);

        /// <summary>
        /// Warning event 4130: a publication timed out as uncertain.
        /// Structured properties: <c>ChannelGeneration</c>, <c>PublicationAttemptId</c>.
        /// </summary>
        [LoggerMessage(EventId = 4130, Level = LogLevel.Warning, Message = "Numbering publication timed out as uncertain on channel generation {ChannelGeneration} for attempt {PublicationAttemptId}")]
        internal static partial void PublicationUncertain(ILogger logger, long ChannelGeneration, ulong PublicationAttemptId);

        /// <summary>
        /// Warning event 4131: a mandatory return arrived for a known publication attempt.
        /// Structured properties: <c>ChannelGeneration</c>, <c>PublicationAttemptId</c>.
        /// </summary>
        [LoggerMessage(EventId = 4131, Level = LogLevel.Warning, Message = "Numbering mandatory return on channel generation {ChannelGeneration} for attempt {PublicationAttemptId}")]
        internal static partial void PublicationReturned(ILogger logger, long ChannelGeneration, ulong PublicationAttemptId);

        /// <summary>
        /// Warning event 4132: the broker nacked a publication attempt.
        /// Structured properties: <c>ChannelGeneration</c>, <c>PublicationAttemptId</c>.
        /// </summary>
        [LoggerMessage(EventId = 4132, Level = LogLevel.Warning, Message = "Numbering publication nacked on channel generation {ChannelGeneration} for attempt {PublicationAttemptId}")]
        internal static partial void PublicationNacked(ILogger logger, long ChannelGeneration, ulong PublicationAttemptId);

        /// <summary>
        /// Warning event 4133: the tombstone bound was reached and the publisher channel is retiring.
        /// Structured property: <c>ChannelGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4133, Level = LogLevel.Warning, Message = "Numbering tombstone bound reached on channel generation {ChannelGeneration}; retiring publisher channel")]
        internal static partial void TombstoneBoundReached(ILogger logger, long ChannelGeneration);

        /// <summary>
        /// Warning event 4134: a mandatory return could not be correlated and the publisher channel is retiring.
        /// Structured property: <c>ChannelGeneration</c>.
        /// </summary>
        [LoggerMessage(EventId = 4134, Level = LogLevel.Warning, Message = "Numbering uncorrelated mandatory return; retiring publisher channel generation {ChannelGeneration}")]
        internal static partial void UncorrelatedReturn(ILogger logger, long ChannelGeneration);

        /// <summary>
        /// Information event 4135: membership Bloom filter rebuild completed.
        /// Structured properties: <c>IdentityCount</c>, <c>ElapsedMs</c>.
        /// </summary>
        [LoggerMessage(EventId = 4135, Level = LogLevel.Information, Message = "Numbering membership Bloom rebuilt for {IdentityCount} identities in {ElapsedMs} ms")]
        internal static partial void MembershipBloomRebuilt(ILogger logger, long IdentityCount, long ElapsedMs);

        /// <summary>
        /// Error event 4136: membership index expiry or Bloom rebuild failed.
        /// </summary>
        [LoggerMessage(EventId = 4136, Level = LogLevel.Error, Message = "Numbering membership retention or Bloom rebuild failed")]
        internal static partial void MembershipRetentionFailed(ILogger logger, Exception exception);
    }
}
