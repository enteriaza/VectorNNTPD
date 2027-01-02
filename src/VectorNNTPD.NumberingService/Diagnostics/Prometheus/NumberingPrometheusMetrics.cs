using System.Diagnostics;
using System.Globalization;
using System.Text;
using Prometheus;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Heartbeat;
using VectorNNTPD.NumberingService.Hosting;

namespace VectorNNTPD.NumberingService.Diagnostics.Prometheus
{
    /// <summary>
    /// Operator-visible NumberingService Prometheus instruments.
    /// </summary>
    /// <remarks>
    /// Uses a dedicated <see cref="CollectorRegistry"/> so export does not share process-wide collectors.
    /// Labels never include Message-ID, newsgroup, or producer identity. Duration histograms are
    /// recorded with lock-free buckets on the work path and serialized during the exporter sample.
    /// Filesystem sizes, remaining reserved capacity, and process gauges are sampled off the allocation path.
    /// </remarks>
    internal sealed class NumberingPrometheusMetrics : IDisposable
    {
        private readonly CollectorRegistry _registry;
        private readonly string _instance;
        private readonly string _escapedInstance;
        private readonly Gauge _processAlive;
        private readonly Gauge _ownershipHeld;
        private readonly Gauge _allocatorRecovered;
        private readonly Gauge _membershipStoreHealthy;
        private readonly Gauge _membershipIndexRecovered;
        private readonly Gauge _rabbitMqReady;
        private readonly Gauge _acceptingBatches;
        private readonly Gauge _allocationReady;
        private readonly Gauge _checkpointWritable;
        private readonly Gauge _heartbeatHealthy;
        private readonly Gauge _heartbeatState;
        private readonly Gauge _callbacksStalled;
        private readonly Gauge _membershipCount;
        private readonly Gauge _membershipDatabaseBytes;
        private readonly Gauge _membershipWalBytes;
        private readonly Gauge _allocatorDatabaseBytes;
        private readonly Gauge _allocatorWalBytes;
        private readonly Gauge _dataDirectoryFreeBytes;
        private readonly Gauge _bloomMemoryBytes;
        private readonly Gauge _bloomComplete;
        private readonly Gauge _bloomRebuildDurationSeconds;
        private readonly Gauge _inputQueueDepth;
        private readonly Gauge _callbackBacklog;
        private readonly Gauge _outstandingConfirms;
        private readonly Gauge _reservationRemainingMin;
        private readonly Gauge _reservationBlockedGroups;
        private readonly Gauge _reservationExhaustedGroups;
        private readonly Gauge _activeGroups;
        private readonly Gauge _inputWorkers;
        private readonly Gauge _callbackWorkers;
        private readonly Gauge _checkpointAgeSeconds;
        private readonly Gauge _recoveryDurationSeconds;
        private readonly Gauge _processWorkingSetBytes;
        private readonly Gauge _gcHeapBytes;
        private readonly Gauge _gcGen0;
        private readonly Gauge _gcGen1;
        private readonly Gauge _gcGen2;
        private readonly Gauge _threadPoolThreadCount;
        private readonly Gauge _threadPoolPendingWork;
        private readonly Gauge _operationsInflight;
        private readonly Gauge _operationsUnsettled;
        private readonly Gauge _operationsCompletedPerSecond;
        private readonly Gauge _operationsReceivedPerSecond;
        private readonly Counter _bloomPositives;
        private readonly Counter _bloomNegatives;
        private readonly Counter _bloomFalsePositives;
        private readonly Counter _sqliteLookups;
        private readonly Counter _duplicateHits;
        private readonly Counter _membershipInserts;
        private readonly Counter _membershipCleanupRows;
        private readonly Counter _membershipCleanupFailures;
        private readonly Counter _bloomRebuildSuccess;
        private readonly Counter _bloomRebuildFailures;
        private readonly Counter _freshAllocations;
        private readonly Counter _reusedAllocations;
        private readonly Counter _allocationRequests;
        private readonly Counter _allocationUnsettled;
        private readonly Counter _allocationRejected;
        private readonly Counter _allocationFailures;
        private readonly Counter _inputBatchesReceived;
        private readonly Counter _inputRecordsReceived;
        private readonly Counter _inputAcks;
        private readonly Counter _inputNacks;
        private readonly Counter _deadLetters;
        private readonly Counter _publicationSuccess;
        private readonly Counter _publicationFailures;
        private readonly Counter _callbacksApplied;
        private readonly Counter _callbacksConfirmed;
        private readonly Counter _callbacksUnmatched;
        private readonly Counter _callbackAcks;
        private readonly Counter _callbackNacks;
        private readonly Counter _callbackNackRequeues;
        private readonly Counter _callbackNackNoRequeues;
        private readonly Counter _reconnects;
        private readonly Counter _checkpoints;
        private readonly Counter _compactions;
        private readonly Counter _checkpointWriteFailures;
        private readonly Counter _reservations;
        private readonly Counter _reservationFailures;
        private readonly Counter _outboundResultFlushes;
        private readonly Counter _outboundResultRecords;
        private readonly Counter _outboundMembershipFlushes;
        private readonly Counter _outboundMembershipRecords;
        private readonly Counter _heartbeatPublishSuccess;
        private readonly Counter _heartbeatPublishFailures;
        private readonly Counter _recoverySuccess;
        private readonly Counter _recoveryFailures;
        private readonly Counter _operationsReceived;
        private readonly Counter _operationsCompleted;
        private readonly Counter _operationsFailed;
        private readonly Counter _operationsRejected;
        private readonly NumberingThroughputSampler _throughput = new();
        private long _publishedBloomPositives;
        private long _publishedBloomNegatives;
        private long _publishedBloomFalsePositives;
        private long _publishedSqliteLookups;
        private long _publishedDuplicateHits;
        private long _publishedMembershipInserts;
        private long _publishedCleanupRows;
        private long _publishedCleanupFailures;
        private long _publishedRebuildSuccess;
        private long _publishedRebuildFailures;
        private long _publishedFreshAllocations;
        private long _publishedReusedAllocations;
        private long _publishedAllocationRequests;
        private long _publishedAllocationUnsettled;
        private long _publishedAllocationRejected;
        private long _publishedAllocationFailures;
        private long _publishedInputBatchesReceived;
        private long _publishedInputRecordsReceived;
        private long _publishedInputAcks;
        private long _publishedInputNacks;
        private long _publishedDeadLetters;
        private long _publishedPublicationSuccess;
        private long _publishedPublicationFailures;
        private long _publishedCallbacksApplied;
        private long _publishedCallbacksConfirmed;
        private long _publishedCallbacksUnmatched;
        private long _publishedCallbackAcks;
        private long _publishedCallbackNacks;
        private long _publishedCallbackNackRequeues;
        private long _publishedCallbackNackNoRequeues;
        private long _publishedReconnects;
        private long _publishedCheckpoints;
        private long _publishedCompactions;
        private long _publishedCheckpointWriteFailures;
        private long _publishedReservations;
        private long _publishedReservationFailures;
        private long _publishedOutboundResultFlushes;
        private long _publishedOutboundResultRecords;
        private long _publishedOutboundMembershipFlushes;
        private long _publishedOutboundMembershipRecords;
        private long _publishedHeartbeatPublishSuccess;
        private long _publishedHeartbeatPublishFailures;
        private long _publishedRecoverySuccess;
        private long _publishedRecoveryFailures;
        private long _publishedOperationsReceived;
        private long _publishedOperationsCompleted;
        private long _publishedOperationsFailed;
        private long _publishedOperationsRejected;

        /// <summary>Creates a dedicated registry labelled with <paramref name="instance"/>.</summary>
        /// <param name="instance">Bounded instance label, typically the machine name.</param>
        internal NumberingPrometheusMetrics(string instance)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(instance);
            _instance = instance;
            _escapedInstance = EscapeLabel(instance);
            _registry = Metrics.NewCustomRegistry();
            var factory = Metrics.WithCustomRegistry(_registry);
            _processAlive = factory.CreateGauge("numbering_process_alive", "1 while the NumberingService process is running.", "instance");
            _ownershipHeld = factory.CreateGauge("numbering_ownership_held", "1 when this process holds the allocator owner lease.", "instance");
            _allocatorRecovered = factory.CreateGauge("numbering_allocator_recovered", "1 when allocator and checkpoint recovery have completed.", "instance");
            _membershipStoreHealthy = factory.CreateGauge("numbering_membership_store_healthy", "1 when membership.sqlite is usable.", "instance");
            _membershipIndexRecovered = factory.CreateGauge("numbering_membership_index_recovered", "1 when the Bloom accelerator is complete.", "instance");
            _rabbitMqReady = factory.CreateGauge("numbering_rabbitmq_ready", "1 when RabbitMQ consumer channels are open.", "instance");
            _acceptingBatches = factory.CreateGauge("numbering_accepting_batches", "1 when NumberingService is accepting new numbering work.", "instance");
            _allocationReady = factory.CreateGauge("numbering_allocation_ready", "1 when ownership, recovery, checkpoints, membership, and reservations allow allocation.", "instance");
            _checkpointWritable = factory.CreateGauge("numbering_checkpoint_writable", "1 when the checkpoint directory currently accepts durable writes.", "instance");
            _heartbeatHealthy = factory.CreateGauge("numbering_heartbeat_healthy", "1 when producer-visible heartbeat readiness is Healthy.", "instance");
            _heartbeatState = factory.CreateGauge(
                "numbering_heartbeat_state",
                "Producer-visible heartbeat readiness: 0 None, 1 Starting, 2 Healthy, 3 Degraded, 4 Unavailable, 5 Stopping.",
                "instance");
            _callbacksStalled = factory.CreateGauge("numbering_callbacks_stalled", "1 when callback backlog currently pauses input admission.", "instance");
            _membershipCount = factory.CreateGauge("numbering_membership_retained", "Retained membership identity count.", "instance");
            _membershipDatabaseBytes = factory.CreateGauge("numbering_membership_database_bytes", "membership.sqlite, WAL, and SHM size in bytes.", "instance");
            _membershipWalBytes = factory.CreateGauge("numbering_membership_wal_bytes", "membership.sqlite WAL size in bytes.", "instance");
            _allocatorDatabaseBytes = factory.CreateGauge("numbering_allocator_database_bytes", "allocator.sqlite, WAL, and SHM size in bytes.", "instance");
            _allocatorWalBytes = factory.CreateGauge("numbering_allocator_wal_bytes", "allocator.sqlite WAL size in bytes.", "instance");
            _dataDirectoryFreeBytes = factory.CreateGauge("numbering_data_directory_free_bytes", "Available free space on the numbering data volume in bytes.", "instance");
            _bloomMemoryBytes = factory.CreateGauge("numbering_bloom_memory_bytes", "Configured Bloom filter memory in bytes.", "instance");
            _bloomComplete = factory.CreateGauge("numbering_bloom_complete", "1 when a Bloom miss may skip SQLite.", "instance");
            _bloomRebuildDurationSeconds = factory.CreateGauge("numbering_bloom_rebuild_duration_seconds", "Duration of the last Bloom rebuild.", "instance");
            _inputQueueDepth = factory.CreateGauge("numbering_input_queue_depth", "NMIB deliveries queued for allocation workers.", "instance");
            _callbackBacklog = factory.CreateGauge("numbering_callback_backlog", "NMCB deliveries received and not yet settled.", "instance");
            _outstandingConfirms = factory.CreateGauge("numbering_outstanding_confirms", "Outstanding RabbitMQ publisher confirms.", "instance");
            _reservationRemainingMin = factory.CreateGauge(
                "numbering_reservation_remaining_min",
                "Smallest remaining reserved article-number count among active groups.",
                "instance");
            _reservationBlockedGroups = factory.CreateGauge("numbering_reservation_blocked_groups", "Active groups currently blocked after a failed reservation.", "instance");
            _reservationExhaustedGroups = factory.CreateGauge("numbering_reservation_exhausted_groups", "Active groups with no remaining reserved article number.", "instance");
            _activeGroups = factory.CreateGauge("numbering_active_groups", "Groups with in-memory allocator state.", "instance");
            _inputWorkers = factory.CreateGauge("numbering_input_workers", "Configured input worker count.", "instance");
            _callbackWorkers = factory.CreateGauge("numbering_callback_workers", "Configured callback worker count.", "instance");
            _checkpointAgeSeconds = factory.CreateGauge("numbering_checkpoint_age_seconds", "Seconds since the last successful checkpoint flush, or 0 before the first flush.", "instance");
            _recoveryDurationSeconds = factory.CreateGauge("numbering_recovery_duration_seconds", "Duration of the last startup recovery.", "instance");
            _processWorkingSetBytes = factory.CreateGauge("numbering_process_working_set_bytes", "Process working set in bytes.", "instance");
            _gcHeapBytes = factory.CreateGauge("numbering_gc_heap_bytes", "Approximate managed heap size in bytes.", "instance");
            _gcGen0 = factory.CreateGauge("numbering_gc_gen0_collections", "Generation 0 collection count since process start.", "instance");
            _gcGen1 = factory.CreateGauge("numbering_gc_gen1_collections", "Generation 1 collection count since process start.", "instance");
            _gcGen2 = factory.CreateGauge("numbering_gc_gen2_collections", "Generation 2 collection count since process start.", "instance");
            _threadPoolThreadCount = factory.CreateGauge("numbering_threadpool_threads", "Current ThreadPool thread count.", "instance");
            _threadPoolPendingWork = factory.CreateGauge("numbering_threadpool_pending_work", "Pending ThreadPool work items.", "instance");
            _operationsInflight = factory.CreateGauge("numbering_operations_inflight", "Article records currently being processed by input workers.", "instance");
            _operationsUnsettled = factory.CreateGauge("numbering_operations_unsettled", "Accepted article operations not yet catalogue-confirmed.", "instance");
            _operationsCompletedPerSecond = factory.CreateGauge(
                "numbering_operations_completed_per_second",
                "Rolling completed article operations per second over the last exporter sample interval. Cumulative numbering_operations_completed_total remains the source of truth.",
                "instance");
            _operationsReceivedPerSecond = factory.CreateGauge(
                "numbering_operations_received_per_second",
                "Rolling received article operations per second over the last exporter sample interval. Cumulative numbering_operations_received_total remains the source of truth.",
                "instance");
            _bloomPositives = factory.CreateCounter("numbering_bloom_positives_total", "Bloom lookups that required SQLite verification.", "instance");
            _bloomNegatives = factory.CreateCounter("numbering_bloom_negatives_total", "Bloom lookups that skipped SQLite.", "instance");
            _bloomFalsePositives = factory.CreateCounter("numbering_bloom_false_positives_total", "Bloom positives with no matching SQLite identity.", "instance");
            _sqliteLookups = factory.CreateCounter("numbering_sqlite_lookups_total", "Exact SQLite membership lookups.", "instance");
            _duplicateHits = factory.CreateCounter("numbering_duplicate_hits_total", "SQLite-confirmed duplicate membership hits.", "instance");
            _membershipInserts = factory.CreateCounter("numbering_membership_inserts_total", "Durable membership rows inserted.", "instance");
            _membershipCleanupRows = factory.CreateCounter("numbering_membership_cleanup_rows_total", "Membership rows removed by retention cleanup.", "instance");
            _membershipCleanupFailures = factory.CreateCounter("numbering_membership_cleanup_failures_total", "Membership cleanup or rebuild failures.", "instance");
            _bloomRebuildSuccess = factory.CreateCounter("numbering_bloom_rebuild_success_total", "Successful Bloom rebuilds.", "instance");
            _bloomRebuildFailures = factory.CreateCounter("numbering_bloom_rebuild_failures_total", "Failed Bloom rebuilds.", "instance");
            _freshAllocations = factory.CreateCounter("numbering_fresh_allocations_total", "Newly allocated membership identities.", "instance");
            _reusedAllocations = factory.CreateCounter("numbering_reused_allocations_total", "Idempotent identity reuses.", "instance");
            _allocationRequests = factory.CreateCounter("numbering_allocation_requests_total", "Allocation attempts for accepted input records.", "instance");
            _allocationUnsettled = factory.CreateCounter("numbering_allocation_unsettled_total", "Retryable unsettled allocation outcomes.", "instance");
            _allocationRejected = factory.CreateCounter("numbering_allocation_rejected_total", "Permanent allocation rejects.", "instance");
            _allocationFailures = factory.CreateCounter("numbering_allocation_failures_total", "Allocation exceptions that nacked input.", "instance");
            _inputBatchesReceived = factory.CreateCounter("numbering_input_batches_received_total", "NMIB deliveries copied onto the input work channel.", "instance");
            _inputRecordsReceived = factory.CreateCounter("numbering_input_records_received_total", "NMIB records decoded from accepted input batches.", "instance");
            _inputAcks = factory.CreateCounter("numbering_input_acks_total", "Input deliveries acknowledged after publication settlement.", "instance");
            _inputNacks = factory.CreateCounter("numbering_input_nacks_total", "Input deliveries NACKed with requeue after a retryable settlement failure.", "instance");
            _deadLetters = factory.CreateCounter("numbering_dead_letters_total", "Malformed input batches rejected without requeue and dead-lettered.", "instance");
            _publicationSuccess = factory.CreateCounter("numbering_publication_success_total", "Articles whose NMRB and NMOB publications confirmed.", "instance");
            _publicationFailures = factory.CreateCounter("numbering_publication_failures_total", "Input batches nacked after publication failure.", "instance");
            _callbacksApplied = factory.CreateCounter("numbering_callbacks_applied_total", "OverviewDB callback records applied.", "instance");
            _callbacksConfirmed = factory.CreateCounter("numbering_callbacks_confirmed_total", "Catalogue callbacks that matched a live identity.", "instance");
            _callbacksUnmatched = factory.CreateCounter("numbering_callbacks_unmatched_total", "Committed or duplicate callbacks that did not match a live identity.", "instance");
            _callbackAcks = factory.CreateCounter("numbering_callback_acks_total", "Callback deliveries acknowledged after durable confirmation apply.", "instance");
            _callbackNacks = factory.CreateCounter("numbering_callback_nacks_total", "Callback deliveries nacked, including both requeue and no-requeue settlements.", "instance");
            _callbackNackRequeues = factory.CreateCounter("numbering_callback_nack_requeues_total", "Callback deliveries NACKed with requeue after apply or settlement failure.", "instance");
            _callbackNackNoRequeues = factory.CreateCounter("numbering_callback_nack_no_requeues_total", "Invalid callback batches NACKed without requeue.", "instance");
            _reconnects = factory.CreateCounter("numbering_reconnects_total", "RabbitMQ consumer recoveries.", "instance");
            _checkpoints = factory.CreateCounter("numbering_checkpoints_total", "Appended checkpoint records.", "instance");
            _compactions = factory.CreateCounter("numbering_compactions_total", "Compacted checkpoint partitions.", "instance");
            _checkpointWriteFailures = factory.CreateCounter("numbering_checkpoint_write_failures_total", "Checkpoint write failures that marked the directory unwritable.", "instance");
            _reservations = factory.CreateCounter("numbering_reservations_total", "Successful durable range reservations.", "instance");
            _reservationFailures = factory.CreateCounter("numbering_reservation_failures_total", "Failed durable range reservations.", "instance");
            _outboundResultFlushes = factory.CreateCounter("numbering_outbound_result_flushes_total", "NMRB result batch flushes.", "instance");
            _outboundResultRecords = factory.CreateCounter("numbering_outbound_result_records_total", "NMRB result records published.", "instance");
            _outboundMembershipFlushes = factory.CreateCounter("numbering_outbound_membership_flushes_total", "NMOB membership batch flushes.", "instance");
            _outboundMembershipRecords = factory.CreateCounter("numbering_outbound_membership_records_total", "NMOB membership records published.", "instance");
            _heartbeatPublishSuccess = factory.CreateCounter("numbering_heartbeat_publish_success_total", "Successful Redis heartbeat publications.", "instance");
            _heartbeatPublishFailures = factory.CreateCounter("numbering_heartbeat_publish_failures_total", "Failed Redis heartbeat publications.", "instance");
            _recoverySuccess = factory.CreateCounter("numbering_recovery_success_total", "Successful startup recoveries.", "instance");
            _recoveryFailures = factory.CreateCounter("numbering_recovery_failures_total", "Failed startup recoveries.", "instance");
            _operationsReceived = factory.CreateCounter(
                "numbering_operations_received_total",
                "Decoded NMIB article records received, including redeliveries. One record is one article operation, not one batch.",
                "instance");
            _operationsCompleted = factory.CreateCounter(
                "numbering_operations_completed_total",
                "Article operations whose allocated memberships have all received a first matching catalogue confirmation.",
                "instance");
            _operationsFailed = factory.CreateCounter(
                "numbering_operations_failed_total",
                "Decoded article operations whose input delivery nacked after allocation or publication failure. Retryable; a later redelivery can still complete.",
                "instance");
            _operationsRejected = factory.CreateCounter(
                "numbering_operations_rejected_total",
                "Decoded article operations permanently rejected. Distinct from retryable failures.",
                "instance");
            _processAlive.WithLabels(_instance).Set(1);
        }

        /// <summary>Gets the dedicated collector registry used for Pushgateway export.</summary>
        internal CollectorRegistry Registry => _registry;

        /// <summary>Samples current in-process membership, runtime, and readiness state.</summary>
        /// <param name="metrics">Process-local numbering counters.</param>
        /// <param name="runtime">Optional runtime used for readiness. Null in simulator-only mode.</param>
        /// <param name="identities">Optional membership index used to refresh gauges during degraded operation.</param>
        internal void Sample(NumberingMetrics metrics, NumberingRuntime? runtime, MembershipIndex? identities)
        {
            ArgumentNullException.ThrowIfNull(metrics);
            identities?.PublishGauges();
            identities?.PublishFilesystemGauges();
            _processAlive.WithLabels(_instance).Set(1);
            if (runtime is not null)
            {
                var readiness = runtime.CurrentReadiness();
                _ownershipHeld.WithLabels(_instance).Set(readiness.OwnershipHeld ? 1 : 0);
                _allocatorRecovered.WithLabels(_instance).Set(readiness.RecoveryComplete ? 1 : 0);
                _membershipStoreHealthy.WithLabels(_instance).Set(readiness.MembershipStoreHealthy ? 1 : 0);
                _membershipIndexRecovered.WithLabels(_instance).Set(readiness.MembershipIndexRecovered ? 1 : 0);
                _rabbitMqReady.WithLabels(_instance).Set(readiness.RabbitMqReady ? 1 : 0);
                _acceptingBatches.WithLabels(_instance).Set(readiness.AcceptingBatches ? 1 : 0);
                _allocationReady.WithLabels(_instance).Set(readiness.AllocationReady ? 1 : 0);
                _checkpointWritable.WithLabels(_instance).Set(readiness.CheckpointWritable ? 1 : 0);
                _heartbeatHealthy.WithLabels(_instance).Set(readiness.Heartbeat == NumberingHeartbeatReadiness.Healthy ? 1 : 0);
                _heartbeatState.WithLabels(_instance).Set((int)readiness.Heartbeat);
                _callbacksStalled.WithLabels(_instance).Set(runtime.CallbacksStalled ? 1 : 0);
                _inputQueueDepth.WithLabels(_instance).Set(runtime.InputQueueDepth);
                _callbackBacklog.WithLabels(_instance).Set(metrics.CallbackBacklog);
                _outstandingConfirms.WithLabels(_instance).Set(runtime.OutstandingConfirms);
                var capacity = runtime.ReservationCapacity;
                _reservationRemainingMin.WithLabels(_instance).Set(capacity.MinRemaining);
                _reservationBlockedGroups.WithLabels(_instance).Set(capacity.BlockedGroups);
                _reservationExhaustedGroups.WithLabels(_instance).Set(capacity.ExhaustedGroups);
                _activeGroups.WithLabels(_instance).Set(capacity.ActiveGroups);
                _inputWorkers.WithLabels(_instance).Set(runtime.InputWorkerCount);
                _callbackWorkers.WithLabels(_instance).Set(runtime.CallbackWorkerCount);
            }
            else
            {
                _membershipStoreHealthy.WithLabels(_instance).Set(metrics.MembershipStoreHealthy ? 1 : 0);
                _membershipIndexRecovered.WithLabels(_instance).Set(metrics.BloomComplete ? 1 : 0);
                _bloomComplete.WithLabels(_instance).Set(metrics.BloomComplete ? 1 : 0);
                _callbackBacklog.WithLabels(_instance).Set(metrics.CallbackBacklog);
            }

            _membershipCount.WithLabels(_instance).Set(metrics.MembershipCount);
            _membershipDatabaseBytes.WithLabels(_instance).Set(metrics.MembershipDatabaseBytes);
            _bloomMemoryBytes.WithLabels(_instance).Set(metrics.BloomMemoryBytes);
            _bloomComplete.WithLabels(_instance).Set(metrics.BloomComplete ? 1 : 0);
            SampleFilesystem(identities);
            SampleProcess();
            var lastCheckpoint = metrics.LastCheckpointUnixMs;
            _checkpointAgeSeconds.WithLabels(_instance).Set(
                lastCheckpoint <= 0
                    ? 0
                    : Math.Max(0, (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - lastCheckpoint) / 1000.0));
            _recoveryDurationSeconds.WithLabels(_instance).Set(metrics.RecoveryTicks / (double)Stopwatch.Frequency);
            Advance(_bloomPositives, ref _publishedBloomPositives, metrics.BloomPositives);
            Advance(_bloomNegatives, ref _publishedBloomNegatives, metrics.BloomNegatives);
            Advance(_bloomFalsePositives, ref _publishedBloomFalsePositives, metrics.BloomFalsePositives);
            Advance(_sqliteLookups, ref _publishedSqliteLookups, metrics.SqliteLookups);
            Advance(_duplicateHits, ref _publishedDuplicateHits, metrics.DuplicateHits);
            Advance(_membershipInserts, ref _publishedMembershipInserts, metrics.MembershipInserts);
            Advance(_membershipCleanupRows, ref _publishedCleanupRows, metrics.MembershipCleanupRows);
            Advance(_membershipCleanupFailures, ref _publishedCleanupFailures, metrics.MembershipCleanupFailures);
            Advance(_bloomRebuildSuccess, ref _publishedRebuildSuccess, metrics.BloomRebuildSuccess);
            Advance(_bloomRebuildFailures, ref _publishedRebuildFailures, metrics.BloomRebuildFailures);
            Advance(_freshAllocations, ref _publishedFreshAllocations, metrics.FreshAllocations);
            Advance(_reusedAllocations, ref _publishedReusedAllocations, metrics.ReusedAllocations);
            Advance(_allocationRequests, ref _publishedAllocationRequests, metrics.AllocationRequests);
            Advance(_allocationUnsettled, ref _publishedAllocationUnsettled, metrics.AllocationUnsettled);
            Advance(_allocationRejected, ref _publishedAllocationRejected, metrics.AllocationRejected);
            Advance(_allocationFailures, ref _publishedAllocationFailures, metrics.AllocationFailures);
            Advance(_inputBatchesReceived, ref _publishedInputBatchesReceived, metrics.InputBatchesReceived);
            Advance(_inputRecordsReceived, ref _publishedInputRecordsReceived, metrics.InputRecordsReceived);
            Advance(_inputAcks, ref _publishedInputAcks, metrics.InputAcks);
            Advance(_inputNacks, ref _publishedInputNacks, metrics.InputNacks);
            Advance(_deadLetters, ref _publishedDeadLetters, metrics.DeadLetters);
            Advance(_publicationSuccess, ref _publishedPublicationSuccess, metrics.PublicationSuccess);
            Advance(_publicationFailures, ref _publishedPublicationFailures, metrics.PublicationFailures);
            Advance(_callbacksApplied, ref _publishedCallbacksApplied, metrics.CallbacksApplied);
            Advance(_callbacksConfirmed, ref _publishedCallbacksConfirmed, metrics.CallbacksConfirmed);
            Advance(_callbacksUnmatched, ref _publishedCallbacksUnmatched, metrics.CallbacksUnmatched);
            Advance(_callbackAcks, ref _publishedCallbackAcks, metrics.CallbackAcks);
            Advance(_callbackNacks, ref _publishedCallbackNacks, metrics.CallbackNacks);
            Advance(_callbackNackRequeues, ref _publishedCallbackNackRequeues, metrics.CallbackNackRequeues);
            Advance(_callbackNackNoRequeues, ref _publishedCallbackNackNoRequeues, metrics.CallbackNackNoRequeues);
            Advance(_reconnects, ref _publishedReconnects, metrics.Reconnects);
            Advance(_checkpoints, ref _publishedCheckpoints, metrics.Checkpoints);
            Advance(_compactions, ref _publishedCompactions, metrics.Compactions);
            Advance(_checkpointWriteFailures, ref _publishedCheckpointWriteFailures, metrics.CheckpointWriteFailures);
            Advance(_reservations, ref _publishedReservations, metrics.Reservations);
            Advance(_reservationFailures, ref _publishedReservationFailures, metrics.ReservationFailures);
            Advance(_outboundResultFlushes, ref _publishedOutboundResultFlushes, metrics.OutboundResultFlushes);
            Advance(_outboundResultRecords, ref _publishedOutboundResultRecords, metrics.OutboundResultRecords);
            Advance(_outboundMembershipFlushes, ref _publishedOutboundMembershipFlushes, metrics.OutboundMembershipFlushes);
            Advance(_outboundMembershipRecords, ref _publishedOutboundMembershipRecords, metrics.OutboundMembershipRecords);
            Advance(_heartbeatPublishSuccess, ref _publishedHeartbeatPublishSuccess, metrics.HeartbeatPublishSuccess);
            Advance(_heartbeatPublishFailures, ref _publishedHeartbeatPublishFailures, metrics.HeartbeatPublishFailures);
            Advance(_recoverySuccess, ref _publishedRecoverySuccess, metrics.RecoverySuccess);
            Advance(_recoveryFailures, ref _publishedRecoveryFailures, metrics.RecoveryFailures);
            Advance(_operationsReceived, ref _publishedOperationsReceived, metrics.OperationsReceived);
            Advance(_operationsCompleted, ref _publishedOperationsCompleted, metrics.OperationsCompleted);
            Advance(_operationsFailed, ref _publishedOperationsFailed, metrics.OperationsFailed);
            Advance(_operationsRejected, ref _publishedOperationsRejected, metrics.OperationsRejected);
            _operationsInflight.WithLabels(_instance).Set(metrics.OperationsInflight);
            _operationsUnsettled.WithLabels(_instance).Set(metrics.OperationsUnsettled);
            _throughput.Observe(
                metrics.OperationsCompleted,
                metrics.OperationsReceived,
                Stopwatch.GetTimestamp(),
                Stopwatch.Frequency);
            _operationsCompletedPerSecond.WithLabels(_instance).Set(_throughput.CompletedPerSecond);
            _operationsReceivedPerSecond.WithLabels(_instance).Set(_throughput.ReceivedPerSecond);
            _bloomRebuildDurationSeconds.WithLabels(_instance).Set(metrics.BloomRebuildTicks / (double)Stopwatch.Frequency);
        }

        /// <summary>Writes the sampled registry and lock-free duration histograms as Prometheus text.</summary>
        /// <param name="stream">Destination stream.</param>
        /// <param name="metrics">Process-local counters that own the duration histograms.</param>
        /// <param name="cancellationToken">Cancels registry collection.</param>
        /// <returns>A task that completes when the exposition text has been written.</returns>
        internal async Task ExportAsync(Stream stream, NumberingMetrics metrics, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(stream);
            ArgumentNullException.ThrowIfNull(metrics);
            await _registry.CollectAndExportAsTextAsync(stream, cancellationToken).ConfigureAwait(false);
            var builder = new StringBuilder(4096);
            AppendHistogram(builder, "numbering_allocate_duration_seconds", "Allocation duration for one accepted input record.", metrics.AllocateDuration.Snapshot());
            AppendHistogram(builder, "numbering_reservation_duration_seconds", "Durable range reservation duration.", metrics.ReservationDuration.Snapshot());
            AppendHistogram(builder, "numbering_publish_wait_seconds", "Publication wait for one input batch after allocation.", metrics.PublishWaitDuration.Snapshot());
            AppendHistogram(builder, "numbering_callback_apply_duration_seconds", "Callback apply duration for one OverviewDB record.", metrics.CallbackApplyDuration.Snapshot());
            AppendHistogram(builder, "numbering_checkpoint_duration_seconds", "Checkpoint flush duration.", metrics.CheckpointDuration.Snapshot());
            AppendHistogram(builder, "numbering_membership_insert_duration_seconds", "Durable membership insert duration.", metrics.MembershipInsertDuration.Snapshot());
            AppendHistogram(builder, "numbering_membership_lookup_duration_seconds", "Membership identity lookup duration.", metrics.MembershipLookupDuration.Snapshot());
            AppendHistogram(builder, "numbering_membership_confirm_duration_seconds", "Durable membership confirmation transaction duration.", metrics.MembershipConfirmDuration.Snapshot());
            AppendHistogram(builder, "numbering_input_queue_wait_seconds", "Input work-channel wait before allocation.", metrics.InputQueueWaitDuration.Snapshot());
            AppendHistogram(builder, "numbering_linger_wait_seconds", "Outbound batch linger wait.", metrics.LingerWaitDuration.Snapshot());
            AppendHistogram(builder, "numbering_callback_queue_wait_seconds", "Callback work-channel wait before apply.", metrics.CallbackQueueWaitDuration.Snapshot());
            AppendHistogram(
                builder,
                "numbering_operation_duration_seconds",
                "Allocation-to-confirm duration for one completed article operation. NumberingService does not retain NMIB receive timestamps through callback confirmation, so this is not producer-to-callback latency.",
                metrics.OperationDuration.Snapshot());
            var bytes = Encoding.UTF8.GetBytes(builder.ToString());
            await stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Marks the process gauge down during exporter stop.</summary>
        internal void SetProcessAlive(bool alive) => _processAlive.WithLabels(_instance).Set(alive ? 1 : 0);

        /// <inheritdoc />
        public void Dispose()
        {
        }

        /// <summary>Copies a monotonic process-local counter into a Prometheus counter by publishing only the new delta.</summary>
        private void Advance(Counter counter, ref long published, long current)
        {
            var previous = Interlocked.Read(ref published);
            var delta = current - previous;
            if (delta <= 0)
            {
                return;
            }

            counter.WithLabels(_instance).Inc(delta);
            Interlocked.Exchange(ref published, current);
        }

        /// <summary>Samples membership WAL, allocator SQLite sizes, and data-volume free space.</summary>
        private void SampleFilesystem(MembershipIndex? identities)
        {
            if (identities is null)
            {
                return;
            }

            try
            {
                var membershipPath = identities.DatabasePath;
                _membershipWalBytes.WithLabels(_instance).Set(FileLength(membershipPath + "-wal"));
                var directory = Path.GetDirectoryName(membershipPath);
                if (!string.IsNullOrEmpty(directory))
                {
                    var allocatorPath = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
                    _allocatorDatabaseBytes.WithLabels(_instance).Set(
                        FileLength(allocatorPath) + FileLength(allocatorPath + "-wal") + FileLength(allocatorPath + "-shm"));
                    _allocatorWalBytes.WithLabels(_instance).Set(FileLength(allocatorPath + "-wal"));
                    var root = Path.GetPathRoot(Path.GetFullPath(directory));
                    if (!string.IsNullOrEmpty(root))
                    {
                        _dataDirectoryFreeBytes.WithLabels(_instance).Set(new DriveInfo(root).AvailableFreeSpace);
                    }
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
            {
            }
        }

        /// <summary>Samples cheap process, GC, and ThreadPool gauges.</summary>
        private void SampleProcess()
        {
            try
            {
                using var process = Process.GetCurrentProcess();
                _processWorkingSetBytes.WithLabels(_instance).Set(process.WorkingSet64);
            }
            catch (InvalidOperationException)
            {
            }

            _gcHeapBytes.WithLabels(_instance).Set(GC.GetTotalMemory(false));
            _gcGen0.WithLabels(_instance).Set(GC.CollectionCount(0));
            _gcGen1.WithLabels(_instance).Set(GC.CollectionCount(1));
            _gcGen2.WithLabels(_instance).Set(GC.CollectionCount(2));
            _threadPoolThreadCount.WithLabels(_instance).Set(ThreadPool.ThreadCount);
            _threadPoolPendingWork.WithLabels(_instance).Set(ThreadPool.PendingWorkItemCount);
        }

        /// <summary>Writes one Prometheus histogram family from a lock-free snapshot.</summary>
        private void AppendHistogram(StringBuilder builder, string name, string help, NumberingDurationHistogramSnapshot snapshot)
        {
            builder.Append("# HELP ").Append(name).Append(' ').Append(help).Append('\n');
            builder.Append("# TYPE ").Append(name).Append(" histogram\n");
            long cumulative = 0;
            for (var i = 0; i < NumberingDurationHistogram.DefaultUpperBoundsSeconds.Length; i++)
            {
                cumulative += snapshot.ExclusiveCounts[i];
                builder.Append(name)
                    .Append("_bucket{instance=\"")
                    .Append(_escapedInstance)
                    .Append("\",le=\"")
                    .Append(NumberingDurationHistogram.DefaultUpperBoundsSeconds[i].ToString(CultureInfo.InvariantCulture))
                    .Append("\"} ")
                    .Append(cumulative.ToString(CultureInfo.InvariantCulture))
                    .Append('\n');
            }

            cumulative += snapshot.ExclusiveCounts[^1];
            builder.Append(name)
                .Append("_bucket{instance=\"")
                .Append(_escapedInstance)
                .Append("\",le=\"+Inf\"} ")
                .Append(cumulative.ToString(CultureInfo.InvariantCulture))
                .Append('\n');
            builder.Append(name)
                .Append("_sum{instance=\"")
                .Append(_escapedInstance)
                .Append("\"} ")
                .Append(snapshot.SumSeconds.ToString(CultureInfo.InvariantCulture))
                .Append('\n');
            builder.Append(name)
                .Append("_count{instance=\"")
                .Append(_escapedInstance)
                .Append("\"} ")
                .Append(snapshot.Count.ToString(CultureInfo.InvariantCulture))
                .Append('\n');
        }

        /// <summary>Escapes a Prometheus label value.</summary>
        private static string EscapeLabel(string value) =>
            value.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("\"", "\\\"", StringComparison.Ordinal).Replace("\n", "\\n", StringComparison.Ordinal);

        /// <summary>Returns a file length, or 0 when the file is absent.</summary>
        private static long FileLength(string path) => File.Exists(path) ? new FileInfo(path).Length : 0;
    }
}
