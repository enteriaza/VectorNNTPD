namespace VectorNNTPD.NumberingService.Diagnostics
{
    /// <summary>
    /// Process-local numbering counters used by tests and benchmark reports.
    /// Counters are updated with interlocked operations and may be read concurrently.
    /// </summary>
    internal sealed class NumberingMetrics
    {
        /// <summary>Newly allocated article identities.</summary>
        private long _freshAllocations;

        /// <summary>Idempotent identity reuses.</summary>
        private long _reusedAllocations;

        /// <summary>Acknowledged input deliveries.</summary>
        private long _inputAcks;

        /// <summary>Successfully confirmed publications.</summary>
        private long _publicationSuccess;

        /// <summary>Applied OverviewDB callbacks.</summary>
        private long _callbacksApplied;

        /// <summary>Dead-lettered malformed input batches.</summary>
        private long _deadLetters;

        /// <summary>Current callback-queue backlog.</summary>
        private long _callbackBacklog;

        /// <summary>RabbitMQ consumer recoveries.</summary>
        private long _reconnects;

        /// <summary>Appended checkpoint records.</summary>
        private long _checkpoints;

        /// <summary>Compacted checkpoint partitions.</summary>
        private long _compactions;

        /// <summary>Nacked or requeued input deliveries.</summary>
        private long _inputNacks;

        /// <summary>Accumulated allocation stopwatch ticks.</summary>
        private long _allocateTicks;

        /// <summary>Allocation-duration samples.</summary>
        private long _stageSamples;

        /// <summary>Durable range reservations.</summary>
        private long _reservations;

        /// <summary>Accumulated reservation stopwatch ticks.</summary>
        private long _reservationTicks;

        /// <summary>NMRB result flushes.</summary>
        private long _outboundResultFlushes;

        /// <summary>NMRB result records.</summary>
        private long _outboundResultRecords;

        /// <summary>NMOB membership flushes.</summary>
        private long _outboundMembershipFlushes;

        /// <summary>NMOB membership records.</summary>
        private long _outboundMembershipRecords;

        /// <summary>Accumulated input-queue wait ticks.</summary>
        private long _inputQueueWaitTicks;

        /// <summary>Input-queue wait samples.</summary>
        private long _inputQueueSamples;

        /// <summary>Accumulated publication-wait ticks.</summary>
        private long _publishWaitTicks;

        /// <summary>Publication-wait samples.</summary>
        private long _publishWaitSamples;

        /// <summary>Accumulated callback-queue wait ticks.</summary>
        private long _callbackQueueWaitTicks;

        /// <summary>Callback-queue wait samples.</summary>
        private long _callbackQueueSamples;

        /// <summary>Accumulated callback-apply ticks.</summary>
        private long _callbackApplyTicks;

        /// <summary>Accumulated checkpoint-write ticks.</summary>
        private long _checkpointTicks;

        /// <summary>Checkpoint-duration samples.</summary>
        private long _checkpointDurationSamples;

        /// <summary>Accumulated linger-wait ticks.</summary>
        private long _lingerWaitTicks;

        /// <summary>Linger-wait samples.</summary>
        private long _lingerWaitSamples;

        /// <summary>Current unexpired membership count.</summary>
        private long _membershipCount;

        /// <summary>Current membership database size in bytes.</summary>
        private long _membershipDatabaseBytes;

        /// <summary>Current Bloom filter memory in bytes.</summary>
        private long _bloomMemoryBytes;

        /// <summary>Bloom lookups that could not skip SQLite as a definite miss.</summary>
        private long _bloomPositives;

        /// <summary>Bloom lookups that skipped SQLite.</summary>
        private long _bloomNegatives;

        /// <summary>Exact SQLite identity lookups.</summary>
        private long _sqliteLookups;

        /// <summary>SQLite-confirmed duplicate hits.</summary>
        private long _duplicateHits;

        /// <summary>Bloom positives with no matching SQLite identity.</summary>
        private long _bloomFalsePositives;

        /// <summary>Membership rows removed by retention cleanup.</summary>
        private long _membershipCleanupRows;

        /// <summary>Failed membership cleanup or rebuild operations.</summary>
        private long _membershipCleanupFailures;

        /// <summary>Last Bloom rebuild duration in stopwatch ticks.</summary>
        private long _bloomRebuildTicks;

        /// <summary>Successful Bloom rebuilds.</summary>
        private long _bloomRebuildSuccess;

        /// <summary>Failed Bloom rebuilds.</summary>
        private long _bloomRebuildFailures;

        /// <summary>Durable membership rows inserted.</summary>
        private long _membershipInserts;

        /// <summary>1 when the serving Bloom filter is complete.</summary>
        private long _bloomComplete;

        /// <summary>1 when the membership SQLite store is usable.</summary>
        private long _membershipStoreHealthy = 1;

        /// <summary>Records one newly allocated article identity.</summary>
        internal void RecordFresh() => Interlocked.Increment(ref _freshAllocations);

        /// <summary>Records one idempotent reuse of an existing identity.</summary>
        internal void RecordReuse() => Interlocked.Increment(ref _reusedAllocations);

        /// <summary>Records one acknowledged input delivery.</summary>
        internal void RecordInputAck() => Interlocked.Increment(ref _inputAcks);

        /// <summary>Records one successfully confirmed publication.</summary>
        internal void RecordPublicationSuccess() => Interlocked.Increment(ref _publicationSuccess);

        /// <summary>Records one applied OverviewDB callback.</summary>
        internal void RecordCallbackApplied() => Interlocked.Increment(ref _callbacksApplied);

        /// <summary>Records one dead-lettered malformed input batch.</summary>
        internal void RecordDeadLetter() => Interlocked.Increment(ref _deadLetters);

        /// <summary>Sets the current callback-queue backlog.</summary>
        /// <param name="value">Outstanding callback deliveries.</param>
        internal void SetCallbackBacklog(long value) => Interlocked.Exchange(ref _callbackBacklog, value);

        /// <summary>Records one RabbitMQ consumer recovery.</summary>
        internal void RecordReconnect() => Interlocked.Increment(ref _reconnects);

        /// <summary>Records one appended checkpoint record.</summary>
        internal void RecordCheckpoint() => Interlocked.Increment(ref _checkpoints);

        /// <summary>Records one compacted checkpoint partition.</summary>
        internal void RecordCompaction() => Interlocked.Increment(ref _compactions);

        /// <summary>Records one nacked or requeued input delivery.</summary>
        internal void RecordInputNack() => Interlocked.Increment(ref _inputNacks);

        /// <summary>Records allocation duration for one input record.</summary>
        /// <param name="allocateTicks">Stopwatch ticks spent in allocation.</param>
        internal void RecordAllocate(long allocateTicks)
        {
            Interlocked.Add(ref _allocateTicks, allocateTicks);
            Interlocked.Increment(ref _stageSamples);
        }

        /// <summary>Records callback-apply duration.</summary>
        /// <param name="ticks">Stopwatch ticks spent applying one callback batch.</param>
        internal void RecordCallbackApply(long ticks) => Interlocked.Add(ref _callbackApplyTicks, ticks);

        /// <summary>Records one durable range reservation.</summary>
        internal void RecordReservation() => Interlocked.Increment(ref _reservations);

        /// <summary>Adds reservation latency.</summary>
        /// <param name="ticks">Stopwatch ticks spent reserving one range.</param>
        internal void RecordReservationLatency(long ticks) => Interlocked.Add(ref _reservationTicks, ticks);

        /// <summary>Records one outbound batch flush.</summary>
        /// <param name="membership"><see langword="true"/> for an NMOB membership flush; otherwise an NMRB result flush.</param>
        /// <param name="records">Records published in the flush.</param>
        internal void RecordOutboundFlush(bool membership, int records)
        {
            if (membership)
            {
                Interlocked.Increment(ref _outboundMembershipFlushes);
                Interlocked.Add(ref _outboundMembershipRecords, records);
            }
            else
            {
                Interlocked.Increment(ref _outboundResultFlushes);
                Interlocked.Add(ref _outboundResultRecords, records);
            }
        }

        /// <summary>Adds input-queue wait time.</summary>
        /// <param name="ticks">Stopwatch ticks from enqueue to worker start.</param>
        internal void RecordInputQueueWait(long ticks)
        {
            Interlocked.Add(ref _inputQueueWaitTicks, ticks);
            Interlocked.Increment(ref _inputQueueSamples);
        }

        /// <summary>Adds publication wait time for one input batch.</summary>
        /// <param name="ticks">Stopwatch ticks spent waiting for outbound publication.</param>
        internal void RecordPublishWait(long ticks)
        {
            Interlocked.Add(ref _publishWaitTicks, ticks);
            Interlocked.Increment(ref _publishWaitSamples);
        }

        /// <summary>Adds callback-queue wait time.</summary>
        /// <param name="ticks">Stopwatch ticks from enqueue to worker start.</param>
        internal void RecordCallbackQueueWait(long ticks)
        {
            Interlocked.Add(ref _callbackQueueWaitTicks, ticks);
            Interlocked.Increment(ref _callbackQueueSamples);
        }

        /// <summary>Adds checkpoint write duration.</summary>
        /// <param name="ticks">Stopwatch ticks spent writing the current checkpoint set.</param>
        internal void RecordCheckpointDuration(long ticks)
        {
            Interlocked.Add(ref _checkpointTicks, ticks);
            Interlocked.Increment(ref _checkpointDurationSamples);
        }

        /// <summary>Adds outbound linger wait time.</summary>
        /// <param name="ticks">Stopwatch ticks spent lingering before a partial flush.</param>
        internal void RecordLingerWait(long ticks)
        {
            Interlocked.Add(ref _lingerWaitTicks, ticks);
            Interlocked.Increment(ref _lingerWaitSamples);
        }

        /// <summary>Gets newly allocated article identities.</summary>
        internal long FreshAllocations => Interlocked.Read(ref _freshAllocations);

        /// <summary>Gets idempotent identity reuses.</summary>
        internal long ReusedAllocations => Interlocked.Read(ref _reusedAllocations);

        /// <summary>Gets acknowledged input deliveries.</summary>
        internal long InputAcks => Interlocked.Read(ref _inputAcks);

        /// <summary>Gets successfully confirmed publications.</summary>
        internal long PublicationSuccess => Interlocked.Read(ref _publicationSuccess);

        /// <summary>Gets applied OverviewDB callbacks.</summary>
        internal long CallbacksApplied => Interlocked.Read(ref _callbacksApplied);

        /// <summary>Gets dead-lettered input batches.</summary>
        internal long DeadLetters => Interlocked.Read(ref _deadLetters);

        /// <summary>Gets the current callback backlog.</summary>
        internal long CallbackBacklog => Interlocked.Read(ref _callbackBacklog);

        /// <summary>Gets RabbitMQ consumer recoveries.</summary>
        internal long Reconnects => Interlocked.Read(ref _reconnects);

        /// <summary>Gets appended checkpoint records.</summary>
        internal long Checkpoints => Interlocked.Read(ref _checkpoints);

        /// <summary>Gets compacted checkpoint partitions.</summary>
        internal long Compactions => Interlocked.Read(ref _compactions);

        /// <summary>Gets nacked or requeued input deliveries.</summary>
        internal long InputNacks => Interlocked.Read(ref _inputNacks);

        /// <summary>Gets accumulated allocation ticks.</summary>
        internal long AllocateTicks => Interlocked.Read(ref _allocateTicks);

        /// <summary>Gets allocation-duration samples.</summary>
        internal long StageSamples => Interlocked.Read(ref _stageSamples);

        /// <summary>Gets durable range reservations.</summary>
        internal long Reservations => Interlocked.Read(ref _reservations);

        /// <summary>Gets accumulated reservation ticks.</summary>
        internal long ReservationTicks => Interlocked.Read(ref _reservationTicks);

        /// <summary>Gets NMRB result flushes.</summary>
        internal long OutboundResultFlushes => Interlocked.Read(ref _outboundResultFlushes);

        /// <summary>Gets NMRB result records.</summary>
        internal long OutboundResultRecords => Interlocked.Read(ref _outboundResultRecords);

        /// <summary>Gets NMOB membership flushes.</summary>
        internal long OutboundMembershipFlushes => Interlocked.Read(ref _outboundMembershipFlushes);

        /// <summary>Gets NMOB membership records.</summary>
        internal long OutboundMembershipRecords => Interlocked.Read(ref _outboundMembershipRecords);

        /// <summary>Gets accumulated input-queue wait ticks.</summary>
        internal long InputQueueWaitTicks => Interlocked.Read(ref _inputQueueWaitTicks);

        /// <summary>Gets input-queue wait samples.</summary>
        internal long InputQueueSamples => Interlocked.Read(ref _inputQueueSamples);

        /// <summary>Gets accumulated publication-wait ticks.</summary>
        internal long PublishWaitTicks => Interlocked.Read(ref _publishWaitTicks);

        /// <summary>Gets publication-wait samples.</summary>
        internal long PublishWaitSamples => Interlocked.Read(ref _publishWaitSamples);

        /// <summary>Gets accumulated callback-queue wait ticks.</summary>
        internal long CallbackQueueWaitTicks => Interlocked.Read(ref _callbackQueueWaitTicks);

        /// <summary>Gets callback-queue wait samples.</summary>
        internal long CallbackQueueSamples => Interlocked.Read(ref _callbackQueueSamples);

        /// <summary>Gets accumulated callback-apply ticks.</summary>
        internal long CallbackApplyTicks => Interlocked.Read(ref _callbackApplyTicks);

        /// <summary>Gets accumulated checkpoint-write ticks.</summary>
        internal long CheckpointTicks => Interlocked.Read(ref _checkpointTicks);

        /// <summary>Gets checkpoint-duration samples.</summary>
        internal long CheckpointDurationSamples => Interlocked.Read(ref _checkpointDurationSamples);

        /// <summary>Gets accumulated linger-wait ticks.</summary>
        internal long LingerWaitTicks => Interlocked.Read(ref _lingerWaitTicks);

        /// <summary>Gets linger-wait samples.</summary>
        internal long LingerWaitSamples => Interlocked.Read(ref _lingerWaitSamples);

        /// <summary>Sets the current unexpired membership count.</summary>
        /// <param name="value">Unexpired membership rows.</param>
        internal void SetMembershipCount(long value) => Interlocked.Exchange(ref _membershipCount, value);

        /// <summary>Sets the current membership database size.</summary>
        /// <param name="value">Database, WAL, and SHM bytes.</param>
        internal void SetMembershipDatabaseBytes(long value) => Interlocked.Exchange(ref _membershipDatabaseBytes, value);

        /// <summary>Sets the current Bloom filter memory.</summary>
        /// <param name="value">Bloom bit-array bytes.</param>
        internal void SetBloomMemoryBytes(long value) => Interlocked.Exchange(ref _bloomMemoryBytes, value);

        /// <summary>Records one Bloom positive that required SQLite verification.</summary>
        internal void RecordBloomPositive() => Interlocked.Increment(ref _bloomPositives);

        /// <summary>Records one Bloom negative that skipped SQLite.</summary>
        internal void RecordBloomNegative() => Interlocked.Increment(ref _bloomNegatives);

        /// <summary>Records one exact SQLite identity lookup.</summary>
        internal void RecordSqliteLookup() => Interlocked.Increment(ref _sqliteLookups);

        /// <summary>Records one SQLite-confirmed duplicate hit.</summary>
        internal void RecordDuplicateHit() => Interlocked.Increment(ref _duplicateHits);

        /// <summary>Records one Bloom false-positive candidate.</summary>
        internal void RecordBloomFalsePositive() => Interlocked.Increment(ref _bloomFalsePositives);

        /// <summary>Records rows removed by one retention cleanup batch.</summary>
        /// <param name="rows">Rows deleted by the batch.</param>
        internal void RecordMembershipCleanup(int rows) => Interlocked.Add(ref _membershipCleanupRows, rows);

        /// <summary>Records one membership cleanup or rebuild failure.</summary>
        internal void RecordMembershipCleanupFailure() => Interlocked.Increment(ref _membershipCleanupFailures);

        /// <summary>Records newly inserted membership rows.</summary>
        /// <param name="rows">Rows committed by one insert batch.</param>
        internal void RecordMembershipInsert(int rows)
        {
            if (rows > 0)
            {
                Interlocked.Add(ref _membershipInserts, rows);
            }
        }

        /// <summary>Sets whether the serving Bloom filter is complete.</summary>
        /// <param name="complete"><see langword="true"/> when a Bloom miss may skip SQLite.</param>
        internal void SetBloomComplete(bool complete) => Interlocked.Exchange(ref _bloomComplete, complete ? 1 : 0);

        /// <summary>Sets whether the membership SQLite store is usable.</summary>
        /// <param name="healthy"><see langword="true"/> when membership lookups and inserts can proceed.</param>
        internal void SetMembershipStoreHealthy(bool healthy) => Interlocked.Exchange(ref _membershipStoreHealthy, healthy ? 1 : 0);

        /// <summary>Records one Bloom rebuild outcome.</summary>
        /// <param name="ticks">Stopwatch ticks spent rebuilding.</param>
        /// <param name="success"><see langword="true"/> when the rebuild completed.</param>
        internal void RecordBloomRebuild(long ticks, bool success)
        {
            Interlocked.Exchange(ref _bloomRebuildTicks, ticks);
            if (success)
            {
                Interlocked.Increment(ref _bloomRebuildSuccess);
            }
            else
            {
                Interlocked.Increment(ref _bloomRebuildFailures);
                Interlocked.Increment(ref _membershipCleanupFailures);
            }
        }

        /// <summary>Gets the current unexpired membership count.</summary>
        internal long MembershipCount => Interlocked.Read(ref _membershipCount);

        /// <summary>Gets the current membership database size in bytes.</summary>
        internal long MembershipDatabaseBytes => Interlocked.Read(ref _membershipDatabaseBytes);

        /// <summary>Gets the current Bloom filter memory in bytes.</summary>
        internal long BloomMemoryBytes => Interlocked.Read(ref _bloomMemoryBytes);

        /// <summary>Gets Bloom positive lookups.</summary>
        internal long BloomPositives => Interlocked.Read(ref _bloomPositives);

        /// <summary>Gets Bloom negative lookups.</summary>
        internal long BloomNegatives => Interlocked.Read(ref _bloomNegatives);

        /// <summary>Gets exact SQLite identity lookups.</summary>
        internal long SqliteLookups => Interlocked.Read(ref _sqliteLookups);

        /// <summary>Gets SQLite-confirmed duplicate hits.</summary>
        internal long DuplicateHits => Interlocked.Read(ref _duplicateHits);

        /// <summary>Gets Bloom false-positive candidates.</summary>
        internal long BloomFalsePositives => Interlocked.Read(ref _bloomFalsePositives);

        /// <summary>Gets membership rows removed by retention cleanup.</summary>
        internal long MembershipCleanupRows => Interlocked.Read(ref _membershipCleanupRows);

        /// <summary>Gets membership cleanup or rebuild failures.</summary>
        internal long MembershipCleanupFailures => Interlocked.Read(ref _membershipCleanupFailures);

        /// <summary>Gets the last Bloom rebuild duration in stopwatch ticks.</summary>
        internal long BloomRebuildTicks => Interlocked.Read(ref _bloomRebuildTicks);

        /// <summary>Gets successful Bloom rebuilds.</summary>
        internal long BloomRebuildSuccess => Interlocked.Read(ref _bloomRebuildSuccess);

        /// <summary>Gets failed Bloom rebuilds.</summary>
        internal long BloomRebuildFailures => Interlocked.Read(ref _bloomRebuildFailures);

        /// <summary>Gets durable membership rows inserted.</summary>
        internal long MembershipInserts => Interlocked.Read(ref _membershipInserts);

        /// <summary>Gets whether the serving Bloom filter is complete.</summary>
        internal bool BloomComplete => Interlocked.Read(ref _bloomComplete) == 1;

        /// <summary>Gets whether the membership SQLite store is usable.</summary>
        internal bool MembershipStoreHealthy => Interlocked.Read(ref _membershipStoreHealthy) == 1;
    }
}
