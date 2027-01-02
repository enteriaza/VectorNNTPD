namespace VectorNNTPD.NumberingService.Diagnostics
{
    /// <summary>
    /// Development simulator counters.
    /// Updates use interlocked operations and may be read concurrently.
    /// </summary>
    internal sealed class SimulatorMetrics
    {
        /// <summary>Consumed NMOB deliveries, including redeliveries.</summary>
        private long _consumed;

        /// <summary>Simulated membership commits.</summary>
        private long _commits;

        /// <summary>Callback batches submitted for publication.</summary>
        private long _callbacksPublished;

        /// <summary>Pending outbox rows dispatched after a successful confirm.</summary>
        private long _callbackDispatchSuccess;

        /// <summary>Consumed NMOB deliveries marked redelivered.</summary>
        private long _redeliveries;

        /// <summary>Rejected, injected, or exception NMOB failures.</summary>
        private long _failures;

        /// <summary>NMOB deliveries currently in the work channel or being processed.</summary>
        private long _inFlight;

        /// <summary>Durable persist batches written by the store.</summary>
        private long _persistBatches;

        /// <summary>Records included in persist batches.</summary>
        private long _persistRecords;

        /// <summary>NMOB records decoded from consumed batches.</summary>
        private long _consumedRecords;

        /// <summary>Accumulated persist-batch stopwatch ticks.</summary>
        private long _persistTicks;

        /// <summary>Accumulated wait ticks until a queued commit became durable.</summary>
        private long _commitWaitTicks;

        /// <summary>Commit-wait samples.</summary>
        private long _commitWaitSamples;

        /// <summary>Records one consumed NMOB delivery.</summary>
        /// <param name="redelivered"><see langword="true"/> when the broker marked the delivery redelivered.</param>
        internal void RecordConsumed(bool redelivered)
        {
            Interlocked.Increment(ref _consumed);
            if (redelivered)
            {
                Interlocked.Increment(ref _redeliveries);
            }
        }

        /// <summary>Records one simulated membership commit.</summary>
        internal void RecordCommit() => Interlocked.Increment(ref _commits);

        /// <summary>Records one callback batch submitted for publication.</summary>
        internal void RecordCallbackPublished() => Interlocked.Increment(ref _callbacksPublished);

        /// <summary>Records one pending outbox row dispatched after a successful confirm.</summary>
        internal void RecordDispatchSuccess() => Interlocked.Increment(ref _callbackDispatchSuccess);

        /// <summary>Records one NMOB processing failure.</summary>
        internal void RecordFailure() => Interlocked.Increment(ref _failures);

        /// <summary>Adjusts the in-flight NMOB count.</summary>
        /// <param name="delta">Positive on enqueue; negative when processing finishes.</param>
        internal void AddInFlight(int delta) => Interlocked.Add(ref _inFlight, delta);

        /// <summary>Adds decoded NMOB records from one consumed batch.</summary>
        /// <param name="records">Record count in the decoded batch.</param>
        internal void RecordConsumedRecords(int records) => Interlocked.Add(ref _consumedRecords, records);

        /// <summary>Records one durable persist batch.</summary>
        /// <param name="records">Callback records written in the batch.</param>
        internal void RecordPersistBatch(int records)
        {
            Interlocked.Increment(ref _persistBatches);
            Interlocked.Add(ref _persistRecords, records);
        }

        /// <summary>Adds persist duration.</summary>
        /// <param name="ticks">Stopwatch ticks spent writing one persist batch.</param>
        internal void RecordPersistDuration(long ticks) => Interlocked.Add(ref _persistTicks, ticks);

        /// <summary>Adds wait time until a queued commit became durable.</summary>
        /// <param name="ticks">Stopwatch ticks from enqueue to completion.</param>
        internal void RecordCommitWait(long ticks)
        {
            Interlocked.Add(ref _commitWaitTicks, ticks);
            Interlocked.Increment(ref _commitWaitSamples);
        }

        /// <summary>Gets consumed NMOB deliveries.</summary>
        internal long Consumed => Interlocked.Read(ref _consumed);

        /// <summary>Gets simulated membership commits.</summary>
        internal long Commits => Interlocked.Read(ref _commits);

        /// <summary>Gets callback batches submitted for publication.</summary>
        internal long CallbacksPublished => Interlocked.Read(ref _callbacksPublished);

        /// <summary>Gets outbox rows dispatched after a successful confirm.</summary>
        internal long CallbackDispatchSuccess => Interlocked.Read(ref _callbackDispatchSuccess);

        /// <summary>Gets redelivered NMOB deliveries.</summary>
        internal long Redeliveries => Interlocked.Read(ref _redeliveries);

        /// <summary>Gets NMOB processing failures.</summary>
        internal long Failures => Interlocked.Read(ref _failures);

        /// <summary>Gets the current in-flight NMOB count.</summary>
        internal long InFlight => Interlocked.Read(ref _inFlight);

        /// <summary>Gets durable persist batches.</summary>
        internal long PersistBatches => Interlocked.Read(ref _persistBatches);

        /// <summary>Gets records included in persist batches.</summary>
        internal long PersistRecords => Interlocked.Read(ref _persistRecords);

        /// <summary>Gets decoded NMOB records.</summary>
        internal long ConsumedRecords => Interlocked.Read(ref _consumedRecords);

        /// <summary>Gets accumulated persist ticks.</summary>
        internal long PersistTicks => Interlocked.Read(ref _persistTicks);

        /// <summary>Gets accumulated commit-wait ticks.</summary>
        internal long CommitWaitTicks => Interlocked.Read(ref _commitWaitTicks);

        /// <summary>Gets commit-wait samples.</summary>
        internal long CommitWaitSamples => Interlocked.Read(ref _commitWaitSamples);
    }
}
