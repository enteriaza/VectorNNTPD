using System.Diagnostics;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>Why the partition writer closed a commit group.</summary>
    internal enum GroupCloseReason
    {
        /// <summary>The group reached <see cref="PartitionOptions.MaxPendingRecords"/>.</summary>
        MaxRecords,

        /// <summary>The linger interval expired before the group filled.</summary>
        LingerExpired,

        /// <summary>The writer committed without waiting because linger is disabled or the maximum is 1.</summary>
        Immediate,

        /// <summary>The ingest channel completed while the group was still filling.</summary>
        ChannelClosed,
    }

    /// <summary>One durable partition group commit observed by benchmark diagnostics.</summary>
    internal readonly record struct PartitionCommitSample(
        int SubmissionRecords,
        int SubmissionBatches,
        int ExpandedRecords,
        GroupCloseReason Reason,
        double FillMs,
        double CommitMs);

    /// <summary>Monotonic linger timing for one traced group.</summary>
    internal sealed class LingerTimingSample
    {
        /// <summary>Admission timestamp of the first batch, or zero when unknown.</summary>
        public long FirstAdmitTimestamp { get; init; }

        /// <summary>Timestamp when the writer accepted the first batch.</summary>
        public long FirstAcceptTimestamp { get; init; }

        /// <summary>Configured linger deadline timestamp.</summary>
        public long DeadlineTimestamp { get; set; }

        /// <summary>Timestamp when the linger timer wait started.</summary>
        public long TimerWaitStartTimestamp { get; set; }

        /// <summary>Timestamp when the linger timer wait completed, or zero if the timer did not fire.</summary>
        public long TimerWaitCompleteTimestamp { get; set; }

        /// <summary>Arrival timestamps of batches that joined after the first accept.</summary>
        public List<long> ArrivalTimestamps { get; } = [];

        /// <summary>Timestamp when the writer decided to close the group.</summary>
        public long CloseTimestamp { get; set; }

        /// <summary>Timestamp when durable commit started.</summary>
        public long CommitStartTimestamp { get; set; }

        /// <summary>Timestamp when durable commit completed.</summary>
        public long CommitCompleteTimestamp { get; set; }

        /// <summary>Writer-channel items still queued when the group closed.</summary>
        public int ChannelDepthAtClose { get; set; }

        /// <summary>Configured linger in milliseconds.</summary>
        public double ConfiguredIntervalMs { get; init; }

        /// <summary>Measured group-fill duration.</summary>
        public double FillMs => PartitionCommitTrace.ElapsedMs(FirstAcceptTimestamp, CloseTimestamp);

        /// <summary>Measured timer wait duration, or zero if the timer did not fire.</summary>
        public double TimerWaitMs =>
            TimerWaitCompleteTimestamp == 0
                ? 0
                : PartitionCommitTrace.ElapsedMs(TimerWaitStartTimestamp, TimerWaitCompleteTimestamp);

        /// <summary>Timer completion minus the configured deadline.</summary>
        public double OvershootMs =>
            TimerWaitCompleteTimestamp == 0
                ? 0
                : PartitionCommitTrace.ElapsedMs(DeadlineTimestamp, TimerWaitCompleteTimestamp);

        /// <summary>Fill time not spent waiting for the linger timer.</summary>
        public double NonTimerFillMs => Math.Max(0, FillMs - TimerWaitMs);
    }

    /// <summary>
    /// Optional in-process recorder for partition group commits.
    /// </summary>
    /// <remarks>
    /// Production ingestion leaves this unset. Benchmark code uses it to measure actual group sizes and close reasons
    /// without changing acknowledgement or durability behaviour.
    /// </remarks>
    internal sealed class PartitionCommitTrace
    {
        private readonly List<PartitionCommitSample> _samples = [];
        private readonly List<LingerTimingSample> _linger = [];
        private readonly List<double> _admissionWaitsMs = [];
        private readonly object _gate = new();

        /// <summary>Recorded durable group commits in completion order.</summary>
        internal IReadOnlyList<PartitionCommitSample> Samples
        {
            get
            {
                lock (_gate)
                {
                    return [.. _samples];
                }
            }
        }

        /// <summary>Recorded linger timings in completion order.</summary>
        internal IReadOnlyList<LingerTimingSample> LingerSamples
        {
            get
            {
                lock (_gate)
                {
                    return [.. _linger];
                }
            }
        }

        /// <summary>Recorded admission wait durations in milliseconds.</summary>
        internal IReadOnlyList<double> AdmissionWaitsMs
        {
            get
            {
                lock (_gate)
                {
                    return [.. _admissionWaitsMs];
                }
            }
        }

        /// <summary>Clears recorded samples so a later measurement window can exclude warmup.</summary>
        internal void Clear()
        {
            lock (_gate)
            {
                _samples.Clear();
                _linger.Clear();
                _admissionWaitsMs.Clear();
            }
        }

        /// <summary>Records one completed durable group commit.</summary>
        /// <param name="sample">Measured group commit.</param>
        internal void Record(PartitionCommitSample sample)
        {
            lock (_gate)
            {
                _samples.Add(sample);
            }
        }

        /// <summary>Records one linger timing sample.</summary>
        /// <param name="sample">Measured linger timings.</param>
        internal void RecordLinger(LingerTimingSample sample)
        {
            lock (_gate)
            {
                _linger.Add(sample);
            }
        }

        /// <summary>Records one admission wait. Zero means the batch was admitted immediately.</summary>
        /// <param name="waitMs">Time spent waiting for admission.</param>
        internal void RecordAdmission(double waitMs)
        {
            lock (_gate)
            {
                _admissionWaitsMs.Add(waitMs);
            }
        }

        /// <summary>Starts a timing sample when tracing is enabled.</summary>
        /// <returns>The current timestamp, or zero when unused.</returns>
        internal static long Start() => Stopwatch.GetTimestamp();

        /// <summary>Converts a timestamp delta to milliseconds.</summary>
        /// <param name="start">Timestamp from <see cref="Start"/>.</param>
        /// <returns>Elapsed milliseconds.</returns>
        internal static double ElapsedMs(long start) =>
            ElapsedMs(start, Stopwatch.GetTimestamp());

        /// <summary>Converts two monotonic timestamps to milliseconds.</summary>
        /// <param name="start">Start timestamp.</param>
        /// <param name="end">End timestamp.</param>
        /// <returns>Elapsed milliseconds.</returns>
        internal static double ElapsedMs(long start, long end) =>
            start == 0 || end == 0 ? 0 : (end - start) * 1000.0 / Stopwatch.Frequency;

        /// <summary>Converts a millisecond interval to Stopwatch ticks.</summary>
        /// <param name="milliseconds">Interval in milliseconds.</param>
        /// <returns>Tick count.</returns>
        internal static long TicksFromMs(double milliseconds) =>
            (long)(milliseconds * Stopwatch.Frequency / 1000.0);
    }
}
