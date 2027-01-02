namespace VectorNNTPD.NumberingService.Configuration
{
    /// <summary>
    /// Development-only OverviewDB simulator configuration bound from
    /// <see cref="SectionName"/>.
    /// </summary>
    public sealed class SimulatorOptions
    {
        /// <summary>Configuration section name.</summary>
        public const string SectionName = "OverviewDbSimulator";

        /// <summary>
        /// Simulator durable state directory. Relative paths resolve under the application base directory.
        /// </summary>
        public string DataDirectory { get; set; } = "overviewdb-simulator";

        /// <summary>
        /// Bounded concurrent NMOB processing workers. Must be at least 1.
        /// </summary>
        public int MaxConcurrentProcessing { get; set; } = 32;

        /// <summary>
        /// Simulated commit delay in milliseconds. Zero skips the delay.
        /// </summary>
        public int CommitDelayMs { get; set; }

        /// <summary>
        /// Callback delay after simulated commit, in milliseconds. Zero skips the delay.
        /// </summary>
        public int CallbackDelayMs { get; set; }

        /// <summary>
        /// When true, NMOB processing nacks and requeues before simulated commit.
        /// </summary>
        public bool FailBeforeCommit { get; set; }

        /// <summary>
        /// When true, NMOB is acknowledged after commit and callback publication is skipped.
        /// </summary>
        public bool FailAfterCommitBeforeCallback { get; set; }

        /// <summary>
        /// Callback confirm timeout. Required and must be greater than zero.
        /// Operational JSON value is 5,000 ms.
        /// </summary>
        public TimeSpan? PublishConfirmTimeout { get; set; }

        /// <summary>
        /// Callback tombstone bound. Required and must be at least 1.
        /// Operational JSON value is 256.
        /// </summary>
        public int? PublicationTombstoneLimit { get; set; }

        /// <summary>
        /// Consumer prefetch for NMOB and snapshot queues. Must be at least 1.
        /// </summary>
        public ushort Prefetch { get; set; } = 256;

        /// <summary>
        /// NMOB maximum body bytes. Required and must be at least the batch header plus CRC trailer.
        /// </summary>
        public int? MaxNmobBodyBytes { get; set; }

        /// <summary>
        /// NMCB maximum body bytes. Required and must be at least the batch header plus CRC trailer.
        /// </summary>
        public int? MaxNmcbBodyBytes { get; set; }

        /// <summary>
        /// Callback linger in milliseconds before a partial batch is persisted by the store.
        /// Zero is raised to 1 when the store starts batching.
        /// </summary>
        public int BatchLingerMs { get; set; } = 2;

        /// <summary>
        /// Maximum callback records assembled into one published batch. Must be at least 1.
        /// </summary>
        public int MaxBatchRecords { get; set; } = 2048;
    }
}
