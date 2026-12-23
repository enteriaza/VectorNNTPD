namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// ICMP latency probes under <c>BackFiller:IcmpProbe</c>.
    /// </summary>
    /// <remarks>
    /// Probing starts with the host. There is no enable switch. Each cycle sends
    /// <see cref="EchoCount"/> echoes to every catalog provider host and publishes the mean RTT
    /// of the successful replies. Targets are <c>BackFillerProviderDefinition.Host</c> values;
    /// the probe never acquires NNTP session leases.
    /// </remarks>
    internal sealed class BackFillerIcmpProbeOptions
    {
        /// <summary>Nested configuration key under <c>BackFiller</c>.</summary>
        internal const string SectionRelativeName = "IcmpProbe";

        /// <summary>Echoes sent to each host per cycle. Their successful RTTs are averaged.</summary>
        internal const int EchoCount = 5;

        /// <summary>Default interval between cycles: five minutes.</summary>
        internal const int DefaultIntervalSeconds = 300;

        /// <summary>Minimum probe interval in seconds.</summary>
        internal const int MinimumIntervalSeconds = 5;

        /// <summary>Maximum probe interval in seconds.</summary>
        internal const int MaximumIntervalSeconds = 3600;

        /// <summary>Default per-echo timeout. Five sequential echoes then take at most about 2.5 s on an unresponsive host.</summary>
        internal const int DefaultTimeoutMilliseconds = 500;

        /// <summary>Minimum per-echo timeout in milliseconds.</summary>
        internal const int MinimumTimeoutMilliseconds = 100;

        /// <summary>Maximum per-echo timeout in milliseconds.</summary>
        internal const int MaximumTimeoutMilliseconds = 30_000;

        /// <summary>Interval between probe cycles in seconds. Default 300 (five minutes). Range 5–3600.</summary>
        public int IntervalSeconds { get; set; } = DefaultIntervalSeconds;

        /// <summary>Per-echo ICMP timeout in milliseconds. Default 500. Range 100–30000.</summary>
        public int TimeoutMilliseconds { get; set; } = DefaultTimeoutMilliseconds;
    }
}
