namespace VectorNNTPD.NumberingService.Diagnostics
{
    /// <summary>
    /// Derives rolling operations/sec from cumulative counters over the actual elapsed sample interval.
    /// </summary>
    /// <remarks>
    /// Cumulative counters remain the source of truth. This sampler never resets those counters.
    /// The configured exporter cadence is only the intended sampling period. Rates divide counter
    /// deltas by the monotonic timestamp difference between observations, so a delayed or stretched
    /// sample does not inflate throughput by assuming the configured interval. The first observation
    /// after process start, a non-positive elapsed interval, or a counter that moved backwards
    /// reports zero rather than a negative or infinite rate.
    /// </remarks>
    internal sealed class NumberingThroughputSampler
    {
        /// <summary>Default sampling cadence matching the Pushgateway sample period. Not the rate denominator.</summary>
        internal static readonly TimeSpan DefaultInterval = TimeSpan.FromSeconds(5);

        private long _previousCompleted;
        private long _previousReceived;
        private long _previousTimestamp;
        private bool _hasSample;

        /// <summary>Gets completed article operations per second from the last successful interval.</summary>
        internal double CompletedPerSecond { get; private set; }

        /// <summary>Gets received article operations per second from the last successful interval.</summary>
        internal double ReceivedPerSecond { get; private set; }

        /// <summary>
        /// Updates rolling rates from the current cumulative counters.
        /// </summary>
        /// <param name="completed">Current completed-operation counter.</param>
        /// <param name="received">Current received-operation counter.</param>
        /// <param name="timestamp">Current monotonic timestamp, typically <c>Stopwatch.GetTimestamp()</c>.</param>
        /// <param name="timestampFrequency">Ticks per second of <paramref name="timestamp"/>.</param>
        internal void Observe(long completed, long received, long timestamp, long timestampFrequency)
        {
            if (timestampFrequency <= 0)
            {
                CompletedPerSecond = 0;
                ReceivedPerSecond = 0;
                return;
            }

            if (!_hasSample)
            {
                Rebase(completed, received, timestamp);
                CompletedPerSecond = 0;
                ReceivedPerSecond = 0;
                return;
            }

            var elapsedTicks = timestamp - _previousTimestamp;
            if (elapsedTicks <= 0 || completed < _previousCompleted || received < _previousReceived)
            {
                Rebase(completed, received, timestamp);
                CompletedPerSecond = 0;
                ReceivedPerSecond = 0;
                return;
            }

            var elapsedSeconds = elapsedTicks / (double)timestampFrequency;
            if (elapsedSeconds <= 0)
            {
                Rebase(completed, received, timestamp);
                CompletedPerSecond = 0;
                ReceivedPerSecond = 0;
                return;
            }

            CompletedPerSecond = (completed - _previousCompleted) / elapsedSeconds;
            ReceivedPerSecond = (received - _previousReceived) / elapsedSeconds;
            Rebase(completed, received, timestamp);
        }

        /// <summary>Stores the current counters as the baseline for the next interval.</summary>
        private void Rebase(long completed, long received, long timestamp)
        {
            _previousCompleted = completed;
            _previousReceived = received;
            _previousTimestamp = timestamp;
            _hasSample = true;
        }
    }
}
