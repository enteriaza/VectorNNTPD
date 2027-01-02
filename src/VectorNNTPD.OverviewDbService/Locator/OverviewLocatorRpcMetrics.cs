namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Process-wide locator RPC counters. Labels never include Message-ID, article number, or producer identity.
    /// </summary>
    internal static class OverviewLocatorRpcMetrics
    {
        private static long _successCount;
        private static long _failureCount;
        private static long _totalElapsedMs;

        /// <summary>Successful durable or already-present outcomes.</summary>
        public static long SuccessCount => Interlocked.Read(ref _successCount);

        /// <summary>Failed or indeterminate outcomes.</summary>
        public static long FailureCount => Interlocked.Read(ref _failureCount);

        /// <summary>Cumulative recorded RPC latency in milliseconds.</summary>
        public static long TotalElapsedMs => Interlocked.Read(ref _totalElapsedMs);

        /// <summary>Records one classified outcome and its latency.</summary>
        /// <param name="status">Classified status.</param>
        /// <param name="elapsedMs">Elapsed milliseconds.</param>
        public static void Record(OverviewLocatorRpcStatus status, long elapsedMs)
        {
            Interlocked.Add(ref _totalElapsedMs, elapsedMs);
            if (status is OverviewLocatorRpcStatus.Durable or OverviewLocatorRpcStatus.AlreadyPresent)
            {
                Interlocked.Increment(ref _successCount);
            }
            else
            {
                Interlocked.Increment(ref _failureCount);
            }
        }
    }
}
