namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Process-wide locator lookup RPC counters. Labels never include Message-ID, newsgroup, or article number.
    /// </summary>
    internal static class OverviewLocatorLookupMetrics
    {
        private static long _successCount;
        private static long _failureCount;
        private static long _totalElapsedMs;
        private static long _returnedMembershipCount;
        private static long _rpcFailureCount;

        /// <summary>Found or NotFound outcomes after a successful shard query.</summary>
        public static long SuccessCount => Interlocked.Read(ref _successCount);

        /// <summary>Failed or indeterminate lookup outcomes.</summary>
        public static long FailureCount => Interlocked.Read(ref _failureCount);

        /// <summary>Cumulative recorded lookup RPC latency in milliseconds.</summary>
        public static long TotalElapsedMs => Interlocked.Read(ref _totalElapsedMs);

        /// <summary>Cumulative memberships returned by successful Found lookups.</summary>
        public static long ReturnedMembershipCount => Interlocked.Read(ref _returnedMembershipCount);

        /// <summary>Remote locator lookup transport or decode failures.</summary>
        public static long RpcFailureCount => Interlocked.Read(ref _rpcFailureCount);

        /// <summary>Records one classified lookup outcome and its latency.</summary>
        /// <param name="status">Classified status.</param>
        /// <param name="membershipCount">Returned membership count. Zero unless Found.</param>
        /// <param name="elapsedMs">Elapsed milliseconds.</param>
        public static void Record(OverviewLocatorRpcStatus status, int membershipCount, long elapsedMs)
        {
            Interlocked.Add(ref _totalElapsedMs, elapsedMs);
            if (status is OverviewLocatorRpcStatus.Found or OverviewLocatorRpcStatus.NotFound)
            {
                Interlocked.Increment(ref _successCount);
                if (status == OverviewLocatorRpcStatus.Found)
                {
                    Interlocked.Add(ref _returnedMembershipCount, membershipCount);
                }
            }
            else
            {
                Interlocked.Increment(ref _failureCount);
            }
        }

        /// <summary>Records one remote locator lookup transport or decode failure.</summary>
        public static void RecordRpcFailure() => Interlocked.Increment(ref _rpcFailureCount);
    }
}
