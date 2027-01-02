namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Process-wide group-less lookup counters. Labels never include Message-ID, newsgroup, article number, or partition identity.
    /// </summary>
    internal static class OverviewMessageIdLookupMetrics
    {
        private static long _lookupCount;
        private static long _foundCount;
        private static long _notFoundCount;
        private static long _failureCount;
        private static long _totalElapsedMs;
        private static long _returnedMembershipCount;
        private static long _locatorRpcFailureCount;

        /// <summary>Completed group-less lookups, including failures.</summary>
        public static long LookupCount => Interlocked.Read(ref _lookupCount);

        /// <summary>Complete Found outcomes.</summary>
        public static long FoundCount => Interlocked.Read(ref _foundCount);

        /// <summary>Confirmed NotFound outcomes.</summary>
        public static long NotFoundCount => Interlocked.Read(ref _notFoundCount);

        /// <summary>Unavailable, conflict, invalid, or indeterminate outcomes.</summary>
        public static long FailureCount => Interlocked.Read(ref _failureCount);

        /// <summary>Cumulative recorded lookup latency in milliseconds.</summary>
        public static long TotalElapsedMs => Interlocked.Read(ref _totalElapsedMs);

        /// <summary>Cumulative verified memberships returned by Found outcomes.</summary>
        public static long ReturnedMembershipCount => Interlocked.Read(ref _returnedMembershipCount);

        /// <summary>Remote locator lookup transport or decode failures.</summary>
        public static long LocatorRpcFailureCount => Interlocked.Read(ref _locatorRpcFailureCount);

        /// <summary>Records one classified group-less lookup outcome.</summary>
        /// <param name="status">Classified status.</param>
        /// <param name="membershipCount">Verified membership count. Zero unless Found.</param>
        /// <param name="elapsedMs">Elapsed milliseconds.</param>
        public static void Record(OverviewMessageIdLookupStatus status, int membershipCount, long elapsedMs)
        {
            Interlocked.Increment(ref _lookupCount);
            Interlocked.Add(ref _totalElapsedMs, elapsedMs);
            switch (status)
            {
                case OverviewMessageIdLookupStatus.Found:
                    Interlocked.Increment(ref _foundCount);
                    Interlocked.Add(ref _returnedMembershipCount, membershipCount);
                    break;
                case OverviewMessageIdLookupStatus.NotFound:
                    Interlocked.Increment(ref _notFoundCount);
                    break;
                default:
                    Interlocked.Increment(ref _failureCount);
                    break;
            }
        }

        /// <summary>Records one remote locator lookup transport or decode failure.</summary>
        public static void RecordLocatorRpcFailure()
        {
            Interlocked.Increment(ref _locatorRpcFailureCount);
            OverviewLocatorLookupMetrics.RecordRpcFailure();
        }
    }
}
