namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Process-wide locator rebuild counters. Labels never include Message-ID, newsgroup, article number, or partition identity.
    /// </summary>
    internal static class OverviewLocatorRebuildMetrics
    {
        private static long _attemptCount;
        private static long _completedCount;
        private static long _failedCount;
        private static long _cancelledCount;
        private static long _indeterminateCount;
        private static long _totalElapsedMs;
        private static long _partitionsEnumerated;
        private static long _partitionsVerified;
        private static long _referencesReconstructed;
        private static long _duplicateReferences;
        private static long _conflictCount;
        private static long _verificationFailureCount;

        /// <summary>Rebuild attempts started.</summary>
        public static long AttemptCount => Interlocked.Read(ref _attemptCount);

        /// <summary>Completed Open transitions.</summary>
        public static long CompletedCount => Interlocked.Read(ref _completedCount);

        /// <summary>Failed attempts.</summary>
        public static long FailedCount => Interlocked.Read(ref _failedCount);

        /// <summary>Cancelled attempts.</summary>
        public static long CancelledCount => Interlocked.Read(ref _cancelledCount);

        /// <summary>Indeterminate attempts.</summary>
        public static long IndeterminateCount => Interlocked.Read(ref _indeterminateCount);

        /// <summary>Cumulative rebuild duration in milliseconds.</summary>
        public static long TotalElapsedMs => Interlocked.Read(ref _totalElapsedMs);

        /// <summary>Cumulative partitions enumerated.</summary>
        public static long PartitionsEnumerated => Interlocked.Read(ref _partitionsEnumerated);

        /// <summary>Cumulative partitions verified.</summary>
        public static long PartitionsVerified => Interlocked.Read(ref _partitionsVerified);

        /// <summary>Cumulative unique references reconstructed.</summary>
        public static long ReferencesReconstructed => Interlocked.Read(ref _referencesReconstructed);

        /// <summary>Cumulative identical duplicate references collapsed.</summary>
        public static long DuplicateReferences => Interlocked.Read(ref _duplicateReferences);

        /// <summary>Conflicting membership assignments.</summary>
        public static long ConflictCount => Interlocked.Read(ref _conflictCount);

        /// <summary>Verification failures.</summary>
        public static long VerificationFailureCount => Interlocked.Read(ref _verificationFailureCount);

        /// <summary>Records one started attempt.</summary>
        public static void RecordAttempt() => Interlocked.Increment(ref _attemptCount);

        /// <summary>Records one classified outcome.</summary>
        /// <param name="status">Attempt outcome.</param>
        /// <param name="elapsedMs">Elapsed milliseconds.</param>
        /// <param name="partitionsEnumerated">Partitions enumerated.</param>
        /// <param name="partitionsVerified">Partitions verified.</param>
        /// <param name="referencesReconstructed">Unique references reconstructed.</param>
        /// <param name="duplicateReferences">Identical duplicates collapsed.</param>
        public static void RecordOutcome(
            OverviewLocatorRebuildStatus status,
            long elapsedMs,
            int partitionsEnumerated,
            int partitionsVerified,
            int referencesReconstructed,
            int duplicateReferences)
        {
            Interlocked.Add(ref _totalElapsedMs, elapsedMs);
            Interlocked.Add(ref _partitionsEnumerated, partitionsEnumerated);
            Interlocked.Add(ref _partitionsVerified, partitionsVerified);
            Interlocked.Add(ref _referencesReconstructed, referencesReconstructed);
            Interlocked.Add(ref _duplicateReferences, duplicateReferences);
            switch (status)
            {
                case OverviewLocatorRebuildStatus.Completed:
                    Interlocked.Increment(ref _completedCount);
                    break;
                case OverviewLocatorRebuildStatus.Cancelled:
                    Interlocked.Increment(ref _cancelledCount);
                    break;
                case OverviewLocatorRebuildStatus.Indeterminate:
                    Interlocked.Increment(ref _indeterminateCount);
                    break;
                default:
                    Interlocked.Increment(ref _failedCount);
                    break;
            }
        }

        /// <summary>Records a conflicting membership assignment.</summary>
        public static void RecordConflict() => Interlocked.Increment(ref _conflictCount);

        /// <summary>Records a verification failure.</summary>
        public static void RecordVerificationFailure() => Interlocked.Increment(ref _verificationFailureCount);
    }
}
