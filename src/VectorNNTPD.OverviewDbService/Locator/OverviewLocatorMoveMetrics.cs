namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Process-wide locator movement counters. Labels never include Message-ID, newsgroup, article number, or partition identity.
    /// </summary>
    internal static class OverviewLocatorMoveMetrics
    {
        private static long _attemptCount;
        private static long _completedCount;
        private static long _failedCount;
        private static long _cancelledCount;
        private static long _indeterminateCount;
        private static long _totalElapsedMs;
        private static long _recordsCopied;
        private static long _catchUpRecords;
        private static long _verificationFailureCount;
        private static long _switchSuccessCount;
        private static long _switchFailureCount;
        private static long _recoveryCount;
        private static long _bytesCopied;

        /// <summary>Movement attempts started.</summary>
        public static long AttemptCount => Interlocked.Read(ref _attemptCount);

        /// <summary>Completed destination activations.</summary>
        public static long CompletedCount => Interlocked.Read(ref _completedCount);

        /// <summary>Failed attempts.</summary>
        public static long FailedCount => Interlocked.Read(ref _failedCount);

        /// <summary>Cancelled attempts.</summary>
        public static long CancelledCount => Interlocked.Read(ref _cancelledCount);

        /// <summary>Indeterminate attempts.</summary>
        public static long IndeterminateCount => Interlocked.Read(ref _indeterminateCount);

        /// <summary>Cumulative movement duration in milliseconds.</summary>
        public static long TotalElapsedMs => Interlocked.Read(ref _totalElapsedMs);

        /// <summary>Cumulative membership references copied.</summary>
        public static long RecordsCopied => Interlocked.Read(ref _recordsCopied);

        /// <summary>Cumulative final catch-up membership references.</summary>
        public static long CatchUpRecords => Interlocked.Read(ref _catchUpRecords);

        /// <summary>Verification failures.</summary>
        public static long VerificationFailureCount => Interlocked.Read(ref _verificationFailureCount);

        /// <summary>Successful ownership switches.</summary>
        public static long SwitchSuccessCount => Interlocked.Read(ref _switchSuccessCount);

        /// <summary>Failed ownership switches.</summary>
        public static long SwitchFailureCount => Interlocked.Read(ref _switchFailureCount);

        /// <summary>Recovery inspections.</summary>
        public static long RecoveryCount => Interlocked.Read(ref _recoveryCount);

        /// <summary>Cumulative copied identity octets.</summary>
        public static long BytesCopied => Interlocked.Read(ref _bytesCopied);

        /// <summary>Records one started attempt.</summary>
        public static void RecordAttempt() => Interlocked.Increment(ref _attemptCount);

        /// <summary>Records copied memberships.</summary>
        public static void RecordCopy(int records, int bytes)
        {
            Interlocked.Add(ref _recordsCopied, records);
            Interlocked.Add(ref _bytesCopied, bytes);
        }

        /// <summary>Records final catch-up memberships.</summary>
        public static void RecordCatchUp(int records) => Interlocked.Add(ref _catchUpRecords, records);

        /// <summary>Records a verification failure.</summary>
        public static void RecordVerificationFailure() => Interlocked.Increment(ref _verificationFailureCount);

        /// <summary>Records an ownership-switch outcome.</summary>
        public static void RecordSwitch(bool succeeded)
        {
            if (succeeded)
            {
                Interlocked.Increment(ref _switchSuccessCount);
            }
            else
            {
                Interlocked.Increment(ref _switchFailureCount);
            }
        }

        /// <summary>Records one recovery inspection.</summary>
        public static void RecordRecovery() => Interlocked.Increment(ref _recoveryCount);

        /// <summary>Records a terminal attempt outcome.</summary>
        public static void RecordOutcome(OverviewLocatorMoveStatus status, long elapsedMs)
        {
            Interlocked.Add(ref _totalElapsedMs, elapsedMs);
            switch (status)
            {
                case OverviewLocatorMoveStatus.Completed:
                    Interlocked.Increment(ref _completedCount);
                    break;
                case OverviewLocatorMoveStatus.Cancelled:
                    Interlocked.Increment(ref _cancelledCount);
                    break;
                case OverviewLocatorMoveStatus.Indeterminate:
                    Interlocked.Increment(ref _indeterminateCount);
                    break;
                default:
                    Interlocked.Increment(ref _failedCount);
                    break;
            }
        }
    }
}
