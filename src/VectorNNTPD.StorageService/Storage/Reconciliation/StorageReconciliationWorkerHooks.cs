namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>
    /// Optional deterministic hooks for tests (production passes <see langword="null"/>).
    /// </summary>
    /// <remarks>
    /// Hooks may block the worker; they must not mutate the authoritative SQLite index or
    /// perform repairs. Intended only for controlled filesystem races and restart barriers.
    /// </remarks>
    internal sealed class StorageReconciliationWorkerHooks
    {
        /// <summary>Invoked immediately before validating a physical segment path.</summary>
        public Func<string, CancellationToken, ValueTask>? BeforeValidateAsync { get; init; }

        /// <summary>
        /// Invoked after a file attempt (including lifecycle skips and I/O races), before throttle pacing.
        /// </summary>
        public Func<StorageReconciliationWorkerSnapshot, string, CancellationToken, ValueTask>? AfterFileAttemptAsync
        {
            get;
            init;
        }

        /// <summary>Peak concurrent validations observed (must remain 1 for Phase 1).</summary>
        public int MaxObservedConcurrentValidations => Volatile.Read(ref _maxConcurrent);

        /// <summary>Tracks one validation entering the critical section.</summary>
        public void EnterValidation()
        {
            var n = Interlocked.Increment(ref _active);
            while (true)
            {
                var max = Volatile.Read(ref _maxConcurrent);
                if (n <= max || Interlocked.CompareExchange(ref _maxConcurrent, n, max) == max)
                {
                    break;
                }
            }
        }

        /// <summary>Tracks one validation leaving the critical section.</summary>
        public void ExitValidation() => Interlocked.Decrement(ref _active);

        private int _active;
        private int _maxConcurrent;
    }
}
