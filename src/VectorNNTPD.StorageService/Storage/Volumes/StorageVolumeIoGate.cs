namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Result of attempting to admit volume I/O.</summary>
    public enum StorageVolumeIoAdmissionResult
    {
        /// <summary>Admission granted; caller must dispose the lease.</summary>
        Admitted = 0,

        /// <summary>Volume state rejects new I/O.</summary>
        RejectedState = 1,

        /// <summary>Outstanding operation limit reached.</summary>
        RejectedBusy = 2,

        /// <summary>Gate is shutting down.</summary>
        RejectedShutdown = 3,

        /// <summary>
        /// Reserved for caller-cancellation admission outcomes. <see cref="StorageVolumeIoGate.TryAdmit"/>
        /// does not return this value today; cancelled drains surface via
        /// <see cref="StorageVolumeIoGate.DrainAsync"/> throwing <see cref="OperationCanceledException"/>.
        /// </summary>
        Cancelled = 4,
    }

    /// <summary>Per-volume bounded I/O admission gate (state + concurrency).</summary>
    /// <remarks>
    /// <para>
    /// Healthy and Recovering admit (Recovering uses a reduced outstanding limit).
    /// Failed / Missing / Suspect / Offline / Unconfigured reject new admissions.
    /// No unbounded queues and no synchronous waits on async I/O.
    /// </para>
    /// <para>
    /// The volume health monitor keeps gate state synchronized with the volume state machine.
    /// Callers that need fail-closed admission must invoke <see cref="TryAdmit"/> on the
    /// specific volume they will touch. The current NNTP <c>ARTICLE</c> /
    /// <see cref="VectorNNTPD.StorageService.Storage.Hot.IHotArticleStore.OpenReadAsync"/> path
    /// does <strong>not</strong> call <see cref="TryAdmit"/>; it relies on segment leases and
    /// filesystem I/O classification (see <c>docs/storage.md</c>). Migration destination writes
    /// use <c>IJbodMigrationDestinationHealth</c>, not this gate's admission API.
    /// </para>
    /// </remarks>
    public sealed class StorageVolumeIoGate
    {
        /// <summary>Healthy-state outstanding operation limit.</summary>
        private readonly int _maxOutstanding;
        /// <summary>Recovering-state outstanding operation limit (at most the healthy limit).</summary>
        private readonly int _recoveringMaxOutstanding;
        /// <summary>Current admitted outstanding operations.</summary>
        private int _outstanding;
        /// <summary>Cumulative rejected <see cref="TryAdmit"/> attempts.</summary>
        private int _rejected;
        /// <summary>Non-zero after <see cref="BeginShutdown"/>; rejects new admissions.</summary>
        private int _shutdown;
        /// <summary>Mirrored <see cref="StorageVolumeState"/> as an int for volatile access.</summary>
        private int _state = (int)StorageVolumeState.Unconfigured;

        /// <summary>Creates a gate with configured limits.</summary>
        /// <param name="maxOutstanding">Healthy-state outstanding limit (≥ 1).</param>
        /// <param name="recoveringMaxOutstanding">Recovering-state limit (≥ 1; capped to <paramref name="maxOutstanding"/>).</param>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when either limit is less than 1.</exception>
        public StorageVolumeIoGate(int maxOutstanding, int recoveringMaxOutstanding)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(maxOutstanding, 1);
            ArgumentOutOfRangeException.ThrowIfLessThan(recoveringMaxOutstanding, 1);
            _maxOutstanding = maxOutstanding;
            _recoveringMaxOutstanding = Math.Min(recoveringMaxOutstanding, maxOutstanding);
        }

        /// <summary>Current outstanding operations.</summary>
        public int Outstanding => Volatile.Read(ref _outstanding);

        /// <summary>Cumulative rejected admissions.</summary>
        public int RejectedAdmissions => Volatile.Read(ref _rejected);

        /// <summary>Updates the gate from the volume state machine.</summary>
        public void SetState(StorageVolumeState state) =>
            Volatile.Write(ref _state, (int)state);

        /// <summary>Stops new admissions during shutdown.</summary>
        public void BeginShutdown() => Interlocked.Exchange(ref _shutdown, 1);

        /// <summary>Attempts to admit one operation under the current state and outstanding limit.</summary>
        /// <param name="lease">Non-null lease when admitted; dispose to release capacity.</param>
        /// <returns>Admission outcome; never <see cref="StorageVolumeIoAdmissionResult.Cancelled"/>.</returns>
        /// <remarks>
        /// Callers that require fail-closed volume I/O must use this API. The NNTP <c>ARTICLE</c> /
        /// <c>OpenReadAsync</c> path does not call <see cref="TryAdmit"/>.
        /// </remarks>
        public StorageVolumeIoAdmissionResult TryAdmit(out StorageVolumeIoLease? lease)
        {
            lease = null;
            if (Volatile.Read(ref _shutdown) != 0)
            {
                Interlocked.Increment(ref _rejected);
                return StorageVolumeIoAdmissionResult.RejectedShutdown;
            }

            var state = (StorageVolumeState)Volatile.Read(ref _state);
            if (!StorageVolumeStateMachine.AllowsIoAdmission(state))
            {
                Interlocked.Increment(ref _rejected);
                return StorageVolumeIoAdmissionResult.RejectedState;
            }

            var limit = StorageVolumeStateMachine.IsGradualAdmission(state)
                ? _recoveringMaxOutstanding
                : _maxOutstanding;

            while (true)
            {
                var current = Volatile.Read(ref _outstanding);
                if (current >= limit)
                {
                    Interlocked.Increment(ref _rejected);
                    return StorageVolumeIoAdmissionResult.RejectedBusy;
                }

                if (Interlocked.CompareExchange(ref _outstanding, current + 1, current) == current)
                {
                    lease = new StorageVolumeIoLease(this);
                    return StorageVolumeIoAdmissionResult.Admitted;
                }
            }
        }

        /// <summary>Waits for outstanding operations to drain or cancellation.</summary>
        /// <param name="budget">Maximum wait before returning with remaining outstanding work.</param>
        /// <param name="cancellationToken">Cancellation token; throws when cancelled.</param>
        public async Task DrainAsync(TimeSpan budget, CancellationToken cancellationToken)
        {
            var deadline = TimeProvider.System.GetUtcNow() + budget;
            while (Volatile.Read(ref _outstanding) > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (TimeProvider.System.GetUtcNow() >= deadline)
                {
                    return;
                }

                await Task.Delay(10, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Releases one outstanding slot when a lease is disposed.</summary>
        internal void Release() => Interlocked.Decrement(ref _outstanding);
    }

    /// <summary>Lease that must be disposed to release gate capacity.</summary>
    public sealed class StorageVolumeIoLease : IDisposable
    {
        /// <summary>Owning gate; cleared once on dispose.</summary>
        private StorageVolumeIoGate? _gate;

        /// <summary>Creates a lease that releases <paramref name="gate"/> capacity on dispose.</summary>
        /// <param name="gate">Gate that admitted the operation.</param>
        internal StorageVolumeIoLease(StorageVolumeIoGate gate) => _gate = gate;

        /// <inheritdoc />
        public void Dispose()
        {
            var gate = Interlocked.Exchange(ref _gate, null);
            gate?.Release();
        }
    }

    /// <summary>Holds one <see cref="StorageVolumeIoGate"/> per volume id.</summary>
    public sealed class StorageVolumeIoGateSet
    {
        /// <summary>Healthy-state outstanding operation limit.</summary>
        private readonly int _maxOutstanding;
        /// <summary>Recovering-state outstanding operation limit (at most the healthy limit).</summary>
        private readonly int _recoveringMaxOutstanding;
        /// <summary>Gates keyed by <see cref="StorageVolumeId.Value"/>.</summary>
        private readonly Dictionary<string, StorageVolumeIoGate> _gates = new(StringComparer.Ordinal);
        /// <summary>Protects gate dictionary mutations.</summary>
        private readonly Lock _sync = new();

        /// <summary>Creates the gate set.</summary>
        public StorageVolumeIoGateSet(int maxOutstanding, int recoveringMaxOutstanding)
        {
            _maxOutstanding = maxOutstanding;
            _recoveringMaxOutstanding = recoveringMaxOutstanding;
        }

        /// <summary>Gets or creates the gate for <paramref name="volumeId"/>.</summary>
        public StorageVolumeIoGate GetOrCreate(StorageVolumeId volumeId)
        {
            lock (_sync)
            {
                if (!_gates.TryGetValue(volumeId.Value, out var gate))
                {
                    gate = new StorageVolumeIoGate(_maxOutstanding, _recoveringMaxOutstanding);
                    _gates[volumeId.Value] = gate;
                }

                return gate;
            }
        }

        /// <summary>All gates snapshot.</summary>
        public IReadOnlyList<StorageVolumeIoGate> Snapshot()
        {
            lock (_sync)
            {
                return _gates.Values.ToArray();
            }
        }

        /// <summary>Begins shutdown on every gate.</summary>
        public void BeginShutdown()
        {
            lock (_sync)
            {
                foreach (var gate in _gates.Values)
                {
                    gate.BeginShutdown();
                }
            }
        }

        /// <summary>Drains all gates within <paramref name="budget"/>.</summary>
        public async Task DrainAllAsync(TimeSpan budget, CancellationToken cancellationToken)
        {
            var gates = Snapshot();
            if (gates.Count == 0)
            {
                return;
            }

            var per = TimeSpan.FromMilliseconds(Math.Max(1, budget.TotalMilliseconds / gates.Count));
            foreach (var gate in gates)
            {
                await gate.DrainAsync(per, cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
