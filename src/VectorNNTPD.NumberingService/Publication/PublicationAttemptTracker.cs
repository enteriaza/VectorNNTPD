namespace VectorNNTPD.NumberingService.Publication
{
    /// <summary>
    /// Serialized publication-attempt state for one publisher-channel generation.
    /// </summary>
    /// <remarks>
    /// Timeout, confirm, nack, and return processing for one attempt enter one lock.
    /// An attempt leaves active outstanding state only once. Late events attach only to tombstones.
    /// Correlation state is retained until <see cref="TryCleanupAfterQuiescence"/> succeeds.
    /// The operational confirm timeout is 5 seconds and the operational tombstone limit is 256; both values are
    /// supplied by the caller.
    /// </remarks>
    internal sealed class PublicationAttemptTracker
    {
        /// <summary>Serializes registration, settlement, timeout, retirement, and cleanup.</summary>
        private readonly Lock _gate = new();

        /// <summary>Active outstanding attempts keyed by channel-local publish sequence.</summary>
        private readonly Dictionary<ulong, ActiveAttempt> _active = [];

        /// <summary>Tombstones for attempts that left active state without a live confirm/nack/return pairing.</summary>
        private readonly Dictionary<ulong, Tombstone> _tombstones = [];

        /// <summary>Maximum retained tombstones. Operational default is 256. Reaching the bound does not drop live tombstones.</summary>
        private readonly int _tombstoneLimit;

        /// <summary>Clock used for confirm deadlines.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Confirm deadline interval. Operational default is 5 seconds.</summary>
        private readonly TimeSpan _confirmTimeout;

        /// <summary>In-flight callback count. Quiescence requires this to be 0 after detach and dispose.</summary>
        private int _inFlightCallbacks;

        /// <summary>Set when the generation is retired. New registrations then fail.</summary>
        private bool _retired;

        /// <summary>Set after confirm handlers have been detached.</summary>
        private bool _handlersDetached;

        /// <summary>Set after the channel has been disposed.</summary>
        private bool _channelDisposed;

        /// <summary>Set after correlation dictionaries have been dropped.</summary>
        private bool _cleaned;

        /// <summary>Completed when retirement, detach, dispose, and zero in-flight callbacks have all been observed.</summary>
        private readonly TaskCompletionSource _quiescent = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Creates a tracker for one publisher-channel generation.</summary>
        /// <param name="publisherChannelGeneration">Local monotonic publisher-channel generation.</param>
        /// <param name="confirmTimeout">Per-attempt confirm deadline. Must be positive. Operational default is 5 seconds.</param>
        /// <param name="tombstoneLimit">Maximum retained tombstones. Must be at least 1. Operational default is 256.</param>
        /// <param name="timeProvider">Clock used for confirm deadlines.</param>
        /// <exception cref="ArgumentOutOfRangeException">
        /// Thrown when <paramref name="confirmTimeout"/> is not positive or <paramref name="tombstoneLimit"/> is less than 1.
        /// </exception>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="timeProvider"/> is <see langword="null"/>.</exception>
        internal PublicationAttemptTracker(
            long publisherChannelGeneration,
            TimeSpan confirmTimeout,
            int tombstoneLimit,
            TimeProvider timeProvider)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(confirmTimeout, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfLessThan(tombstoneLimit, 1);
            ArgumentNullException.ThrowIfNull(timeProvider);
            PublisherChannelGeneration = publisherChannelGeneration;
            _confirmTimeout = confirmTimeout;
            _tombstoneLimit = tombstoneLimit;
            _timeProvider = timeProvider;
        }

        /// <summary>Gets the local publisher-channel generation.</summary>
        /// <value>The generation assigned when this tracker was created.</value>
        internal long PublisherChannelGeneration { get; }

        /// <summary>Gets the number of active outstanding attempts.</summary>
        /// <value>Count of attempts that have not yet left active state.</value>
        internal int ActiveCount
        {
            get
            {
                lock (_gate)
                {
                    return _active.Count;
                }
            }
        }

        /// <summary>Gets the number of retained tombstones.</summary>
        /// <value>Count of sequences retained for late confirm, nack, or return events.</value>
        internal int TombstoneCount
        {
            get
            {
                lock (_gate)
                {
                    return _tombstones.Count;
                }
            }
        }

        /// <summary>Gets whether the tombstone bound has been reached.</summary>
        /// <value>
        /// <see langword="true"/> when retained tombstones are greater than or equal to the configured limit.
        /// Live tombstones are not dropped to stay under the bound.
        /// </value>
        internal bool TombstoneBoundReached
        {
            get
            {
                lock (_gate)
                {
                    return _tombstones.Count >= _tombstoneLimit;
                }
            }
        }

        /// <summary>Gets whether this generation has been retired.</summary>
        /// <value><see langword="true"/> after <see cref="Retire"/>.</value>
        internal bool IsRetired
        {
            get
            {
                lock (_gate)
                {
                    return _retired;
                }
            }
        }

        /// <summary>Registers a newly published attempt in active outstanding state.</summary>
        /// <param name="publishSequence">Channel-local publish sequence.</param>
        /// <param name="logicalPublication">Caller-owned logical publication identity. Must not be <see langword="null"/>.</param>
        /// <returns>A handle whose completion is the first serialized terminal outcome.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="logicalPublication"/> is <see langword="null"/>.</exception>
        /// <exception cref="ObjectDisposedException">Thrown when the generation is retired or cleaned.</exception>
        /// <exception cref="InvalidOperationException">Thrown when the sequence is already active or tombstoned.</exception>
        internal PublicationAttemptHandle Register(ulong publishSequence, object logicalPublication)
        {
            ArgumentNullException.ThrowIfNull(logicalPublication);
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_retired || _cleaned, this);
                if (_active.ContainsKey(publishSequence) || _tombstones.ContainsKey(publishSequence))
                {
                    throw new InvalidOperationException("Publish sequence is already correlated on this channel generation.");
                }

                var attempt = new ActiveAttempt(
                    publishSequence,
                    logicalPublication,
                    _timeProvider.GetUtcNow() + _confirmTimeout);
                _active.Add(publishSequence, attempt);
                return new PublicationAttemptHandle(this, publishSequence, attempt.Completion.Task);
            }
        }

        /// <summary>Enters a callback associated with this channel generation.</summary>
        /// <remarks>Must be paired with <see cref="ExitCallback"/> so quiescence can complete.</remarks>
        internal void EnterCallback() => Interlocked.Increment(ref _inFlightCallbacks);

        /// <summary>Leaves a callback associated with this channel generation.</summary>
        /// <remarks>Completes quiescence when this is the last in-flight callback after retirement, detach, and dispose.</remarks>
        internal void ExitCallback()
        {
            if (Interlocked.Decrement(ref _inFlightCallbacks) == 0)
            {
                TryCompleteQuiescence();
            }
        }

        /// <summary>Processes a positive confirm, including a multiple-ack range.</summary>
        /// <param name="deliveryTag">Confirmed sequence, or the inclusive upper bound when <paramref name="multiple"/> is set.</param>
        /// <param name="multiple">When <see langword="true"/>, settles every active or tombstoned sequence less than or equal to the tag.</param>
        /// <returns>Outcomes settled from active attempts. Late confirms on tombstones produce no outcome.</returns>
        internal IReadOnlyList<PublicationAttemptOutcome> ProcessConfirm(ulong deliveryTag, bool multiple)
        {
            lock (_gate)
            {
                return ProcessConfirmOrNackLocked(deliveryTag, multiple, nack: false);
            }
        }

        /// <summary>Processes a negative confirm, including a multiple-nack range.</summary>
        /// <param name="deliveryTag">Nacked sequence, or the inclusive upper bound when <paramref name="multiple"/> is set.</param>
        /// <param name="multiple">When <see langword="true"/>, settles every active or tombstoned sequence less than or equal to the tag.</param>
        /// <returns>Outcomes settled from active attempts. Late nacks on tombstones produce no outcome.</returns>
        internal IReadOnlyList<PublicationAttemptOutcome> ProcessNack(ulong deliveryTag, bool multiple)
        {
            lock (_gate)
            {
                return ProcessConfirmOrNackLocked(deliveryTag, multiple, nack: true);
            }
        }

        /// <summary>
        /// Processes a mandatory return correlated by publish sequence.
        /// </summary>
        /// <param name="publishSequence">Channel-local sequence recovered from the return header.</param>
        /// <returns>
        /// Outcomes settled by this return, or <see langword="null"/> when the return cannot be correlated
        /// and the channel must be retired.
        /// </returns>
        /// <remarks>
        /// A return observed while the attempt is still active records the return. Settlement waits until a confirm or
        /// nack is also seen, then fails the attempt. A return after timeout retirement is stored on the tombstone.
        /// </remarks>
        internal IReadOnlyList<PublicationAttemptOutcome>? ProcessReturn(ulong publishSequence)
        {
            lock (_gate)
            {
                if (_cleaned)
                {
                    return [];
                }

                if (_active.TryGetValue(publishSequence, out var attempt))
                {
                    attempt.Returned = true;
                    if (attempt.ConfirmSeen || attempt.NackSeen)
                    {
                        return [SettleActiveLocked(attempt, PublicationAttemptStatus.Failed)];
                    }

                    return [];
                }

                if (_tombstones.TryGetValue(publishSequence, out var tombstone))
                {
                    tombstone.LateReturn = true;
                    return [];
                }

                return null;
            }
        }

        /// <summary>Applies timeout retirement to every active attempt whose deadline has elapsed.</summary>
        /// <returns>
        /// Outcomes for attempts moved to tombstones. A returned attempt settles
        /// <see cref="PublicationAttemptStatus.Failed"/>; otherwise the outcome is
        /// <see cref="PublicationAttemptStatus.Uncertain"/>. A retired or cleaned generation returns an empty list.
        /// </returns>
        internal IReadOnlyList<PublicationAttemptOutcome> ProcessTimeouts()
        {
            lock (_gate)
            {
                if (_cleaned || _retired)
                {
                    return [];
                }

                var now = _timeProvider.GetUtcNow();
                List<PublicationAttemptOutcome>? outcomes = null;
                foreach (var attempt in _active.Values.ToArray())
                {
                    if (attempt.Deadline > now)
                    {
                        continue;
                    }

                    outcomes ??= [];
                    var status = attempt.Returned
                        ? PublicationAttemptStatus.Failed
                        : PublicationAttemptStatus.Uncertain;
                    outcomes.Add(RetireActiveToTombstoneLocked(attempt, status));
                }

                return outcomes ?? (IReadOnlyList<PublicationAttemptOutcome>)[];
            }
        }

        /// <summary>
        /// Retires the generation: prevents new publications and marks unresolved active attempts uncertain.
        /// </summary>
        /// <returns>
        /// Outcomes for attempts moved to tombstones. A returned attempt settles
        /// <see cref="PublicationAttemptStatus.Failed"/>; otherwise the outcome is
        /// <see cref="PublicationAttemptStatus.Uncertain"/>. A second retire returns an empty list.
        /// </returns>
        internal IReadOnlyList<PublicationAttemptOutcome> Retire()
        {
            lock (_gate)
            {
                if (_retired)
                {
                    return [];
                }

                _retired = true;
                List<PublicationAttemptOutcome> outcomes = [];
                foreach (var attempt in _active.Values.ToArray())
                {
                    var status = attempt.Returned
                        ? PublicationAttemptStatus.Failed
                        : PublicationAttemptStatus.Uncertain;
                    outcomes.Add(RetireActiveToTombstoneLocked(attempt, status));
                }

                return outcomes;
            }
        }

        /// <summary>Records that event handlers have been detached.</summary>
        internal void MarkHandlersDetached()
        {
            lock (_gate)
            {
                _handlersDetached = true;
            }

            TryCompleteQuiescence();
        }

        /// <summary>Records that the channel has been disposed.</summary>
        internal void MarkChannelDisposed()
        {
            lock (_gate)
            {
                _channelDisposed = true;
            }

            TryCompleteQuiescence();
        }

        /// <summary>Waits until retirement, detach, dispose, and callback quiescence have all been observed.</summary>
        /// <param name="cancellationToken">Cancels the wait.</param>
        /// <returns>A task that completes when the generation is quiescent.</returns>
        internal Task WaitForQuiescenceAsync(CancellationToken cancellationToken) =>
            _quiescent.Task.WaitAsync(cancellationToken);

        /// <summary>
        /// Drops active state and tombstones only after retirement, detach, dispose, and callback quiescence.
        /// </summary>
        /// <returns>
        /// <see langword="true"/> when cleanup has completed, including a repeated call after a prior success.
        /// <see langword="false"/> when retirement, detach, dispose, or callback idle has not yet been observed.
        /// </returns>
        internal bool TryCleanupAfterQuiescence()
        {
            lock (_gate)
            {
                if (_cleaned)
                {
                    return true;
                }

                if (!_retired || !_handlersDetached || !_channelDisposed || Volatile.Read(ref _inFlightCallbacks) != 0)
                {
                    return false;
                }

                _active.Clear();
                _tombstones.Clear();
                _cleaned = true;
                return true;
            }
        }

        /// <summary>Gets whether correlation state has been cleaned up.</summary>
        /// <value><see langword="true"/> after a successful <see cref="TryCleanupAfterQuiescence"/>.</value>
        internal bool IsCleaned
        {
            get
            {
                lock (_gate)
                {
                    return _cleaned;
                }
            }
        }

        /// <summary>Settles confirm or nack for one sequence or an inclusive multiple range.</summary>
        /// <param name="deliveryTag">Sequence or inclusive upper bound.</param>
        /// <param name="multiple">When <see langword="true"/>, walks every active and tombstoned sequence at or below the tag.</param>
        /// <param name="nack"><see langword="true"/> for a negative confirm.</param>
        /// <returns>Outcomes settled from active attempts.</returns>
        private List<PublicationAttemptOutcome> ProcessConfirmOrNackLocked(ulong deliveryTag, bool multiple, bool nack)
        {
            if (_cleaned)
            {
                return [];
            }

            List<PublicationAttemptOutcome>? outcomes = null;
            if (multiple)
            {
                foreach (var sequence in CollectSequencesLocked(deliveryTag))
                {
                    var settled = SettleConfirmOrNackLocked(sequence, nack);
                    if (settled is { } outcome)
                    {
                        outcomes ??= [];
                        outcomes.Add(outcome);
                    }
                }
            }
            else
            {
                var settled = SettleConfirmOrNackLocked(deliveryTag, nack);
                if (settled is { } outcome)
                {
                    outcomes ??= [];
                    outcomes.Add(outcome);
                }
            }

            return outcomes ?? [];
        }

        /// <summary>Collects active and tombstoned sequences less than or equal to <paramref name="deliveryTag"/>.</summary>
        /// <param name="deliveryTag">Inclusive upper bound of a multiple confirm or nack.</param>
        /// <returns>Sequences that must receive the late or live event.</returns>
        private List<ulong> CollectSequencesLocked(ulong deliveryTag)
        {
            List<ulong> sequences = [];
            foreach (var sequence in _active.Keys)
            {
                if (sequence <= deliveryTag)
                {
                    sequences.Add(sequence);
                }
            }

            foreach (var sequence in _tombstones.Keys)
            {
                if (sequence <= deliveryTag)
                {
                    sequences.Add(sequence);
                }
            }

            return sequences;
        }

        /// <summary>Settles one live confirm or nack, or records a late event on a tombstone.</summary>
        /// <param name="sequence">Channel-local publish sequence.</param>
        /// <param name="nack"><see langword="true"/> for a negative confirm.</param>
        /// <returns>
        /// The settled outcome when the attempt was still active. <see langword="null"/> for a tombstone or unknown sequence.
        /// A positive confirm after a recorded return fails the attempt.
        /// </returns>
        private PublicationAttemptOutcome? SettleConfirmOrNackLocked(ulong sequence, bool nack)
        {
            if (_active.TryGetValue(sequence, out var attempt))
            {
                if (nack)
                {
                    attempt.NackSeen = true;
                    return SettleActiveLocked(attempt, PublicationAttemptStatus.Failed);
                }

                attempt.ConfirmSeen = true;
                if (attempt.Returned)
                {
                    return SettleActiveLocked(attempt, PublicationAttemptStatus.Failed);
                }

                return SettleActiveLocked(attempt, PublicationAttemptStatus.Succeeded);
            }

            if (_tombstones.TryGetValue(sequence, out var tombstone))
            {
                if (nack)
                {
                    tombstone.LateNack = true;
                }
                else
                {
                    tombstone.LateConfirm = true;
                }
            }

            return null;
        }

        /// <summary>Removes an active attempt, completes its waiter, and returns the terminal outcome.</summary>
        /// <param name="attempt">Active attempt being settled.</param>
        /// <param name="status">Terminal status.</param>
        /// <returns>The serialized outcome.</returns>
        private PublicationAttemptOutcome SettleActiveLocked(ActiveAttempt attempt, PublicationAttemptStatus status)
        {
            _active.Remove(attempt.PublishSequence);
            var outcome = new PublicationAttemptOutcome(
                PublisherChannelGeneration,
                attempt.PublishSequence,
                status,
                attempt.LogicalPublication);
            attempt.Completion.TrySetResult(outcome);
            return outcome;
        }

        /// <summary>Moves an active attempt to a tombstone and completes its waiter with <paramref name="status"/>.</summary>
        /// <param name="attempt">Active attempt being retired.</param>
        /// <param name="status"><see cref="PublicationAttemptStatus.Failed"/> or <see cref="PublicationAttemptStatus.Uncertain"/>.</param>
        /// <returns>The serialized outcome. A later confirm cannot change this outcome.</returns>
        private PublicationAttemptOutcome RetireActiveToTombstoneLocked(ActiveAttempt attempt, PublicationAttemptStatus status)
        {
            _active.Remove(attempt.PublishSequence);
            _tombstones[attempt.PublishSequence] = new Tombstone(attempt.LogicalPublication);
            var outcome = new PublicationAttemptOutcome(
                PublisherChannelGeneration,
                attempt.PublishSequence,
                status,
                attempt.LogicalPublication);
            attempt.Completion.TrySetResult(outcome);
            return outcome;
        }

        /// <summary>Completes the quiescence waiter when retirement, detach, dispose, and idle callbacks are all observed.</summary>
        private void TryCompleteQuiescence()
        {
            lock (_gate)
            {
                if (_retired && _handlersDetached && _channelDisposed && Volatile.Read(ref _inFlightCallbacks) == 0)
                {
                    _quiescent.TrySetResult();
                }
            }
        }

        /// <summary>One outstanding publication attempt on this generation.</summary>
        private sealed class ActiveAttempt
        {
            /// <summary>Creates an active attempt with a confirm deadline.</summary>
            /// <param name="publishSequence">Channel-local publish sequence.</param>
            /// <param name="logicalPublication">Caller-owned logical publication identity.</param>
            /// <param name="deadline">UTC deadline after which timeout retirement may run.</param>
            internal ActiveAttempt(ulong publishSequence, object logicalPublication, DateTimeOffset deadline)
            {
                PublishSequence = publishSequence;
                LogicalPublication = logicalPublication;
                Deadline = deadline;
                Completion = new TaskCompletionSource<PublicationAttemptOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            /// <summary>Channel-local publish sequence.</summary>
            internal ulong PublishSequence { get; }

            /// <summary>Caller-owned logical publication identity.</summary>
            internal object LogicalPublication { get; }

            /// <summary>UTC confirm deadline.</summary>
            internal DateTimeOffset Deadline { get; }

            /// <summary>Waiter completed by the first serialized terminal transition.</summary>
            internal TaskCompletionSource<PublicationAttemptOutcome> Completion { get; }

            /// <summary>Set when a mandatory return was correlated while the attempt was active.</summary>
            internal bool Returned { get; set; }

            /// <summary>Set when a positive confirm was observed while the attempt was active.</summary>
            internal bool ConfirmSeen { get; set; }

            /// <summary>Set when a negative confirm was observed while the attempt was active.</summary>
            internal bool NackSeen { get; set; }
        }

        /// <summary>Retained correlation for an attempt that left active state before a live confirm pairing.</summary>
        private sealed class Tombstone
        {
            /// <summary>Creates a tombstone that retains the logical publication until quiescence cleanup.</summary>
            /// <param name="logicalPublication">Caller-owned logical publication identity.</param>
            internal Tombstone(object logicalPublication) => LogicalPublication = logicalPublication;

            /// <summary>Caller-owned logical publication identity.</summary>
            internal object LogicalPublication { get; }

            /// <summary>Set when a late positive confirm arrives for this sequence.</summary>
            internal bool LateConfirm { get; set; }

            /// <summary>Set when a late negative confirm arrives for this sequence.</summary>
            internal bool LateNack { get; set; }

            /// <summary>Set when a late mandatory return arrives for this sequence.</summary>
            internal bool LateReturn { get; set; }
        }
    }

    /// <summary>Handle for one registered publication attempt.</summary>
    internal readonly struct PublicationAttemptHandle
    {
        /// <summary>Creates a handle for a registered attempt.</summary>
        /// <param name="tracker">Tracker that owns the generation.</param>
        /// <param name="publishSequence">Channel-local publish sequence.</param>
        /// <param name="completion">Task completed by the first serialized terminal transition.</param>
        internal PublicationAttemptHandle(PublicationAttemptTracker tracker, ulong publishSequence, Task<PublicationAttemptOutcome> completion)
        {
            Tracker = tracker;
            PublishSequence = publishSequence;
            Completion = completion;
        }

        /// <summary>Tracker that owns the publisher-channel generation.</summary>
        internal PublicationAttemptTracker Tracker { get; }

        /// <summary>Channel-local publish sequence.</summary>
        internal ulong PublishSequence { get; }

        /// <summary>Task completed by the first serialized terminal transition.</summary>
        internal Task<PublicationAttemptOutcome> Completion { get; }
    }
}
