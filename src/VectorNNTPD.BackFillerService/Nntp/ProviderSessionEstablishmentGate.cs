namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Application-wide concurrency gate for provider NNTP session establishment.
    /// </summary>
    /// <remarks>
    /// One instance is shared by every <see cref="NntpSessionPool"/>. The gate covers the
    /// expensive connect path (TCP through Ready: greeting, CAPABILITIES, optional STARTTLS, AUTHINFO).
    /// It does not limit how many sessions may remain established once Ready.
    /// Waiters are served round-robin across backbones so one provider cannot monopolise later permits.
    /// A backbone that has announced demand and holds no permit keeps one free permit reserved for it,
    /// so a large provider that starts first cannot occupy every establishment slot.
    /// Cancelled waiters do not consume a slot.
    /// </remarks>
    internal sealed class ProviderSessionEstablishmentGate : IDisposable
    {
        /// <summary>Protects permits, queues, and rotation.</summary>
        private readonly Lock _gate = new();

        /// <summary>Queued waiters for each backbone.</summary>
        private readonly Dictionary<string, BackboneQueue> _queues = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Backbones that currently have waiters, in round-robin order.</summary>
        private readonly Queue<BackboneQueue> _rotation = new();

        /// <summary>Permits not currently held.</summary>
        private int _available;

        /// <summary>Backbone that most recently received a permit.</summary>
        private BackboneQueue? _lastServed;

        /// <summary>Zero until <see cref="Dispose"/> runs.</summary>
        private int _disposed;

        /// <summary>
        /// Creates a gate that allows at most <paramref name="maxConcurrentEstablishments"/> concurrent establishments.
        /// </summary>
        /// <param name="maxConcurrentEstablishments">
        /// Positive permit count. Must match validated
        /// <see cref="Configuration.BackFillerNntpOptions.MaxConcurrentSessionEstablishments"/>.
        /// </param>
        /// <exception cref="ArgumentOutOfRangeException">
        /// <paramref name="maxConcurrentEstablishments"/> is less than 1.
        /// </exception>
        internal ProviderSessionEstablishmentGate(int maxConcurrentEstablishments)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(maxConcurrentEstablishments, 1);
            _available = maxConcurrentEstablishments;
            MaxConcurrentEstablishments = maxConcurrentEstablishments;
        }

        /// <summary>Maximum concurrent connect-to-Ready establishments allowed process-wide.</summary>
        internal int MaxConcurrentEstablishments { get; }

        /// <summary>Gets how many establishment waiters for <paramref name="backbone"/> have not been granted.</summary>
        internal int PendingWaiters(string backbone)
        {
            lock (_gate)
            {
                if (!_queues.TryGetValue(backbone, out var queue))
                {
                    return 0;
                }

                var count = 0;
                foreach (var waiter in queue.Waiters)
                {
                    if (!waiter.Cancelled && !waiter.Granted)
                    {
                        count++;
                    }
                }

                return count;
            }
        }

        /// <summary>
        /// Waits for an establishment permit in the anonymous backbone queue. Cancellation does not consume a permit.
        /// </summary>
        /// <param name="cancellationToken">Cancels the wait without acquiring.</param>
        /// <returns>A task that completes when a permit is held.</returns>
        /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
        /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is cancelled.</exception>
        internal Task WaitAsync(CancellationToken cancellationToken) =>
            WaitAsync(string.Empty, cancellationToken);

        /// <summary>
        /// Waits for an establishment permit for <paramref name="backbone"/>.
        /// </summary>
        /// <param name="backbone">Provider backbone whose queue receives this waiter.</param>
        /// <param name="cancellationToken">Cancels the wait without acquiring.</param>
        /// <returns>A task that completes when a permit is held.</returns>
        /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
        /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is cancelled.</exception>
        internal Task WaitAsync(string backbone, CancellationToken cancellationToken) =>
            WaitAsync(backbone, cancellationToken, announced: false);

        /// <summary>
        /// Records establishment attempts that <paramref name="backbone"/> will request.
        /// Announced demand reserves one free permit for that backbone while it holds none.
        /// </summary>
        internal void Expect(string backbone, int count)
        {
            ArgumentNullException.ThrowIfNull(backbone);
            if (count <= 0)
            {
                return;
            }

            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed == 1, this);
                GetQueue(backbone).Expected += count;
            }
        }

        /// <summary>
        /// Withdraws announced establishment attempts that <paramref name="backbone"/> will not request.
        /// </summary>
        internal void Forget(string backbone, int count)
        {
            ArgumentNullException.ThrowIfNull(backbone);
            if (count <= 0)
            {
                return;
            }

            List<Waiter>? granted = null;
            lock (_gate)
            {
                if (_disposed == 1 || !_queues.TryGetValue(backbone, out var queue))
                {
                    return;
                }

                queue.Expected = Math.Max(0, queue.Expected - count);
                granted = Dispatch();
            }

            Complete(granted);
        }

        /// <summary>
        /// Waits for an establishment permit for <paramref name="backbone"/>.
        /// </summary>
        /// <param name="backbone">Provider backbone whose queue receives this waiter.</param>
        /// <param name="cancellationToken">Cancels the wait without acquiring.</param>
        /// <param name="announced">True when this attempt was previously recorded by <see cref="Expect"/>.</param>
        /// <returns>A task that completes when a permit is held.</returns>
        /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
        /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> is cancelled.</exception>
        internal Task WaitAsync(string backbone, CancellationToken cancellationToken, bool announced)
        {
            ArgumentNullException.ThrowIfNull(backbone);
            if (cancellationToken.IsCancellationRequested)
            {
                if (announced)
                {
                    Forget(backbone, 1);
                }

                return Task.FromCanceled(cancellationToken);
            }

            Waiter waiter;
            List<Waiter>? granted;
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed == 1, this);
                var queue = GetQueue(backbone);
                if (announced && queue.Expected > 0)
                {
                    queue.Expected--;
                }

                waiter = new Waiter(queue);
                queue.Waiters.Enqueue(waiter);
                if (!queue.InRotation)
                {
                    queue.InRotation = true;
                    _rotation.Enqueue(queue);
                }

                granted = Dispatch();
                if (waiter.Granted)
                {
                    granted?.Remove(waiter);
                }
            }

            Complete(granted);
            if (waiter.Granted)
            {
                return Task.CompletedTask;
            }

            if (cancellationToken.CanBeCanceled)
            {
                var registration = cancellationToken.UnsafeRegister(
                    static state =>
                    {
                        var (owner, pending) = ((ProviderSessionEstablishmentGate, Waiter))state!;
                        owner.Cancel(pending);
                    },
                    (this, waiter));
                lock (_gate)
                {
                    waiter.Registration = registration;
                    if (waiter.Granted || waiter.Cancelled)
                    {
                        registration.Dispose();
                    }
                }
            }

            return waiter.Completion.Task;
        }

        /// <summary>Releases one establishment permit previously taken by <see cref="WaitAsync(CancellationToken)"/>.</summary>
        /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
        /// <exception cref="SemaphoreFullException">More releases than acquisitions.</exception>
        internal void Release() => Release(backbone: null);

        /// <summary>Releases one establishment permit held by <paramref name="backbone"/>.</summary>
        /// <param name="backbone">Backbone that holds the permit. Null releases an unspecified holder.</param>
        /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
        /// <exception cref="SemaphoreFullException">More releases than acquisitions.</exception>
        internal void Release(string? backbone)
        {
            List<Waiter>? granted;
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed == 1, this);
                var held = 0;
                foreach (var queue in _queues.Values)
                {
                    held += queue.Held;
                }

                if (held == 0)
                {
                    throw new SemaphoreFullException();
                }

                BackboneQueue? owner = null;
                if (backbone is not null)
                {
                    if (!_queues.TryGetValue(backbone, out owner) || owner.Held == 0)
                    {
                        throw new SemaphoreFullException();
                    }
                }
                else if (_queues.TryGetValue(string.Empty, out var anonymous) && anonymous.Held > 0)
                {
                    // The unspecified Release() belongs only to permits acquired by WaitAsync(CancellationToken).
                    owner = anonymous;
                }
                else
                {
                    throw new SemaphoreFullException();
                }

                owner.Held--;
                _available++;
                granted = Dispatch();
            }

            Complete(granted);
        }

        /// <summary>Disposes the gate and cancels queued waiters. Safe to call more than once.</summary>
        public void Dispose()
        {
            List<Waiter> pending = [];
            lock (_gate)
            {
                if (_disposed == 1)
                {
                    return;
                }

                _disposed = 1;
                foreach (var queue in _queues.Values)
                {
                    pending.AddRange(queue.Waiters);
                    queue.Waiters.Clear();
                    queue.InRotation = false;
                }

                _rotation.Clear();
            }

            foreach (var waiter in pending)
            {
                waiter.Registration.Dispose();
                waiter.Completion.TrySetException(new ObjectDisposedException(nameof(ProviderSessionEstablishmentGate)));
            }
        }

        private BackboneQueue GetQueue(string backbone)
        {
            if (!_queues.TryGetValue(backbone, out var queue))
            {
                queue = new BackboneQueue();
                _queues.Add(backbone, queue);
            }

            return queue;
        }

        /// <summary>Grants free permits to eligible waiters. Caller holds <see cref="_gate"/>.</summary>
        private List<Waiter>? Dispatch()
        {
            List<Waiter>? granted = null;
            while (_available > 0)
            {
                var next = TakeNextWaiter();
                if (next is null)
                {
                    break;
                }

                _available--;
                next.Owner.Held++;
                next.Granted = true;
                _lastServed = next.Owner;
                granted ??= [];
                granted.Add(next);
            }

            return granted;
        }

        private static void Complete(List<Waiter>? granted)
        {
            if (granted is null)
            {
                return;
            }

            foreach (var waiter in granted)
            {
                waiter.Registration.Dispose();
                waiter.Completion.TrySetResult();
            }
        }

        /// <summary>
        /// Takes the next eligible waiter. A backbone that holds no permit is preferred.
        /// A backbone that already holds a permit cannot take a permit reserved for another backbone
        /// that still needs its first establishment opportunity.
        /// Caller holds <see cref="_gate"/>.
        /// </summary>
        private Waiter? TakeNextWaiter()
        {
            DropDeadWaiters();
            if (_rotation.Count == 0)
            {
                return null;
            }

            var reserved = 0;
            foreach (var queue in _queues.Values)
            {
                if (NeedsFirstOpportunity(queue))
                {
                    reserved++;
                }
            }

            if (_rotation.Count > 1 && ReferenceEquals(_rotation.Peek(), _lastServed))
            {
                _rotation.Enqueue(_rotation.Dequeue());
            }

            var count = _rotation.Count;
            BackboneQueue? selected = null;
            for (var i = 0; i < count; i++)
            {
                var queue = _rotation.Dequeue();
                if (selected is null && queue.Held == 0)
                {
                    selected = queue;
                }

                _rotation.Enqueue(queue);
            }

            if (selected is null)
            {
                for (var i = 0; i < count; i++)
                {
                    var queue = _rotation.Dequeue();
                    if (selected is null && _available > reserved)
                    {
                        selected = queue;
                    }

                    _rotation.Enqueue(queue);
                }
            }

            if (selected is null)
            {
                return null;
            }

            while (!ReferenceEquals(_rotation.Peek(), selected))
            {
                _rotation.Enqueue(_rotation.Dequeue());
            }

            _rotation.Dequeue();
            selected.InRotation = false;
            var waiter = selected.Waiters.Dequeue();
            if (HasLiveWaiter(selected))
            {
                selected.InRotation = true;
                _rotation.Enqueue(selected);
            }

            return waiter;
        }

        private static bool NeedsFirstOpportunity(BackboneQueue queue) =>
            queue.Held == 0 && (queue.Expected > 0 || HasLiveWaiter(queue));

        private static bool HasLiveWaiter(BackboneQueue queue)
        {
            foreach (var waiter in queue.Waiters)
            {
                if (!waiter.Cancelled && !waiter.Granted)
                {
                    return true;
                }
            }

            return false;
        }

        private void DropDeadWaiters()
        {
            var count = _rotation.Count;
            for (var i = 0; i < count; i++)
            {
                var queue = _rotation.Dequeue();
                while (queue.Waiters.Count > 0 && (queue.Waiters.Peek().Cancelled || queue.Waiters.Peek().Granted))
                {
                    queue.Waiters.Dequeue();
                }

                if (queue.Waiters.Count == 0)
                {
                    queue.InRotation = false;
                    continue;
                }

                _rotation.Enqueue(queue);
            }
        }

        /// <summary>Removes <paramref name="waiter"/> when it has not been granted.</summary>
        private void Cancel(Waiter waiter)
        {
            List<Waiter>? granted;
            lock (_gate)
            {
                if (waiter.Granted || waiter.Cancelled)
                {
                    return;
                }

                waiter.Cancelled = true;
                granted = _disposed == 0 ? Dispatch() : null;
            }

            waiter.Completion.TrySetCanceled();
            Complete(granted);
        }

        /// <summary>One backbone's queued establishment waiters.</summary>
        private sealed class BackboneQueue
        {
            /// <summary>Waiters for this backbone in arrival order.</summary>
            internal Queue<Waiter> Waiters { get; } = new();

            /// <summary>True while this queue is present in the rotation.</summary>
            internal bool InRotation { get; set; }

            /// <summary>Announced attempts that have not yet been queued.</summary>
            internal int Expected { get; set; }

            /// <summary>Permits currently held by this backbone.</summary>
            internal int Held { get; set; }
        }

        /// <summary>One pending establishment permit request.</summary>
        private sealed class Waiter(BackboneQueue owner)
        {
            /// <summary>Backbone that requested this permit.</summary>
            internal BackboneQueue Owner { get; } = owner;

            /// <summary>Completed when the permit is granted or the wait is cancelled.</summary>
            internal TaskCompletionSource Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Cancellation registration for this waiter.</summary>
            internal CancellationTokenRegistration Registration { get; set; }

            /// <summary>True after a permit was granted.</summary>
            internal bool Granted { get; set; }

            /// <summary>True after cancellation won.</summary>
            internal bool Cancelled { get; set; }
        }
    }
}
