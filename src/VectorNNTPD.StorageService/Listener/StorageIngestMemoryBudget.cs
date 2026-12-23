using VectorNNTPD.Common.Nntp.Framing;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Process-wide bound on stuffed TAKETHIS receive buffers held by Storage listener sessions.
    /// </summary>
    /// <remarks>
    /// Each admitted receive reserves its full owned-buffer capacity before reading. The aggregate
    /// ceiling is never exceeded. A receive that cannot be admitted waits in arrival order until a
    /// reservation is released. Because an admitted receive already holds its full reservation, a
    /// stalled receive cannot block another stalled receive by waiting for more capacity.
    /// </remarks>
    internal sealed class StorageIngestMemoryBudget : INntpArticleBufferReservation
    {
        /// <summary>Owned-buffer capacity reserved for one TAKETHIS article.</summary>
        internal const int MaxReservedBufferBytes = 16 * 1024 * 1024;

        /// <summary>Number of maximum-capacity TAKETHIS buffers admitted at once.</summary>
        internal const int ConcurrentBufferCount = 16;

        /// <summary>Shared listener-wide receive-buffer ceiling: 16 × 16 MiB.</summary>
        internal const long DefaultLimitBytes = (long)ConcurrentBufferCount * MaxReservedBufferBytes;

        internal static StorageIngestMemoryBudget Shared { get; } = new(DefaultLimitBytes);

        private readonly object _gate = new();
        private readonly long _limit;
        private readonly LinkedList<Lease> _waiters = new();
        private long _used;

        internal StorageIngestMemoryBudget(long limitBytes)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(limitBytes, 1);
            _limit = limitBytes;
        }

        internal long Used
        {
            get
            {
                lock (_gate)
                {
                    return _used;
                }
            }
        }

        internal long Limit => _limit;

        /// <inheritdoc />
        public INntpArticleBufferLease CreateLease() => new Lease(this);

        private void WakeNoLock()
        {
            while (_waiters.First is { } head)
            {
                var waiter = head.Value;
                if (_used + waiter.Requested > _limit)
                {
                    return;
                }

                _waiters.RemoveFirst();
                waiter.Node = null;
                waiter.Waiting = false;
                GrantNoLock(waiter, waiter.Requested);
                waiter.Progress.TrySetResult();
            }
        }

        private void GrantNoLock(Lease lease, int bytes)
        {
            _used += bytes;
            lease.Held += bytes;
        }

        private sealed class Lease : INntpArticleBufferLease
        {
            private readonly StorageIngestMemoryBudget _owner;

            internal Lease(StorageIngestMemoryBudget owner)
            {
                _owner = owner;
            }

            internal long Held { get; set; }

            internal bool Waiting { get; set; }

            internal int Requested { get; set; }

            internal LinkedListNode<Lease>? Node { get; set; }

            internal TaskCompletionSource Progress { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public async ValueTask ReserveAsync(int bytes, CancellationToken cancellationToken)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(bytes, 1);
                cancellationToken.ThrowIfCancellationRequested();
                Task wait;
                lock (_owner._gate)
                {
                    if (bytes > _owner._limit)
                    {
                        throw new InvalidOperationException("A TAKETHIS receive buffer cannot exceed the shared receive-buffer budget.");
                    }

                    if (_owner._waiters.Count == 0 && _owner._used + bytes <= _owner._limit)
                    {
                        _owner.GrantNoLock(this, bytes);
                        return;
                    }

                    Requested = bytes;
                    Waiting = true;
                    Progress = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    Node = _owner._waiters.AddLast(this);
                    wait = Progress.Task;
                }

                try
                {
                    await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    lock (_owner._gate)
                    {
                        if (Waiting)
                        {
                            if (Node is not null)
                            {
                                _owner._waiters.Remove(Node);
                                Node = null;
                            }

                            Waiting = false;
                            _owner.WakeNoLock();
                            throw;
                        }
                    }
                }
            }

            public void EndReceive()
            {
            }

            public void Release(int bytes)
            {
                if (bytes <= 0)
                {
                    return;
                }

                lock (_owner._gate)
                {
                    var released = Math.Min(bytes, Held);
                    Held -= released;
                    _owner._used -= released;
                    if (_owner._used < 0)
                    {
                        _owner._used += released;
                        Held += released;
                        return;
                    }

                    _owner.WakeNoLock();
                }
            }

        }
    }
}
