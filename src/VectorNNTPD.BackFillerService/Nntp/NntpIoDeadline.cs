namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Per-phase I/O deadline helper that arms <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/>
    /// and disarms the timer without cancelling the token, so a late timer cannot cancel the next phase.
    /// </summary>
    /// <remarks>
    /// .NET surfaces timeout via <see cref="OperationCanceledException"/> when a cancelled token is observed
    /// by an awaited I/O API. This helper does not eliminate that framework behaviour on true timeouts.
    /// It prevents abandoned <c>CancelAfter</c> timers from a completed phase from cancelling the next phase
    /// and avoids allocating a fresh linked source for every write/status/payload segment of one ARTICLE.
    /// </remarks>
    internal sealed class NntpIoDeadline : IDisposable
    {
        private readonly CancellationTokenSource _cts;
        private bool _disposed;

        /// <summary>Creates a linked deadline source owned by this instance.</summary>
        /// <param name="callerToken">Caller or shutdown cancellation linked into the deadline.</param>
        public NntpIoDeadline(CancellationToken callerToken)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(callerToken);
        }

        /// <summary>Token observed by socket/stream operations for the current phase.</summary>
        public CancellationToken Token => _cts.Token;

        /// <summary>
        /// Disarms any pending <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> timer
        /// without cancelling <see cref="Token"/>.
        /// </summary>
        public void DisarmTimer()
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _cts.CancelAfter(Timeout.InfiniteTimeSpan);
        }

        /// <summary>Arms a new phase timeout after <see cref="DisarmTimer"/>.</summary>
        /// <param name="timeout">Positive phase budget.</param>
        public void Arm(TimeSpan timeout)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
            _cts.CancelAfter(timeout);
        }

        /// <summary>Disarms then arms <paramref name="timeout"/> for the next phase.</summary>
        public void BeginPhase(TimeSpan timeout)
        {
            DisarmTimer();
            Arm(timeout);
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _cts.CancelAfter(Timeout.InfiniteTimeSpan);
            _cts.Dispose();
        }
    }
}
