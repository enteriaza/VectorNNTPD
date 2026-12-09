namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Per-provider-pool exponential backoff for consecutive upstream connect/authentication failures.
    /// </summary>
    /// <remarks>
    /// Base schedule before jitter: 1s → 2s → 4s → 8s → 16s → 32s → 60s (cap).
    /// Applied delay is <c>base * (0.5 + 0.5 * U)</c> where <c>U</c> is in <c>[0, 1)</c>, so the delay lies in
    /// <c>[0.5 * base, base]</c>. State is owned by one <see cref="NntpSessionPool"/> and is not shared across backbones.
    /// </remarks>
    internal sealed class NntpConnectBackoff
    {
        /// <summary>First failure base delay before jitter.</summary>
        internal static readonly TimeSpan InitialDelay = TimeSpan.FromSeconds(1);

        /// <summary>Maximum base delay before jitter.</summary>
        internal static readonly TimeSpan MaximumDelay = TimeSpan.FromSeconds(60);

        /// <summary>Lower jitter multiplier inclusive bound relative to the base delay.</summary>
        internal const double JitterMinimumFactor = 0.5;

        /// <summary>Upper jitter multiplier exclusive-bound scale relative to the base delay (factor reaches 1.0).</summary>
        internal const double JitterSpanFactor = 0.5;

        private readonly Func<double> _unitInterval;

        private readonly object _gate = new();

        private int _consecutiveFailures;

        private DateTimeOffset _backoffUntil;

        private TimeSpan _lastBaseDelay;

        private TimeSpan _lastAppliedDelay;

        private bool _suppressLoggedForWindow;

        /// <summary>
        /// Creates backoff state.
        /// </summary>
        /// <param name="unitInterval">
        /// Returns a value in <c>[0, 1)</c> used for jitter. Production uses <see cref="Random.Shared"/>;
        /// tests inject a fixed value for deterministic delays.
        /// </param>
        internal NntpConnectBackoff(Func<double>? unitInterval = null)
        {
            _unitInterval = unitInterval ?? DefaultUnitInterval;
        }

        private static double DefaultUnitInterval() => Random.Shared.NextDouble();

        /// <summary>Consecutive upstream connect/auth failures since the last successful authentication.</summary>
        internal int ConsecutiveFailures
        {
            get
            {
                lock (_gate)
                {
                    return _consecutiveFailures;
                }
            }
        }

        /// <summary>UTC instant when a new dial may be attempted; <see cref="DateTimeOffset.MinValue"/> when idle.</summary>
        internal DateTimeOffset BackoffUntil
        {
            get
            {
                lock (_gate)
                {
                    return _backoffUntil;
                }
            }
        }

        /// <summary>Most recent base delay before jitter, or <see cref="TimeSpan.Zero"/> when never armed.</summary>
        internal TimeSpan LastBaseDelay
        {
            get
            {
                lock (_gate)
                {
                    return _lastBaseDelay;
                }
            }
        }

        /// <summary>Most recent applied delay after jitter, or <see cref="TimeSpan.Zero"/> when never armed.</summary>
        internal TimeSpan LastAppliedDelay
        {
            get
            {
                lock (_gate)
                {
                    return _lastAppliedDelay;
                }
            }
        }

        /// <summary>
        /// Whether <paramref name="utcNow"/> is still inside an active backoff window.
        /// </summary>
        /// <param name="utcNow">Current UTC time from the pool clock.</param>
        /// <param name="remaining">Time until the window ends when active; otherwise <see cref="TimeSpan.Zero"/>.</param>
        /// <returns><see langword="true"/> when dialing must be suppressed.</returns>
        internal bool IsActive(DateTimeOffset utcNow, out TimeSpan remaining)
        {
            lock (_gate)
            {
                if (_consecutiveFailures <= 0 || utcNow >= _backoffUntil)
                {
                    remaining = TimeSpan.Zero;
                    return false;
                }

                remaining = _backoffUntil - utcNow;
                return true;
            }
        }

        /// <summary>
        /// Records one upstream connect/authentication failure and arms or extends the backoff window.
        /// </summary>
        /// <param name="utcNow">Failure instant from the pool clock.</param>
        /// <returns>
        /// The applied delay for this failure (after jitter), and whether this call newly activated or extended an active window.
        /// </returns>
        internal (TimeSpan AppliedDelay, TimeSpan BaseDelay, int ConsecutiveFailures, bool WindowChanged) RecordFailure(DateTimeOffset utcNow)
        {
            lock (_gate)
            {
                if (_consecutiveFailures < int.MaxValue)
                {
                    _consecutiveFailures++;
                }

                var baseDelay = ComputeBaseDelay(_consecutiveFailures);
                var applied = ApplyJitter(baseDelay, _unitInterval());
                var until = utcNow + applied;
                var changed = until != _backoffUntil || _lastBaseDelay != baseDelay;
                _lastBaseDelay = baseDelay;
                _lastAppliedDelay = applied;
                _backoffUntil = until;
                _suppressLoggedForWindow = false;
                return (applied, baseDelay, _consecutiveFailures, changed);
            }
        }

        /// <summary>
        /// Clears consecutive failures and the backoff window after a fully authenticated Ready session.
        /// </summary>
        /// <returns><see langword="true"/> when there was state to clear.</returns>
        internal bool Reset()
        {
            lock (_gate)
            {
                if (_consecutiveFailures == 0 && _backoffUntil == default)
                {
                    return false;
                }

                _consecutiveFailures = 0;
                _backoffUntil = default;
                _lastBaseDelay = default;
                _lastAppliedDelay = default;
                _suppressLoggedForWindow = false;
                return true;
            }
        }

        /// <summary>
        /// Marks whether a suppressed-acquisition diagnostic was already emitted for the current window.
        /// </summary>
        /// <returns>
        /// <see langword="true"/> when the caller should log suppress once for this window; subsequent calls return false until the window changes.
        /// </returns>
        internal bool TryClaimSuppressLog()
        {
            lock (_gate)
            {
                if (_suppressLoggedForWindow)
                {
                    return false;
                }

                _suppressLoggedForWindow = true;
                return true;
            }
        }

        /// <summary>
        /// Base delay for <paramref name="consecutiveFailures"/> before jitter, capped at <see cref="MaximumDelay"/>.
        /// </summary>
        /// <param name="consecutiveFailures">One-based failure count after increment.</param>
        /// <returns>1s, 2s, 4s, … capped at 60s.</returns>
        internal static TimeSpan ComputeBaseDelay(int consecutiveFailures)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(consecutiveFailures, 1);
            // 2^(n-1) seconds, overflow-safe via shift clamp then tick multiply against InitialDelay.
            var shift = Math.Min(consecutiveFailures - 1, 31);
            var multiplier = 1L << shift;
            var ticks = InitialDelay.Ticks;
            if (ticks > 0 && multiplier > MaximumDelay.Ticks / ticks)
            {
                return MaximumDelay;
            }

            var candidate = TimeSpan.FromTicks(ticks * multiplier);
            return candidate > MaximumDelay ? MaximumDelay : candidate;
        }

        /// <summary>
        /// Maps a unit interval in <c>[0, 1)</c> onto <c>[0.5 * base, base]</c>.
        /// </summary>
        /// <param name="baseDelay">Pre-jitter delay.</param>
        /// <param name="unitInterval">Sample in <c>[0, 1)</c>; values outside are clamped.</param>
        /// <returns>Jittered delay with the same sign as <paramref name="baseDelay"/>.</returns>
        internal static TimeSpan ApplyJitter(TimeSpan baseDelay, double unitInterval)
        {
            if (baseDelay <= TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            var u = unitInterval;
            if (double.IsNaN(u) || u < 0)
            {
                u = 0;
            }
            else if (u >= 1)
            {
                u = Math.BitDecrement(1.0);
            }

            var factor = JitterMinimumFactor + (JitterSpanFactor * u);
            return TimeSpan.FromTicks((long)(baseDelay.Ticks * factor));
        }
    }
}
