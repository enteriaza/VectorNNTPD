using System.Collections.Concurrent;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// Bounded per-device exponential backoff after transport/collection failures.
    /// </summary>
    /// <remarks>
    /// Keys are physical history keys (<see cref="SmartPhysicalIdentity.ResolveHistoryKey"/>), not
    /// raw device paths. One device's failures never delay another key. Success clears the sequence.
    /// Replacement identities start fresh because they resolve a different key.
    /// </remarks>
    internal sealed class SmartTransportFailureBackoff
    {
        /// <summary>Initial backoff delay after first failure.</summary>
        private readonly TimeSpan _initial;
        /// <summary>Maximum backoff delay.</summary>
        private readonly TimeSpan _maximum;
        /// <summary>Clock for eligibility checks.</summary>
        private readonly TimeProvider _time;
        /// <summary>Per-history-key backoff state.</summary>
        private readonly ConcurrentDictionary<string, BackoffEntry> _entries = new(StringComparer.Ordinal);

        /// <summary>Creates a backoff tracker.</summary>
        /// <param name="initial">Delay after the first consecutive failure.</param>
        /// <param name="maximum">Upper bound for computed delays.</param>
        /// <param name="timeProvider">Injectable clock for deterministic tests.</param>
        public SmartTransportFailureBackoff(TimeSpan initial, TimeSpan maximum, TimeProvider timeProvider)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(initial, TimeSpan.Zero);
            if (maximum < initial)
            {
                throw new ArgumentOutOfRangeException(nameof(maximum), "Maximum must be >= initial.");
            }

            ArgumentNullException.ThrowIfNull(timeProvider);
            _initial = initial;
            _maximum = maximum;
            _time = timeProvider;
        }

        /// <summary>Computes the delay applied after <paramref name="consecutiveFailures"/> failures.</summary>
        /// <param name="consecutiveFailures">Failure count in the current sequence (1-based).</param>
        /// <returns>Bounded delay before the next collection attempt.</returns>
        public TimeSpan DelayAfterFailures(int consecutiveFailures)
        {
            if (consecutiveFailures <= 0)
            {
                return TimeSpan.Zero;
            }

            // initial * 2^(n-1), saturating at maximum without overflow.
            var shift = Math.Min(consecutiveFailures - 1, 30);
            var ticks = _initial.Ticks;
            if (shift > 0)
            {
                var multiplied = ticks << shift;
                // Detect overflow into non-positive / wrap.
                if (multiplied <= 0 || multiplied / (1L << shift) != ticks)
                {
                    return _maximum;
                }

                ticks = multiplied;
            }

            var candidate = TimeSpan.FromTicks(ticks);
            return candidate > _maximum ? _maximum : candidate;
        }

        /// <summary>
        /// Returns whether collection should be skipped for <paramref name="deviceKey"/> because
        /// a prior failure backoff has not elapsed.
        /// </summary>
        public bool ShouldSkip(string deviceKey, out TimeSpan remaining)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            remaining = TimeSpan.Zero;
            if (!_entries.TryGetValue(deviceKey, out var entry))
            {
                return false;
            }

            var now = _time.GetUtcNow();
            if (now >= entry.NextEligibleUtc)
            {
                return false;
            }

            remaining = entry.NextEligibleUtc - now;
            return true;
        }

        /// <summary>Records a transport/collection failure and schedules the next eligible time.</summary>
        public void RecordFailure(string deviceKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            var now = _time.GetUtcNow();
            _entries.AddOrUpdate(
                deviceKey,
                static (_, state) =>
                {
                    var delay = state.Self.DelayAfterFailures(1);
                    return new BackoffEntry(1, state.Now + delay);
                },
                static (_, existing, state) =>
                {
                    var failures = existing.ConsecutiveFailures + 1;
                    var delay = state.Self.DelayAfterFailures(failures);
                    return new BackoffEntry(failures, state.Now + delay);
                },
                (Self: this, Now: now));
        }

        /// <summary>Clears the failure sequence after a successful collection.</summary>
        public void RecordSuccess(string deviceKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            _entries.TryRemove(deviceKey, out _);
        }

        /// <summary>Drops state for keys no longer present in the current discovery set.</summary>
        public void RetainOnly(IReadOnlyCollection<string> activeKeys)
        {
            ArgumentNullException.ThrowIfNull(activeKeys);
            var keep = activeKeys as HashSet<string>
                ?? new HashSet<string>(activeKeys, StringComparer.Ordinal);
            using var loopEnumerator46 = (_entries.Keys).GetEnumerator();
            while (loopEnumerator46.MoveNext())
            {
                var key = loopEnumerator46.Current;
                if (!keep.Contains(key))
                {
                    _entries.TryRemove(key, out _);
                }
            }
        }

        /// <summary>Consecutive failure count for tests and diagnostics.</summary>
        internal int GetConsecutiveFailures(string deviceKey) =>
            _entries.TryGetValue(deviceKey, out var entry) ? entry.ConsecutiveFailures : 0;

        /// <summary>Next eligible UTC for tests; null when not backing off.</summary>
        internal DateTimeOffset? GetNextEligibleUtc(string deviceKey) =>
            _entries.TryGetValue(deviceKey, out var entry) ? entry.NextEligibleUtc : null;

        /// <summary>Backoff state for one device history key.</summary>
        /// <param name="ConsecutiveFailures">Consecutive transport failures.</param>
        /// <param name="NextEligibleUtc">UTC when collection may resume.</param>
        private readonly record struct BackoffEntry(int ConsecutiveFailures, DateTimeOffset NextEligibleUtc);
    }
}
