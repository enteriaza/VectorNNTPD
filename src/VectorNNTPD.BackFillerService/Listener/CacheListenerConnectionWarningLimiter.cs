namespace VectorNNTPD.BackFillerService.Listener
{
    /// <summary>Per-connection cache-listener Warning events that are rate-limited.</summary>
    internal enum CacheListenerConnectionWarning
    {
        /// <summary><see cref="CacheListenerLogMessages.HandshakeFailed"/>.</summary>
        HandshakeFailed = 0,

        /// <summary><see cref="CacheListenerLogMessages.ConnectionTimedOut"/>, every stage.</summary>
        ConnectionTimedOut = 1,

        /// <summary><see cref="CacheListenerLogMessages.CapacityRejected"/>.</summary>
        CapacityRejected = 2,

        /// <summary><see cref="CacheListenerLogMessages.ConnectionFailed"/>.</summary>
        ConnectionFailed = 3,
    }

    /// <summary>
    /// Bounds per-connection Warning logs so a peer that opens many failing connections cannot flood the log.
    /// </summary>
    /// <remarks>
    /// <para>
    /// For each <see cref="CacheListenerConnectionWarning"/>, the first event in an interval is logged and later events
    /// in that interval are counted. The next logged event of that kind carries the count suppressed since the previous
    /// report. A periodic timer from the injected <see cref="TimeProvider"/> logs any count that is still pending, so a
    /// burst that stops is still reported. <see cref="Dispose"/> stops the timer and reports what remains.
    /// </para>
    /// <para>
    /// All state is per kind and updated with <see cref="Interlocked"/> operations. There is no lock. Each suppressed
    /// event is counted exactly once: it is moved out of the pending counter by exactly one exchange, either into a
    /// logged event or into a summary. Cumulative counters stay readable for diagnostics and tests.
    /// Only the four per-connection kinds are limited. Start, stop, bind, accept-loop, and drain events are not.
    /// </para>
    /// </remarks>
    internal sealed class CacheListenerConnectionWarningLimiter : IDisposable
    {
        /// <summary>Default interval between Warning events of one kind and between suppressed-count reports.</summary>
        internal static readonly TimeSpan DefaultInterval = TimeSpan.FromSeconds(10);

        /// <summary>Number of <see cref="CacheListenerConnectionWarning"/> values.</summary>
        private const int KindCount = 4;

        /// <summary>Logger that receives the summaries.</summary>
        private readonly ILogger _logger;

        /// <summary>Clock for the per-kind windows and the report timer.</summary>
        private readonly TimeProvider _time;

        /// <summary>Window length and report period.</summary>
        private readonly TimeSpan _interval;

        /// <summary><see cref="_interval"/> in <see cref="TimeProvider.TimestampFrequency"/> units.</summary>
        private readonly long _intervalTimestamp;

        /// <summary>Earliest timestamp at which each kind may log again.</summary>
        private readonly long[] _nextAllowed = new long[KindCount];

        /// <summary>Events of each kind suppressed and not yet reported.</summary>
        private readonly long[] _pending = new long[KindCount];

        /// <summary>Every event of each kind, logged or suppressed.</summary>
        private readonly long[] _observed = new long[KindCount];

        /// <summary>Every suppressed event of each kind since construction.</summary>
        private readonly long[] _suppressed = new long[KindCount];

        /// <summary>Report timer. Null before <see cref="Start"/> and after <see cref="Dispose"/>.</summary>
        private ITimer? _timer;

        /// <summary>One after <see cref="Dispose"/>.</summary>
        private int _disposed;

        /// <summary>Initializes a limiter with every kind allowed to log immediately.</summary>
        /// <param name="logger">Logger for suppressed-count summaries.</param>
        /// <param name="time">Clock for windows and the report timer.</param>
        /// <param name="interval">Positive window and report period. Null uses <see cref="DefaultInterval"/>.</param>
        /// <exception cref="ArgumentNullException"><paramref name="logger"/> or <paramref name="time"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="interval"/> is not positive.</exception>
        internal CacheListenerConnectionWarningLimiter(ILogger logger, TimeProvider time, TimeSpan? interval = null)
        {
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(time);
            var window = interval ?? DefaultInterval;
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(window, TimeSpan.Zero, nameof(interval));
            _logger = logger;
            _time = time;
            _interval = window;
            _intervalTimestamp = Math.Max(1L, (long)(window.TotalSeconds * time.TimestampFrequency));
            Array.Fill(_nextAllowed, long.MinValue);
        }

        /// <summary>Gets the configured window and report period.</summary>
        internal TimeSpan Interval => _interval;

        /// <summary>Counts one event and reports whether the caller should log it.</summary>
        /// <param name="kind">Warning kind.</param>
        /// <param name="suppressedSinceLastReport">
        /// When this method returns <see langword="true"/>, the events of this kind suppressed since the previous report.
        /// Zero otherwise.
        /// </param>
        /// <returns><see langword="true"/> when this event opens a new window and must be logged.</returns>
        internal bool TryEnter(CacheListenerConnectionWarning kind, out long suppressedSinceLastReport)
        {
            var index = (int)kind;
            Interlocked.Increment(ref _observed[index]);
            var now = _time.GetTimestamp();
            var next = Volatile.Read(ref _nextAllowed[index]);
            if (now >= next
                && Interlocked.CompareExchange(ref _nextAllowed[index], now + _intervalTimestamp, next) == next)
            {
                suppressedSinceLastReport = Interlocked.Exchange(ref _pending[index], 0);
                return true;
            }

            Interlocked.Increment(ref _suppressed[index]);
            Interlocked.Increment(ref _pending[index]);
            suppressedSinceLastReport = 0;
            return false;
        }

        /// <summary>Gets every event of <paramref name="kind"/>, logged or suppressed.</summary>
        /// <param name="kind">Warning kind.</param>
        /// <returns>The cumulative count.</returns>
        internal long Observed(CacheListenerConnectionWarning kind) => Volatile.Read(ref _observed[(int)kind]);

        /// <summary>Gets every suppressed event of <paramref name="kind"/>, reported or not.</summary>
        /// <param name="kind">Warning kind.</param>
        /// <returns>The cumulative count.</returns>
        internal long Suppressed(CacheListenerConnectionWarning kind) => Volatile.Read(ref _suppressed[(int)kind]);

        /// <summary>Starts the periodic suppressed-count report. A second call, or a call after dispose, does nothing.</summary>
        internal void Start()
        {
            if (Volatile.Read(ref _disposed) == 1 || Volatile.Read(ref _timer) is not null)
            {
                return;
            }

            var timer = _time.CreateTimer(
                static state => ((CacheListenerConnectionWarningLimiter)state!).ReportSuppressed(),
                this,
                _interval,
                _interval);
            var installed = false;
            try
            {
                if (Interlocked.CompareExchange(ref _timer, timer, null) is null && Volatile.Read(ref _disposed) == 0)
                {
                    installed = true;
                }
            }
            finally
            {
                if (!installed)
                {
                    VectorNNTPD.Common.Core.DisposalHelpers.Release(timer);
                }
            }
        }

        /// <summary>Logs one summary for each kind with a pending suppressed count, and clears that count.</summary>
        internal void ReportSuppressed()
        {
            for (var index = 0; index < KindCount; index++)
            {
                var count = Interlocked.Exchange(ref _pending[index], 0);
                if (count > 0)
                {
                    CacheListenerLogMessages.ConnectionWarningsSuppressed(
                        _logger,
                        ((CacheListenerConnectionWarning)index).ToString(),
                        count,
                        _interval.TotalSeconds);
                }
            }
        }

        /// <summary>Stops the report timer and reports any pending count once.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            Interlocked.Exchange(ref _timer, null)?.Dispose();
            ReportSuppressed();
        }
    }
}
