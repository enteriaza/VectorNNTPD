namespace VectorNNTPD.ReaderService.RabbitMq.ArticleWork
{
    /// <summary>
    /// One absolute, monotonic budget for a customer-initiated BackFiller retrieval: the Article Work RPC wait,
    /// Success validation, BackFiller NNTP pool acquire, TCP/TLS/greeting, <c>ARTICLE</c>, and CanonicalV1
    /// materialization and identity checks.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The budget starts when the retrieval is initiated and never resets per stage. Every stage receives
    /// <see cref="Token"/>; stage timeouts (connect, TLS, ARTICLE I/O, pool wait) are linked to it and can only end a
    /// stage earlier, never extend past <see cref="HardLimit"/>.
    /// </para>
    /// <para>
    /// <see cref="Token"/> is cancelled by the caller's token (customer disconnect, session or host shutdown) or by
    /// the <see cref="HardLimit"/> timer on the supplied <see cref="TimeProvider"/>. <see cref="WasDeadlineTriggered"/>
    /// separates the two: the caller maps deadline expiry to not-found and lets caller cancellation propagate.
    /// </para>
    /// <para>
    /// Not thread-safe for disposal; one instance belongs to one retrieval and is disposed by its owner.
    /// </para>
    /// </remarks>
    internal sealed class ArticleWorkRetrievalDeadline : IDisposable
    {
        /// <summary>
        /// Maximum customer wait for one BackFiller retrieval. Fixed; not a configuration key and never extended.
        /// </summary>
        internal static readonly TimeSpan HardLimit = TimeSpan.FromSeconds(30);

        private readonly TimeProvider _time;
        private readonly CancellationToken _callerToken;
        private readonly long _startedTimestamp;
        private readonly CancellationTokenSource _timer;
        private readonly CancellationTokenSource _linked;

        private ArticleWorkRetrievalDeadline(TimeProvider time, CancellationToken callerToken)
        {
            _time = time;
            _callerToken = callerToken;
            _startedTimestamp = time.GetTimestamp();
            _timer = new CancellationTokenSource(HardLimit, time);
            _linked = CancellationTokenSource.CreateLinkedTokenSource(callerToken, _timer.Token);
        }

        /// <summary>Gets the token every retrieval stage must observe.</summary>
        internal CancellationToken Token => _linked.Token;

        /// <summary>Gets the monotonic time elapsed since <see cref="Start"/>.</summary>
        internal TimeSpan Elapsed => _time.GetElapsedTime(_startedTimestamp);

        /// <summary>Gets the budget left, or <see cref="TimeSpan.Zero"/> once expired.</summary>
        internal TimeSpan Remaining
        {
            get
            {
                var remaining = HardLimit - Elapsed;
                return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
            }
        }

        /// <summary>
        /// Gets whether the <see cref="HardLimit"/> has passed, either because the timer fired or because the
        /// monotonic clock already reached it.
        /// </summary>
        internal bool IsExpired => _timer.IsCancellationRequested || Elapsed >= HardLimit;

        /// <summary>Gets whether the caller's token has been cancelled.</summary>
        internal bool IsCallerCanceled => _callerToken.IsCancellationRequested;

        /// <summary>
        /// Gets whether the budget expired while the caller was still waiting. Caller cancellation wins when both
        /// have happened, so a disconnected customer is never reported as not-found.
        /// </summary>
        internal bool WasDeadlineTriggered => IsExpired && !IsCallerCanceled;

        /// <summary>Starts the budget now.</summary>
        /// <param name="time">Clock for the monotonic timestamp and the expiry timer.</param>
        /// <param name="callerToken">Customer and shutdown cancellation, linked into <see cref="Token"/>.</param>
        /// <returns>A deadline the caller owns and disposes when the retrieval ends.</returns>
        internal static ArticleWorkRetrievalDeadline Start(TimeProvider time, CancellationToken callerToken)
        {
            ArgumentNullException.ThrowIfNull(time);
            return new ArticleWorkRetrievalDeadline(time, callerToken);
        }

        /// <inheritdoc />
        public void Dispose()
        {
            _linked.Dispose();
            _timer.Dispose();
        }
    }
}
