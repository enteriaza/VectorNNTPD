using System.Diagnostics;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>NNTP session counts taken from one pool or aggregated across pools.</summary>
    /// <param name="Desired">Desired sessions.</param>
    /// <param name="Connecting">Establishment attempts currently connecting.</param>
    /// <param name="Ready">Successfully established sessions.</param>
    /// <param name="Idle">Ready sessions not currently leased.</param>
    /// <param name="Busy">Ready sessions currently leased.</param>
    /// <param name="Failed">Failed establishment attempts.</param>
    /// <param name="Remaining">Desired sessions minus ready sessions.</param>
    internal readonly record struct NntpSessionAccounting(
        int Desired,
        int Connecting,
        int Ready,
        int Idle,
        int Busy,
        int Failed,
        int Remaining);

    /// <summary>Article Work consumer-channel counts.</summary>
    /// <param name="Desired">Desired consumer channels.</param>
    /// <param name="Starting">Consumer channels currently starting.</param>
    /// <param name="Running">Running consumer channels.</param>
    /// <param name="Failed">Failed consumer-channel starts.</param>
    internal readonly record struct ArticleWorkConsumerAccounting(
        int Desired,
        int Starting,
        int Running,
        int Failed);

    /// <summary>
    /// Process-wide BackFiller startup progress. Values are aggregate counts and first-event timings.
    /// </summary>
    /// <remarks>
    /// The tracker does not label individual connections. Prometheus export uses instance scope only.
    /// </remarks>
    internal static class BackFillerStartupProgress
    {
        private static long _startedTimestamp;
        private static int _connecting;
        private static int _initializing;
        private static int _rabbitMqInitializing;
        private static int _failedAttempts;
        private static int _configured;
        private static int _ready;
        private static int _pendingPoolFills;
        private static int _firstSessionRecorded;
        private static int _firstArticleRecorded;
        private static int _allConnectionsRecorded;
        private static long _firstSessionTicks = -1;
        private static long _firstArticleTicks = -1;
        private static long _allConnectionsTicks = -1;

        /// <summary>Gets the number of NNTP attempts currently connecting.</summary>
        internal static int Connecting => Volatile.Read(ref _connecting);

        /// <summary>Gets the number of NNTP attempts reserved and not yet finished.</summary>
        internal static int Initializing => Volatile.Read(ref _initializing);

        /// <summary>Gets the number of Article Work consumer channels currently initializing.</summary>
        internal static int RabbitMqInitializing => Volatile.Read(ref _rabbitMqInitializing);

        /// <summary>Gets failed startup connection attempts.</summary>
        internal static int FailedAttempts => Volatile.Read(ref _failedAttempts);

        /// <summary>Gets the configured NNTP connection count observed at startup.</summary>
        internal static int Configured => Volatile.Read(ref _configured);

        /// <summary>Gets ready NNTP sessions observed during startup.</summary>
        internal static int Ready => Volatile.Read(ref _ready);

        /// <summary>Gets elapsed startup time until the first usable NNTP session, or <see langword="null"/>.</summary>
        internal static TimeSpan? TimeToFirstUsableSession => ReadElapsed(Interlocked.Read(ref _firstSessionTicks));

        /// <summary>Gets elapsed startup time until the first completed article, or <see langword="null"/>.</summary>
        internal static TimeSpan? TimeToFirstCompletedArticle => ReadElapsed(Interlocked.Read(ref _firstArticleTicks));

        /// <summary>Gets elapsed startup time until every scheduled pool fill finished, or <see langword="null"/>.</summary>
        internal static TimeSpan? TimeToAllConnectionsInitialized => ReadElapsed(Interlocked.Read(ref _allConnectionsTicks));

        /// <summary>Marks the beginning of progressive BackFiller startup once.</summary>
        internal static void MarkStartupStarted()
        {
            Interlocked.CompareExchange(ref _startedTimestamp, Stopwatch.GetTimestamp(), 0);
            Publish();
        }

        /// <summary>Records the configured connection count.</summary>
        internal static void SetConfigured(int configured)
        {
            Volatile.Write(ref _configured, Math.Max(0, configured));
            Publish();
        }

        /// <summary>Notes that a pool fill was scheduled.</summary>
        internal static void NotePoolFillScheduled()
        {
            Interlocked.Increment(ref _pendingPoolFills);
            Interlocked.Exchange(ref _allConnectionsRecorded, 0);
            Interlocked.Exchange(ref _allConnectionsTicks, -1);
        }

        /// <summary>Notes that a scheduled pool fill finished.</summary>
        internal static void NotePoolFillCompleted()
        {
            if (Interlocked.Decrement(ref _pendingPoolFills) == 0
                && Interlocked.CompareExchange(ref _allConnectionsRecorded, 1, 0) == 0)
            {
                Interlocked.Exchange(ref _allConnectionsTicks, ElapsedTicks());
            }

            Publish();
        }

        /// <summary>Notes that an NNTP session attempt was reserved.</summary>
        internal static void BeginInitializing()
        {
            Interlocked.Increment(ref _initializing);
            Publish();
        }

        /// <summary>Notes that an NNTP session attempt finished.</summary>
        internal static void EndInitializing()
        {
            Interlocked.Decrement(ref _initializing);
            Publish();
        }

        /// <summary>Notes that an NNTP connect entered DNS, TCP, TLS, or authentication.</summary>
        internal static void BeginConnecting()
        {
            Interlocked.Increment(ref _connecting);
            Publish();
        }

        /// <summary>Notes that an NNTP connect left DNS, TCP, TLS, or authentication.</summary>
        internal static void EndConnecting()
        {
            Interlocked.Decrement(ref _connecting);
            Publish();
        }

        /// <summary>Notes that an Article Work consumer channel is being initialized.</summary>
        internal static void BeginRabbitMqInitialization()
        {
            Interlocked.Increment(ref _rabbitMqInitializing);
            Publish();
        }

        /// <summary>Notes that an Article Work consumer channel initialization finished.</summary>
        internal static void EndRabbitMqInitialization()
        {
            Interlocked.Decrement(ref _rabbitMqInitializing);
            Publish();
        }

        /// <summary>Notes a failed startup attempt.</summary>
        internal static void NoteFailedAttempt()
        {
            Interlocked.Increment(ref _failedAttempts);
            Publish();
        }

        /// <summary>Sets the aggregate ready NNTP session count.</summary>
        internal static void SetReady(int ready)
        {
            Volatile.Write(ref _ready, Math.Max(0, ready));
            if (ready > 0 && Interlocked.CompareExchange(ref _firstSessionRecorded, 1, 0) == 0)
            {
                Interlocked.Exchange(ref _firstSessionTicks, ElapsedTicks());
            }

            Publish();
        }

        /// <summary>Notes that an Article Work consumer became ready.</summary>
        internal static void NoteConsumerReady()
        {
            Publish();
        }

        /// <summary>Notes completion of an article.</summary>
        internal static void NoteArticleCompleted()
        {
            if (Volatile.Read(ref _firstArticleRecorded) == 0
                && Interlocked.CompareExchange(ref _firstArticleRecorded, 1, 0) == 0)
            {
                Interlocked.Exchange(ref _firstArticleTicks, ElapsedTicks());
                Publish();
            }
        }

        /// <summary>Resets process-wide startup progress. Tests use this to isolate measurements.</summary>
        internal static void ResetForTests()
        {
            Interlocked.Exchange(ref _startedTimestamp, 0);
            Volatile.Write(ref _connecting, 0);
            Volatile.Write(ref _initializing, 0);
            Volatile.Write(ref _rabbitMqInitializing, 0);
            Volatile.Write(ref _failedAttempts, 0);
            Volatile.Write(ref _configured, 0);
            Volatile.Write(ref _ready, 0);
            Volatile.Write(ref _pendingPoolFills, 0);
            Volatile.Write(ref _firstSessionRecorded, 0);
            Volatile.Write(ref _firstArticleRecorded, 0);
            Volatile.Write(ref _allConnectionsRecorded, 0);
            Interlocked.Exchange(ref _firstSessionTicks, -1);
            Interlocked.Exchange(ref _firstArticleTicks, -1);
            Interlocked.Exchange(ref _allConnectionsTicks, -1);
        }

        private static long ElapsedTicks()
        {
            var started = Interlocked.Read(ref _startedTimestamp);
            if (started == 0)
            {
                started = Stopwatch.GetTimestamp();
                Interlocked.CompareExchange(ref _startedTimestamp, started, 0);
                started = Interlocked.Read(ref _startedTimestamp);
            }

            return Stopwatch.GetElapsedTime(started).Ticks;
        }

        private static TimeSpan? ReadElapsed(long ticks) =>
            ticks < 0 ? null : TimeSpan.FromTicks(ticks);

        private static void Publish()
        {
            BackFillerPrometheusMetrics.Current.SetStartupProgress(
                Volatile.Read(ref _configured),
                Math.Max(0, Volatile.Read(ref _connecting)),
                Math.Max(0, Volatile.Read(ref _initializing)),
                Math.Max(0, Volatile.Read(ref _rabbitMqInitializing)),
                Math.Max(0, Volatile.Read(ref _ready)),
                Volatile.Read(ref _failedAttempts),
                Seconds(Interlocked.Read(ref _firstSessionTicks)),
                Seconds(Interlocked.Read(ref _firstArticleTicks)),
                Seconds(Interlocked.Read(ref _allConnectionsTicks)));
        }

        private static double Seconds(long ticks) =>
            ticks < 0 ? 0 : TimeSpan.FromTicks(ticks).TotalSeconds;
    }
}
