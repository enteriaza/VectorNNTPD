using Microsoft.Extensions.Logging;
using VectorNNTPD.BackFillerService.Listener;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Listener
{
    /// <summary>
    /// Per-connection warning rate limiting: one Warning per kind per window, suppressed counts carried on the next
    /// logged event or reported by the periodic timer, exact accounting under concurrency, and timer removal on dispose.
    /// </summary>
    public sealed class CacheListenerConnectionWarningLimiterTests
    {
        /// <summary>Fixed start instant for the manual clock.</summary>
        private static readonly DateTimeOffset Start = DateTimeOffset.Parse("2026-01-01T00:00:00Z");

        /// <summary>Event id of <see cref="CacheListenerLogMessages.ConnectionWarningsSuppressed"/>.</summary>
        private const int SuppressedEventId = 5422;

        /// <summary>
        /// The first event in a window is allowed, later ones are counted, and the first event of the next window carries the count.
        /// </summary>
        [Fact]
        public void First_event_per_window_is_logged_and_the_next_window_carries_the_suppressed_count()
        {
            var clock = new ManualTimeProvider(Start);
            var logger = new CollectingLogger<CacheListenerService>();
            using var limiter = new CacheListenerConnectionWarningLimiter(logger, clock, TimeSpan.FromSeconds(10));

            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.HandshakeFailed, out var first));
            Assert.Equal(0, first);
            for (var i = 0; i < 7; i++)
            {
                Assert.False(limiter.TryEnter(CacheListenerConnectionWarning.HandshakeFailed, out var none));
                Assert.Equal(0, none);
            }

            clock.Advance(TimeSpan.FromSeconds(10) - TimeSpan.FromTicks(1));
            Assert.False(limiter.TryEnter(CacheListenerConnectionWarning.HandshakeFailed, out _));

            clock.Advance(TimeSpan.FromTicks(1));
            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.HandshakeFailed, out var carried));
            Assert.Equal(8, carried);
            Assert.Equal(10, limiter.Observed(CacheListenerConnectionWarning.HandshakeFailed));
            Assert.Equal(8, limiter.Suppressed(CacheListenerConnectionWarning.HandshakeFailed));
        }

        /// <summary>Each kind has its own window, so a flood of one kind does not hide the first event of another.</summary>
        [Fact]
        public void Kinds_are_limited_independently()
        {
            var clock = new ManualTimeProvider(Start);
            using var limiter = new CacheListenerConnectionWarningLimiter(new CollectingLogger<CacheListenerService>(), clock);

            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.CapacityRejected, out _));
            Assert.False(limiter.TryEnter(CacheListenerConnectionWarning.CapacityRejected, out _));
            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.ConnectionTimedOut, out _));
            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.HandshakeFailed, out _));
            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.ConnectionFailed, out _));
            Assert.Equal(1, limiter.Suppressed(CacheListenerConnectionWarning.CapacityRejected));
            Assert.Equal(0, limiter.Suppressed(CacheListenerConnectionWarning.ConnectionTimedOut));
        }

        /// <summary>
        /// The periodic timer reports a pending suppressed count once, at Warning, even when no further event arrives.
        /// A period with nothing pending writes nothing.
        /// </summary>
        [Fact]
        public void Periodic_report_logs_pending_suppressed_counts_once()
        {
            var clock = new ManualTimeProvider(Start);
            var logger = new CollectingLogger<CacheListenerService>();
            using var limiter = new CacheListenerConnectionWarningLimiter(logger, clock, TimeSpan.FromSeconds(10));
            limiter.Start();
            limiter.Start();
            Assert.Equal(1, clock.ActiveTimerCount);

            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.CapacityRejected, out _));
            for (var i = 0; i < 25; i++)
            {
                Assert.False(limiter.TryEnter(CacheListenerConnectionWarning.CapacityRejected, out _));
            }

            clock.Advance(TimeSpan.FromSeconds(10));
            var report = Assert.Single(logger.Entries, static entry => entry.EventId.Id == SuppressedEventId);
            Assert.Equal(LogLevel.Warning, report.Level);
            Assert.Equal(25L, StateValue(report, "Count"));
            Assert.Equal(nameof(CacheListenerConnectionWarning.CapacityRejected), StateValue(report, "Event"));

            clock.Advance(TimeSpan.FromSeconds(30));
            Assert.Single(logger.Entries, static entry => entry.EventId.Id == SuppressedEventId);

            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.CapacityRejected, out var carried));
            Assert.Equal(0, carried);
        }

        /// <summary>Dispose removes the report timer and reports whatever is still pending. A second dispose does nothing.</summary>
        [Fact]
        public void Dispose_removes_the_timer_and_reports_the_remainder()
        {
            var clock = new ManualTimeProvider(Start);
            var logger = new CollectingLogger<CacheListenerService>();
            using var limiter = new CacheListenerConnectionWarningLimiter(logger, clock);
            limiter.Start();
            Assert.True(limiter.TryEnter(CacheListenerConnectionWarning.ConnectionFailed, out _));
            Assert.False(limiter.TryEnter(CacheListenerConnectionWarning.ConnectionFailed, out _));
            Assert.False(limiter.TryEnter(CacheListenerConnectionWarning.ConnectionFailed, out _));

            limiter.Dispose();
            limiter.Dispose();
            limiter.Start();

            Assert.Equal(0, clock.ActiveTimerCount);
            var report = Assert.Single(logger.Entries, static entry => entry.EventId.Id == SuppressedEventId);
            Assert.Equal(2L, StateValue(report, "Count"));
        }

        /// <summary>
        /// Many threads entering the same kind at one instant allow exactly one Warning. Every other event is counted once,
        /// and the counts reported by concurrent summaries plus the final dispose add up to the suppressed total.
        /// </summary>
        [Fact]
        public async Task Concurrent_events_are_limited_and_every_suppressed_event_is_reported_exactly_once()
        {
            const int threads = 16;
            const int perThread = 2_000;
            var clock = new ManualTimeProvider(Start);
            var logger = new CollectingLogger<CacheListenerService>();
            using var limiter = new CacheListenerConnectionWarningLimiter(logger, clock, TimeSpan.FromSeconds(10));
            using var barrier = new Barrier(threads + 1);
            var allowed = 0;
            var carried = 0L;

            var workers = Enumerable.Range(0, threads).Select(_ => Task.Factory.StartNew(
                () =>
                {
                    barrier.SignalAndWait();
                    for (var i = 0; i < perThread; i++)
                    {
                        if (limiter.TryEnter(CacheListenerConnectionWarning.ConnectionTimedOut, out var suppressed))
                        {
                            Interlocked.Increment(ref allowed);
                            Interlocked.Add(ref carried, suppressed);
                        }
                    }
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default)).ToArray();
            var reporter = Task.Factory.StartNew(
                () =>
                {
                    barrier.SignalAndWait();
                    for (var i = 0; i < 200; i++)
                    {
                        limiter.ReportSuppressed();
                    }
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            await Task.WhenAll([.. workers, reporter]).WaitAsync(TimeSpan.FromSeconds(30));
            limiter.Dispose();

            const long total = threads * perThread;
            Assert.Equal(1, allowed);
            Assert.Equal(0, carried);
            Assert.Equal(total, limiter.Observed(CacheListenerConnectionWarning.ConnectionTimedOut));
            Assert.Equal(total - 1, limiter.Suppressed(CacheListenerConnectionWarning.ConnectionTimedOut));
            var reported = logger.Entries
                .Where(static entry => entry.EventId.Id == SuppressedEventId)
                .Sum(static entry => (long)StateValue(entry, "Count")!);
            Assert.Equal(total - 1, reported);
        }

        /// <summary>A non-positive interval is rejected.</summary>
        [Fact]
        public void Non_positive_interval_is_rejected()
        {
            var clock = new ManualTimeProvider(Start);
            var logger = new CollectingLogger<CacheListenerService>();
            Assert.Throws<ArgumentOutOfRangeException>(() => new CacheListenerConnectionWarningLimiter(logger, clock, TimeSpan.Zero));
            Assert.Equal(TimeSpan.FromSeconds(10), CacheListenerConnectionWarningLimiter.DefaultInterval);
        }

        /// <summary>Reads one structured property from a captured source-generated log entry.</summary>
        /// <param name="entry">Captured entry.</param>
        /// <param name="name">Template property name.</param>
        /// <returns>The property value.</returns>
        private static object? StateValue(CollectedLog entry, string name)
        {
            var state = Assert.IsAssignableFrom<IReadOnlyList<KeyValuePair<string, object?>>>(entry.State);
            return Assert.Single(state, pair => pair.Key == name).Value;
        }
    }
}
