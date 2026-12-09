using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Nntp
{
    /// <summary>
    /// BF-REL-03: per-pool connect/authentication exponential backoff through the production <see cref="NntpSessionPool"/> path.
    /// </summary>
    public sealed class NntpConnectBackoffTests
    {
        private static readonly DateTimeOffset Start = DateTimeOffset.Parse("2026-10-01T00:00:00Z");

        /// <summary>
        /// Base schedule before jitter is 1s → 2s → 4s → 8s → 16s → 32s → 60s (cap).
        /// </summary>
        [Theory]
        [InlineData(1, 1)]
        [InlineData(2, 2)]
        [InlineData(3, 4)]
        [InlineData(4, 8)]
        [InlineData(5, 16)]
        [InlineData(6, 32)]
        [InlineData(7, 60)]
        [InlineData(8, 60)]
        [InlineData(30, 60)]
        public void Base_delay_follows_exponential_schedule_and_caps_at_60s(int consecutive, int expectedSeconds)
        {
            Assert.Equal(
                TimeSpan.FromSeconds(expectedSeconds),
                NntpConnectBackoff.ComputeBaseDelay(consecutive));
        }

        /// <summary>
        /// Jitter maps unit interval onto <c>[0.5 * base, base]</c>.
        /// </summary>
        [Theory]
        [InlineData(0.0)]
        [InlineData(0.5)]
        [InlineData(0.999)]
        public void Jitter_stays_within_documented_bounds(double unit)
        {
            var baseDelay = TimeSpan.FromSeconds(10);
            var applied = NntpConnectBackoff.ApplyJitter(baseDelay, unit);
            Assert.InRange(applied.Ticks, baseDelay.Ticks / 2, baseDelay.Ticks);
        }

        /// <summary>
        /// Mandatory regression: a transport that always returns 481 dials once; N acquires inside the window do not dial again.
        /// </summary>
        [Fact]
        public async Task Auth_481_pool_dials_once_then_suppresses_acquires_inside_backoff_window()
        {
            var factory = new ScriptedNntpTransportFactory();
            EnqueueAuthRejectedServers(factory, count: 8);
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 2,
                time: clock,
                username: "user",
                password: "bad",
                connectBackoffUnitInterval: static () => 1.0);

            var first = await Assert.ThrowsAsync<NntpProviderConnectException>(
                () => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(ArticleRetrievalKind.AuthenticationFailure, first.Kind);
            Assert.Equal(481, first.StatusCode);
            Assert.Single(factory.ConnectAttempts);
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(TimeSpan.FromSeconds(1), pool.ConnectBackoff.LastBaseDelay);

            for (var i = 0; i < 5; i++)
            {
                var suppressed = await Assert.ThrowsAsync<NntpProviderConnectException>(
                    () => pool.AcquireAsync(CancellationToken.None));
                Assert.Contains("connect backoff active", suppressed.Message, StringComparison.OrdinalIgnoreCase);
                Assert.Single(factory.ConnectAttempts);
            }

            Assert.Equal(0, pool.ActiveSessionCount);
            Assert.Equal(0, pool.LiveSessionCount);
        }

        /// <summary>
        /// After the backoff window expires, another dial is allowed; a further failure doubles the base delay.
        /// </summary>
        [Fact]
        public async Task Backoff_expiry_allows_dial_and_next_failure_advances_exponential_delay()
        {
            var factory = new ScriptedNntpTransportFactory();
            EnqueueAuthRejectedServers(factory, count: 4);
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: clock,
                username: "user",
                password: "bad",
                connectBackoffUnitInterval: static () => 1.0);

            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Single(factory.ConnectAttempts);
            Assert.Equal(TimeSpan.FromSeconds(1), pool.ConnectBackoff.LastBaseDelay);

            NntpSessionPoolTests.AdvancePastConnectBackoff(pool, clock);
            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(2, factory.ConnectAttempts.Count);
            Assert.Equal(2, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(TimeSpan.FromSeconds(2), pool.ConnectBackoff.LastBaseDelay);
        }

        /// <summary>
        /// Successful authentication clears consecutive failures so subsequent work is not throttled.
        /// </summary>
        [Fact]
        public async Task Successful_authentication_resets_backoff_and_permits_normal_dials()
        {
            var factory = new ScriptedNntpTransportFactory();
            EnqueueAuthRejectedServers(factory, count: 1);
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: clock,
                username: "user",
                password: "secret",
                connectBackoffUnitInterval: static () => 1.0);

            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);

            NntpSessionPoolTests.EnqueueReadyServers(factory, count: 2);
            NntpSessionPoolTests.AdvancePastConnectBackoff(pool, clock);
            await using var lease = await pool.AcquireAsync(CancellationToken.None);
            Assert.Equal(NntpSessionState.Ready, lease.Session.State);
            Assert.Equal(0, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(default, pool.ConnectBackoff.BackoffUntil);
        }

        /// <summary>
        /// TCP connect failure arms backoff; a later STARTTLS failure does not reset it.
        /// </summary>
        [Fact]
        public async Task Tcp_failure_then_tls_failure_do_not_reset_consecutive_failures()
        {
            var factory = new ScriptedNntpTransportFactory
            {
                ConnectException = new IOException("tcp down"),
            };
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);

            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);

            factory.ConnectException = null;
            factory.Enqueue(new ScriptedNntpServer { AdvertiseStartTls = true, CompleteAfterStartTls = true });
            NntpSessionPoolTests.AdvancePastConnectBackoff(pool, clock);

            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(2, factory.ConnectAttempts.Count);
            Assert.Equal(2, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(TimeSpan.FromSeconds(2), pool.ConnectBackoff.LastBaseDelay);
        }

        /// <summary>
        /// Caller cancellation during connect does not count as an upstream failure.
        /// </summary>
        [Fact]
        public async Task Caller_cancellation_during_connect_does_not_arm_backoff()
        {
            var factory = new ScriptedNntpTransportFactory
            {
                BlockConnect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, time: clock);
            using var cts = new CancellationTokenSource();
            var acquire = pool.AcquireAsync(cts.Token);
            await WaitUntilAsync(() => factory.CurrentConcurrentConnects == 1 && pool.LiveSessionCount == 1);
            await cts.CancelAsync();

            var failure = await Assert.ThrowsAsync<NntpProviderConnectException>(
                () => acquire.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(ArticleRetrievalKind.Cancelled, failure.Kind);
            Assert.Equal(0, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(default, pool.ConnectBackoff.BackoffUntil);
        }

        /// <summary>
        /// Pool dispose/shutdown cancellation during connect does not count as an upstream failure.
        /// </summary>
        [Fact]
        public async Task Pool_shutdown_cancellation_during_connect_does_not_arm_backoff()
        {
            var factory = new ScriptedNntpTransportFactory
            {
                BlockConnect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            var clock = new ManualTimeProvider(Start);
            var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, time: clock);
            var acquire = pool.AcquireAsync(CancellationToken.None);
            await WaitUntilAsync(() => factory.CurrentConcurrentConnects == 1 && pool.LiveSessionCount == 1);

            await pool.DisposeAsync();

            var failure = await Assert.ThrowsAsync<NntpProviderConnectException>(
                () => acquire.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(ArticleRetrievalKind.Cancelled, failure.Kind);
            Assert.Equal(0, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(default, pool.ConnectBackoff.BackoffUntil);
        }

        /// <summary>
        /// Idle authenticated sessions remain acquirable while replacement dials are suppressed.
        /// </summary>
        [Fact]
        public async Task Idle_authenticated_session_remains_acquirable_during_backoff()
        {
            var factory = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 2,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);

            var warm = await pool.AcquireAsync(CancellationToken.None);
            Assert.Single(factory.ConnectAttempts);

            factory.ConnectException = new IOException("provider down");
            var failedDial = pool.AcquireAsync(CancellationToken.None);
            var connectFault = await Assert.ThrowsAsync<NntpProviderConnectException>(
                () => failedDial.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Contains("provider down", connectFault.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(2, factory.ConnectAttempts.Count);
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);

            await warm.DisposeAsync();
            Assert.Equal(1, pool.IdleSessionCount);

            await using var reused = await pool.AcquireAsync(CancellationToken.None);
            Assert.Equal(NntpSessionState.Ready, reused.Session.State);
            Assert.Equal(2, factory.ConnectAttempts.Count);
        }

        /// <summary>
        /// Active leases remain usable while a concurrent replacement dial is backing off.
        /// </summary>
        [Fact]
        public async Task Active_session_remains_usable_while_replacement_backs_off()
        {
            var factory = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 2,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);

            await using var active = await pool.AcquireAsync(CancellationToken.None);
            factory.ConnectException = new IOException("down");
            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);

            using var article = await active.Session.DownloadArticleAsync("<a@b>", CancellationToken.None);
            Assert.Equal(ArticleRetrievalKind.ArticleNotFound, article.Kind);
            Assert.True(active.Session.IsReusable);
        }

        /// <summary>
        /// Backoff on one backbone does not suppress dials on another pool.
        /// </summary>
        [Fact]
        public async Task Backoff_is_isolated_per_provider_pool()
        {
            var failing = new ScriptedNntpTransportFactory
            {
                ConnectException = new IOException("giganews down"),
            };
            var healthy = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(healthy, count: 1);
            var clock = new ManualTimeProvider(Start);

            await using var giganews = NntpSessionPoolTests.CreatePool(
                failing,
                max: 1,
                time: clock,
                backbone: "Giganews",
                connectBackoffUnitInterval: static () => 1.0);
            await using var eweka = NntpSessionPoolTests.CreatePool(
                healthy,
                max: 1,
                time: clock,
                backbone: "Eweka",
                connectBackoffUnitInterval: static () => 1.0);

            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => giganews.AcquireAsync(CancellationToken.None));
            Assert.Equal(1, giganews.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(0, eweka.ConnectBackoff.ConsecutiveFailures);

            await using var lease = await eweka.AcquireAsync(CancellationToken.None);
            Assert.Equal(NntpSessionState.Ready, lease.Session.State);
            Assert.Single(healthy.ConnectAttempts);
        }

        /// <summary>
        /// <see cref="NntpSessionPool.BindProvider"/> clears stale backoff on capacity reconfiguration.
        /// </summary>
        [Fact]
        public async Task BindProvider_resets_stale_backoff_state()
        {
            var factory = new ScriptedNntpTransportFactory
            {
                ConnectException = new IOException("down"),
            };
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 2,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);

            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => pool.AcquireAsync(CancellationToken.None));
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);

            pool.BindProvider(
                new BackFillerProviderDefinition(
                    "Giganews",
                    "127.0.0.1",
                    119,
                    false,
                    null,
                    null,
                    0,
                    1,
                    0));
            Assert.Equal(0, pool.ConnectBackoff.ConsecutiveFailures);
            Assert.Equal(default, pool.ConnectBackoff.BackoffUntil);

            factory.ConnectException = null;
            NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
            await using var lease = await pool.AcquireAsync(CancellationToken.None);
            Assert.Equal(NntpSessionState.Ready, lease.Session.State);
        }

        /// <summary>
        /// A replaced pool does not inherit the previous pool's backoff counters.
        /// </summary>
        [Fact]
        public async Task New_pool_does_not_inherit_stale_backoff_from_disposed_pool()
        {
            var factory = new ScriptedNntpTransportFactory
            {
                ConnectException = new IOException("down"),
            };
            var clock = new ManualTimeProvider(Start);
            var first = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);
            _ = await Assert.ThrowsAsync<NntpProviderConnectException>(() => first.AcquireAsync(CancellationToken.None));
            Assert.Equal(1, first.ConnectBackoff.ConsecutiveFailures);
            await first.DisposeAsync();

            factory.ConnectException = null;
            NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
            await using var second = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);
            Assert.Equal(0, second.ConnectBackoff.ConsecutiveFailures);
            await using var lease = await second.AcquireAsync(CancellationToken.None);
            Assert.Equal(NntpSessionState.Ready, lease.Session.State);
        }

        /// <summary>
        /// Retirement-triggered replenishment respects an active connect backoff (no extra dial while backing off).
        /// </summary>
        [Fact]
        public async Task Retirement_replenish_respects_active_backoff()
        {
            var factory = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
            var clock = new ManualTimeProvider(Start);
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: clock,
                connectBackoffUnitInterval: static () => 1.0);

            await using (var lease = await pool.AcquireAsync(CancellationToken.None))
            {
                Assert.Single(factory.ConnectAttempts);
                factory.ConnectException = new IOException("down");
                lease.Retire();
            }

            await WaitUntilAsync(() => pool.ConnectBackoff.ConsecutiveFailures >= 1);
            var dialsAfterFailure = factory.ConnectAttempts.Count;
            clock.Advance(TimeSpan.FromMilliseconds(50));
            await Task.Yield();
            Assert.Equal(dialsAfterFailure, factory.ConnectAttempts.Count);
        }

        /// <summary>
        /// Zero-session periodic replenish advances the 15s virtual interval; dials resume only after backoff expires with that advance.
        /// </summary>
        [Fact]
        public async Task Periodic_replenish_respects_backoff_then_dials_after_virtual_interval()
        {
            var delays = new ReplenishDelayProbe();
            var factory = new ScriptedNntpTransportFactory
            {
                ConnectException = new IOException("down"),
            };
            await using var pool = NntpSessionPoolTests.CreatePool(
                factory,
                max: 1,
                time: delays,
                connectBackoffUnitInterval: static () => 1.0);

            await pool.EnsureDesiredSessionsAsync(CancellationToken.None);
            Assert.Single(factory.ConnectAttempts);
            Assert.Equal(1, pool.ConnectBackoff.ConsecutiveFailures);

            var release = await delays.WaitForNextAsync();
            release();
            await WaitUntilAsync(() => factory.ConnectAttempts.Count >= 2);
            Assert.Equal(2, factory.ConnectAttempts.Count);
        }

        private static void EnqueueAuthRejectedServers(ScriptedNntpTransportFactory factory, int count)
        {
            for (var i = 0; i < count; i++)
            {
                var server = new ScriptedNntpServer();
                server.Respond(static _ => "481 Authentication failed\r\n");
                factory.Enqueue(server);
            }
        }

        private static async Task WaitUntilAsync(Func<bool> predicate)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!predicate())
            {
                cts.Token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }

        /// <summary>
        /// Minimal replenish delay probe with a virtual clock advanced on each released wait.
        /// </summary>
        private sealed class ReplenishDelayProbe : TimeProvider
        {
            private readonly System.Collections.Concurrent.ConcurrentQueue<Action> _releases = new();
            private DateTimeOffset _utcNow = Start;

            public override DateTimeOffset GetUtcNow() => _utcNow;

            public async Task<Action> WaitForNextAsync()
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                while (!timeout.IsCancellationRequested)
                {
                    if (_releases.TryDequeue(out var release))
                    {
                        return release;
                    }

                    await Task.Yield();
                }

                throw new TimeoutException("Replenish delay was not entered.");
            }

            public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            {
                _ = period;
                _releases.Enqueue(() =>
                {
                    if (dueTime > TimeSpan.Zero)
                    {
                        _utcNow += dueTime;
                    }

                    callback(state);
                });
                return new OnceTimer();
            }

            private sealed class OnceTimer : ITimer
            {
                public bool Change(TimeSpan dueTime, TimeSpan period) => true;

                public void Dispose()
                {
                }

                public ValueTask DisposeAsync() => ValueTask.CompletedTask;
            }
        }
    }
}
