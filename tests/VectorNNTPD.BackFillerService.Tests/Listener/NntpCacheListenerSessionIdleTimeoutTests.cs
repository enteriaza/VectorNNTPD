using System.Text;
using System.Threading.Channels;
using VectorNNTPD.BackFillerService.Listener;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Retention;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Listener
{
    /// <summary>
    /// Cache listener session idle deadline: 60 s default, interruption of a blocked read, the activity definition,
    /// independence from server writes and background work, per-session timers, and timer removal on every exit path.
    /// </summary>
    /// <remarks>
    /// Every test drives the session clock with <see cref="ManualTimeProvider"/>. The retention authority uses a separate
    /// manual clock that is never advanced, so article expiry cannot interfere. No test sleeps.
    /// </remarks>
    public sealed class NntpCacheListenerSessionIdleTimeoutTests
    {
        /// <summary>Fixed start instant for both manual clocks.</summary>
        private static readonly DateTimeOffset Start = DateTimeOffset.Parse("2026-01-01T00:00:00Z");

        /// <summary>Upper bound on any single await for an asynchronous step. A guard against hangs, not a timing input.</summary>
        private static readonly TimeSpan Guard = TimeSpan.FromSeconds(10);

        /// <summary>Greeting written before the first command read.</summary>
        private static ReadOnlySpan<byte> Greeting => "201 NNTP Service Ready, posting prohibited\r\n"u8;

        /// <summary>The default idle deadline is 60 s and a non-positive deadline is rejected.</summary>
        [Fact]
        public async Task Default_idle_timeout_is_sixty_seconds_and_must_be_positive()
        {
            Assert.Equal(TimeSpan.FromSeconds(60), NntpCacheListenerSession.DefaultIdleTimeout);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            Assert.Throws<ArgumentOutOfRangeException>(() => new NntpCacheListenerSession(transport, authority, idleTimeout: TimeSpan.Zero));
            Assert.Throws<ArgumentOutOfRangeException>(() => new NntpCacheListenerSession(transport, authority, idleTimeout: TimeSpan.FromSeconds(-1)));
        }

        /// <summary>
        /// A session that receives nothing after the greeting is closed at exactly 60 s. The blocked read is cancelled,
        /// no further response is written, and the idle timer is removed.
        /// </summary>
        [Fact]
        public async Task Idle_session_is_closed_after_sixty_seconds_and_the_blocked_read_is_interrupted()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();
            Assert.Equal(1, clock.ActiveTimerCount);

            clock.Advance(TimeSpan.FromSeconds(60) - TimeSpan.FromTicks(1));
            Assert.False(transport.LastReadToken.IsCancellationRequested);
            Assert.False(run.IsCompleted);

            clock.Advance(TimeSpan.FromTicks(1));
            Assert.True(transport.LastReadToken.IsCancellationRequested);
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.Equal(1, transport.CanceledReads);
            Assert.Equal(Greeting.ToArray(), transport.Written);
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>
        /// A well-formed ARTICLE is client activity even when the article is not retained. The deadline moves to 60 s after it.
        /// </summary>
        [Fact]
        public async Task Well_formed_article_command_resets_the_idle_deadline()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            clock.Advance(TimeSpan.FromSeconds(50));
            transport.Send("ARTICLE <missing@example.test>\r\n");
            await transport.WaitForBlockedReadAsync();
            Assert.Contains("430 No Such Article Found\r\n"u8, transport.Written);

            clock.Advance(TimeSpan.FromSeconds(59));
            Assert.False(transport.LastReadToken.IsCancellationRequested);
            Assert.False(run.IsCompleted);

            clock.Advance(TimeSpan.FromSeconds(1));
            Assert.True(transport.LastReadToken.IsCancellationRequested);
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>
        /// Input that is not a well-formed ARTICLE does not move the deadline, even when it arrives every 10 s.
        /// Each case is answered (or buffered) and the session still closes at 60 s after its start.
        /// </summary>
        /// <param name="input">Client bytes sent every 10 s.</param>
        [Theory]
        [InlineData("DATE\r\n")]
        [InlineData("date\r\n")]
        [InlineData("DATE extra\r\n")]
        [InlineData("HELP\r\n")]
        [InlineData("CAPABILITIES\r\n")]
        [InlineData("\r\n")]
        [InlineData("ARTICLE\r\n")]
        [InlineData("ARTICLE 12\r\n")]
        [InlineData("ARTICLE not-a-message-id\r\n")]
        [InlineData("ARTICLE <a@b> extra\r\n")]
        [InlineData("QUIT now\r\n")]
        [InlineData("A")]
        public async Task Unsupported_or_meaningless_input_does_not_reset_the_idle_deadline(string input)
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            for (var i = 0; i < 5; i++)
            {
                clock.Advance(TimeSpan.FromSeconds(10));
                transport.Send(input);
                await transport.WaitForBlockedReadAsync();
                Assert.False(run.IsCompleted);
            }

            clock.Advance(TimeSpan.FromSeconds(10) - TimeSpan.FromTicks(1));
            Assert.False(transport.LastReadToken.IsCancellationRequested);
            clock.Advance(TimeSpan.FromTicks(1));
            Assert.True(transport.LastReadToken.IsCancellationRequested);
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.DoesNotContain("111 "u8, transport.Written);
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>
        /// Overlong lines are discarded with 501 and do not move the deadline. The discard read is also interrupted.
        /// </summary>
        [Fact]
        public async Task Overlong_lines_do_not_reset_the_idle_deadline()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            clock.Advance(TimeSpan.FromSeconds(20));
            transport.Send(new string('X', 600) + "\r\n");
            await transport.WaitForBlockedReadAsync();
            Assert.Contains("501 Syntax error\r\n"u8, transport.Written);

            clock.Advance(TimeSpan.FromSeconds(20));
            transport.Send(new string('Y', 700));
            await transport.WaitForBlockedReadAsync();

            clock.Advance(TimeSpan.FromSeconds(20));
            Assert.True(transport.LastReadToken.IsCancellationRequested);
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>
        /// A response write in progress is not interrupted by the idle deadline and does not extend it. The article is
        /// delivered and committed, and the session closes as soon as it returns to reading because the deadline already passed.
        /// </summary>
        [Fact]
        public async Task Server_response_writes_do_not_keep_an_idle_session_alive()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<a@b>");
            var transport = new PushTransport { BlockOnWriteNumber = 2 };
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            transport.Send("ARTICLE <a@b>\r\n");
            await transport.WriteEntered.Task.WaitAsync(Guard);
            clock.Advance(TimeSpan.FromSeconds(70));
            Assert.False(run.IsCompleted);
            Assert.Equal(1, authority.RetainedCount);

            transport.WriteRelease.TrySetResult();
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.Contains(prepared.ArtData, transport.Written);
            Assert.EndsWith(".\r\n", Encoding.ASCII.GetString(transport.Written), StringComparison.Ordinal);
            Assert.Equal(0, authority.RetainedCount);
            Assert.Equal(0, transport.CanceledReads);
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>
        /// Retention work on the shared authority while the session is idle (new articles, sweeps) is not client activity.
        /// </summary>
        [Fact]
        public async Task Background_retention_activity_does_not_keep_an_idle_session_alive()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            for (var i = 0; i < 3; i++)
            {
                clock.Advance(TimeSpan.FromSeconds(15));
                _ = RetentionTestArticles.RetainPrepared(authority, $"<bg{i}@example.test>");
                _ = authority.SweepExpired();
            }

            clock.Advance(TimeSpan.FromSeconds(15));
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.Equal(3, authority.RetainedCount);
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>Each session has its own deadline and timer. One expiring does not affect another.</summary>
        [Fact]
        public async Task Sessions_time_out_independently()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var first = new PushTransport();
            var second = new PushTransport();
            var firstRun = new NntpCacheListenerSession(first, authority, clock).RunAsync(CancellationToken.None);
            await first.WaitForBlockedReadAsync();

            clock.Advance(TimeSpan.FromSeconds(30));
            var secondRun = new NntpCacheListenerSession(second, authority, clock).RunAsync(CancellationToken.None);
            await second.WaitForBlockedReadAsync();
            Assert.Equal(2, clock.ActiveTimerCount);

            clock.Advance(TimeSpan.FromSeconds(30));
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => firstRun.WaitAsync(Guard));
            Assert.False(second.LastReadToken.IsCancellationRequested);
            Assert.False(secondRun.IsCompleted);
            Assert.Equal(1, clock.ActiveTimerCount);

            clock.Advance(TimeSpan.FromSeconds(30));
            await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => secondRun.WaitAsync(Guard));
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>A configured idle timeout replaces the default.</summary>
        [Fact]
        public async Task Configured_idle_timeout_is_used()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock, TimeSpan.FromSeconds(5)).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            clock.Advance(TimeSpan.FromSeconds(5));
            var timeout = await Assert.ThrowsAsync<CacheListenerIdleTimeoutException>(() => run.WaitAsync(Guard));
            Assert.Contains("00:00:05", timeout.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Service cancellation is reported as cancellation, not as an idle timeout, and removes the timer.
        /// A later clock advance has nothing to fire.
        /// </summary>
        [Fact]
        public async Task Service_cancellation_is_not_an_idle_timeout_and_removes_the_timer()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            using var cts = new CancellationTokenSource();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(cts.Token);
            await transport.WaitForBlockedReadAsync();

            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run.WaitAsync(Guard));
            Assert.Equal(0, clock.ActiveTimerCount);
            clock.Advance(TimeSpan.FromSeconds(120));
            Assert.Equal(1, transport.CanceledReads);
        }

        /// <summary>Peer close and QUIT both end the session normally and remove the timer.</summary>
        /// <param name="quit">When true the client sends QUIT; otherwise it closes its side.</param>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task Normal_session_end_removes_the_idle_timer(bool quit)
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            if (quit)
            {
                transport.Send("QUIT\r\n");
            }
            else
            {
                transport.Close();
            }

            await run.WaitAsync(Guard);
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>A transport read failure propagates unchanged and still removes the timer.</summary>
        [Fact]
        public async Task Transport_failure_removes_the_idle_timer()
        {
            var clock = new ManualTimeProvider(Start);
            await using var authority = CreateAuthority();
            var transport = new PushTransport();
            var run = new NntpCacheListenerSession(transport, authority, clock).RunAsync(CancellationToken.None);
            await transport.WaitForBlockedReadAsync();

            transport.Fail(new IOException("connection reset"));
            await Assert.ThrowsAsync<IOException>(() => run.WaitAsync(Guard));
            Assert.Equal(0, clock.ActiveTimerCount);
        }

        /// <summary>Creates a retention authority on its own clock, which these tests never advance.</summary>
        /// <returns>An authority with room for several small articles.</returns>
        private static ArticleRetentionAuthority CreateAuthority() =>
            ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), 1_000_000);

        /// <summary>
        /// Transport whose reads block until the test pushes bytes, closes, or fails it. Reads observe cancellation.
        /// </summary>
        private sealed class PushTransport : ICacheListenerTransport
        {
            /// <summary>Inbound chunks. Completion is peer close; completion with an error is a transport failure.</summary>
            private readonly Channel<byte[]> _inbound = Channel.CreateUnbounded<byte[]>(new UnboundedChannelOptions { SingleReader = true });

            /// <summary>Released once each time a read finds no data and starts waiting.</summary>
            private readonly SemaphoreSlim _readBlocked = new(0);

            /// <summary>Serializes access to <see cref="_written"/>.</summary>
            private readonly Lock _gate = new();

            /// <summary>Bytes accepted by writes.</summary>
            private readonly List<byte> _written = [];

            /// <summary>Unconsumed remainder of the current inbound chunk.</summary>
            private byte[]? _chunk;

            /// <summary>Offset into <see cref="_chunk"/>.</summary>
            private int _chunkOffset;

            /// <summary>Write calls so far.</summary>
            private int _writeCalls;

            /// <summary>Reads that ended with cancellation.</summary>
            private int _canceledReads;

            /// <summary>Gets the token passed to the most recent read that had to wait.</summary>
            internal CancellationToken LastReadToken { get; private set; }

            /// <summary>Gets the number of reads that ended with cancellation.</summary>
            internal int CanceledReads => Volatile.Read(ref _canceledReads);

            /// <summary>Write call number that waits for <see cref="WriteRelease"/>. Zero disables blocking.</summary>
            internal int BlockOnWriteNumber { get; init; }

            /// <summary>Completed when the blocking write starts.</summary>
            internal TaskCompletionSource WriteEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Completes the blocking write.</summary>
            internal TaskCompletionSource WriteRelease { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            /// <summary>Gets a copy of every written byte.</summary>
            internal byte[] Written
            {
                get
                {
                    lock (_gate)
                    {
                        return [.. _written];
                    }
                }
            }

            /// <summary>Queues ASCII client bytes.</summary>
            /// <param name="ascii">Bytes to deliver to the next reads.</param>
            internal void Send(string ascii) => Assert.True(_inbound.Writer.TryWrite(Encoding.ASCII.GetBytes(ascii)));

            /// <summary>Simulates peer close after any queued bytes.</summary>
            internal void Close() => _inbound.Writer.TryComplete();

            /// <summary>Makes the waiting read fail with <paramref name="failure"/>.</summary>
            /// <param name="failure">Exception the read throws.</param>
            internal void Fail(Exception failure) => _inbound.Writer.TryComplete(failure);

            /// <summary>Waits until the session is blocked in a read with no pending input.</summary>
            /// <returns>A task that completes when the next blocked read is observed.</returns>
            internal async Task WaitForBlockedReadAsync() => Assert.True(await _readBlocked.WaitAsync(Guard));

            /// <inheritdoc />
            public async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken)
            {
                if (_chunk is null)
                {
                    if (!_inbound.Reader.TryRead(out var next))
                    {
                        LastReadToken = cancellationToken;
                        _readBlocked.Release();
                        try
                        {
                            if (!await _inbound.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false)
                                || !_inbound.Reader.TryRead(out next))
                            {
                                return 0;
                            }
                        }
                        catch (OperationCanceledException)
                        {
                            Interlocked.Increment(ref _canceledReads);
                            throw;
                        }
                    }

                    _chunk = next;
                    _chunkOffset = 0;
                }

                var count = Math.Min(buffer.Length, _chunk.Length - _chunkOffset);
                _chunk.AsSpan(_chunkOffset, count).CopyTo(buffer.Span);
                _chunkOffset += count;
                if (_chunkOffset == _chunk.Length)
                {
                    _chunk = null;
                }

                return count;
            }

            /// <inheritdoc />
            public async ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
            {
                if (Interlocked.Increment(ref _writeCalls) == BlockOnWriteNumber)
                {
                    WriteEntered.TrySetResult();
                    await WriteRelease.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                lock (_gate)
                {
                    _written.AddRange(buffer.Span);
                }

                return buffer.Length;
            }

            /// <inheritdoc />
            public ValueTask DisposeAsync()
            {
                _readBlocked.Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
