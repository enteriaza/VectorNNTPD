using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Retention
{
    /// <summary>
    /// Production default retention TTL is thirty seconds (Reader absolute Found-collection budget).
    /// Authority unit fixtures still use a ten-second TTL unless overridden.
    /// </summary>
    public sealed class ArticleRetentionTtlTests
    {
        /// <summary>UTC anchor for deterministic expiry.</summary>
        private static readonly DateTimeOffset Start = new(2026, 12, 9, 0, 0, 0, TimeSpan.Zero);

        /// <summary>TTL used by <see cref="ArticleRetentionAuthorityTests.Create"/> when callers omit an override.</summary>
        private static readonly TimeSpan FixtureTtl = TimeSpan.FromSeconds(10);

        /// <summary>Production default projected by the options type.</summary>
        private static readonly TimeSpan ProductionDefaultTtl = TimeSpan.FromSeconds(30);

        /// <summary>Binder and options defaults are exactly thirty seconds.</summary>
        [Fact]
        public void Options_default_retention_ttl_is_thirty_seconds()
        {
            Assert.Equal(30, new BackFillerArticleRetentionOptions().RetentionTtlSeconds);
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            Assert.Equal(ProductionDefaultTtl, runtime.ArticleRetention.RetentionTtl);
            // M5: pending budget = RetentionTtl + default PublishConfirmTimeout (10s).
            Assert.Equal(TimeSpan.FromSeconds(40), runtime.ArticleRetention.PublicationPendingBudget);
        }

        /// <summary>An explicit operator TTL is projected and validated inside the existing 1–60 range.</summary>
        /// <param name="seconds">Configured RetentionTtlSeconds.</param>
        [Theory]
        [InlineData(1)]
        [InlineData(30)]
        [InlineData(60)]
        public void Explicit_operator_ttl_override_is_projected(int seconds)
        {
            var options = BackFillerTestOptions.CreateValid();
            options.ArticleRetention.RetentionTtlSeconds = seconds;
            var result = BackFillerTestOptions.CreateValidator().Validate(null, options);
            Assert.True(result.Succeeded, string.Join("; ", result.Failures ?? []));

            var runtime = BackFillerRuntimeOptionsFactory.Create(
                options,
                BackFillerTestOptions.CreateValidNntpDb());
            Assert.Equal(TimeSpan.FromSeconds(seconds), runtime.ArticleRetention.RetentionTtl);
            Assert.Equal(
                TimeSpan.FromSeconds(seconds) + TimeSpan.FromSeconds(10),
                runtime.ArticleRetention.PublicationPendingBudget);
        }

        /// <summary>Values outside 1–60 fail ValidateOnStart.</summary>
        /// <param name="seconds">Invalid RetentionTtlSeconds.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        [InlineData(61)]
        public void Validate_rejects_ttl_outside_1_to_60(int seconds)
        {
            var options = BackFillerTestOptions.CreateValid();
            options.ArticleRetention.RetentionTtlSeconds = seconds;
            var result = BackFillerTestOptions.CreateValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(
                result.Failures!,
                static f => f.Contains("RetentionTtlSeconds", StringComparison.Ordinal));
        }

        /// <summary>
        /// Retain, then an immediate claim at T+9.999s (before the default boundary), succeeds.
        /// That is the post-Success fetch path: retention precedes the reply, and the claim is acquired
        /// before expiry. TTL is not extended by the claim.
        /// </summary>
        [Fact]
        public async Task Immediate_fetch_before_ten_second_boundary_succeeds()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: 1024 * 1024);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<immediate@example.test>");
            prepared.Record.ReleaseUnusedCanonicalBuffer();

            time.Advance(FixtureTtl - TimeSpan.FromTicks(1));
            using var claim = ArticleRetentionAuthorityTests.Claim(
                authority,
                "<immediate@example.test>",
                prepared.ArtData);
            Assert.Equal(prepared.ArtData.Length, authority.RetainedPayloadBytes);
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(1, authority.RetainedCount);
        }

        /// <summary>
        /// At the fixture ten-second boundary the entry is gone: a delayed claim is NotFound and sweep finds nothing.
        /// </summary>
        [Fact]
        public async Task Delayed_fetch_at_ten_second_boundary_is_not_found()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: 1024 * 1024);
            _ = RetentionTestArticles.RetainPrepared(authority, "<late@example.test>");

            time.Advance(FixtureTtl);
            ArticleRetentionAuthorityTests.AssertNotFound(authority, "<late@example.test>");
            Assert.Equal(0, authority.RetainedCount);
            Assert.Equal(0, authority.AccountedPayloadBytes);
            Assert.Equal(0, authority.SweepExpired());
        }

        /// <summary>
        /// An acquired claim stays readable after the original retention TTL expires. Bytes move to claim-held
        /// and leave only when the claim settles, exactly once.
        /// </summary>
        [Fact]
        public async Task Acquired_claim_survives_ttl_expiry_and_releases_claim_held_bytes_once()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: 1024 * 1024);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<held@example.test>");
            prepared.Record.ReleaseUnusedCanonicalBuffer();
            var capacity = (int)authority.RetainedPayloadBytes;

            using var claim = ArticleRetentionAuthorityTests.Claim(
                authority,
                "<held@example.test>",
                prepared.ArtData);

            time.Advance(FixtureTtl);
            Assert.Equal(capacity, authority.SweepExpired());
            Assert.Equal(0, authority.RetainedCount);
            Assert.Equal(0, authority.RetainedPayloadBytes);
            Assert.Equal(capacity, authority.ClaimHeldPayloadBytes);
            Assert.True(claim.ArticleBytes.Span.SequenceEqual(prepared.ArtData));
            ArticleRetentionAuthorityTests.AssertNotFound(authority, "<held@example.test>");

            claim.Commit();
            claim.Dispose();
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(0, authority.AccountedPayloadBytes);
        }

        /// <summary>
        /// Concurrent sweep and claim settlement leave no accounted bytes and no double release.
        /// </summary>
        [Fact]
        public async Task Concurrent_expiry_and_claim_settlement_leave_zero_accounted_bytes()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: 1024 * 1024);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<race@example.test>");
            prepared.Record.ReleaseUnusedCanonicalBuffer();
            var capacity = (int)authority.RetainedPayloadBytes;
            using var claim = ArticleRetentionAuthorityTests.Claim(
                authority,
                "<race@example.test>",
                prepared.ArtData);

            time.Advance(FixtureTtl);
            using var start = new Barrier(2);
            long swept = -1;
            var sweep = Task.Factory.StartNew(
                () =>
                {
                    start.SignalAndWait();
                    swept = authority.SweepExpired();
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            var settle = Task.Factory.StartNew(
                () =>
                {
                    start.SignalAndWait();
                    claim.Commit();
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            await Task.WhenAll(sweep, settle).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(swept == 0 || swept == capacity);
            Assert.Equal(0, authority.RetainedPayloadBytes);
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(0, authority.AccountedPayloadBytes);
            Assert.Equal(0, authority.SweepExpired());
            claim.Dispose();
            Assert.Equal(0, authority.AccountedPayloadBytes);
        }

        /// <summary>
        /// Models the Article Work Success path: retain, then a listener claim at the same clock reading.
        /// The reply would publish between those two steps; the claim does not depend on reply bytes.
        /// </summary>
        [Fact]
        public async Task Retain_then_immediate_listener_claim_matches_success_fetch_ordering()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: 1024 * 1024);
            var prepared = RetentionTestArticles.Create("<rpc@example.test>");
            var retained = authority.RetainCanonical(
                prepared.MessageId,
                prepared.RequestId,
                prepared.Record,
                prepared.SelectedDateHeaderName);
            prepared.Record.ReleaseUnusedCanonicalBuffer();
            Assert.True(retained.IsAvailable);
            Assert.Equal(ArticleRetentionKind.Retained, retained.Kind);
            Assert.False(string.IsNullOrEmpty(retained.Fqdn));
            Assert.True(retained.ListenerPort > 0);

            // Requestor would receive Success(Fqdn, ListenerPort, ArticleId) here, then ARTICLE <message-id>.
            using var claim = ArticleRetentionAuthorityTests.Claim(
                authority,
                prepared.MessageId,
                prepared.ArtData);
            claim.Commit();
            Assert.Equal(0, authority.AccountedPayloadBytes);
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }
    }
}
