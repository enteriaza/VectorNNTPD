using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.Retention
{
    /// <summary>
    /// M5: client availability window starts after confirmed reply publication;
    /// publication-pending budget covers confirm wait without indefinite retention.
    /// </summary>
    public sealed class ArticleRetentionAvailabilityM5Tests
    {
        private static readonly DateTimeOffset Start = new(2026, 12, 9, 14, 0, 0, TimeSpan.Zero);

        private static readonly TimeSpan Availability = TimeSpan.FromSeconds(10);

        private static readonly TimeSpan ConfirmBudget = TimeSpan.FromSeconds(10);

        private static readonly TimeSpan Pending = Availability + ConfirmBudget;

        /// <summary>Inserted but not activated: still claimable through the pending budget.</summary>
        [Fact]
        public async Task Inserted_without_activation_survives_past_availability_ttl_until_pending()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<pending@example.test>");

            time.Advance(Availability);
            using (ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData))
            {
            }

            time.Advance(ConfirmBudget - TimeSpan.FromTicks(1));
            using (ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData))
            {
            }

            time.Advance(TimeSpan.FromTicks(1));
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>Activation starts the availability window; entry expires Availability after confirm.</summary>
        [Fact]
        public async Task Activation_starts_availability_window_from_confirmation()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<activate@example.test>");

            time.Advance(ConfirmBudget - TimeSpan.FromSeconds(1));
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));

            time.Advance(Availability - TimeSpan.FromTicks(1));
            using (ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData))
            {
            }

            time.Advance(TimeSpan.FromTicks(1));
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>Failed publication path: cancel RequestId; pending deadline still expires the entry.</summary>
        [Fact]
        public async Task Cancel_after_failed_publication_does_not_retain_indefinitely()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<failpub@example.test>");
            Assert.True(authority.TryCancelPendingRequest(prepared.RequestId));

            time.Advance(Pending);
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
            Assert.Equal(0, authority.RetainedCount);
        }

        /// <summary>Duplicate activation is idempotent and does not slide the deadline.</summary>
        [Fact]
        public async Task Duplicate_activation_does_not_reset_availability_deadline()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<dup@example.test>");

            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));
            time.Advance(Availability / 2);
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));

            time.Advance(Availability / 2);
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>Repeated claims do not extend TTL after activation.</summary>
        [Fact]
        public async Task Repeated_fetches_do_not_extend_availability_window()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<fetch@example.test>");
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));

            for (var i = 0; i < 5; i++)
            {
                time.Advance(TimeSpan.FromSeconds(1));
                using var claim = ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData);
            }

            time.Advance(Availability - TimeSpan.FromSeconds(5));
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>Expiry racing a new fetch: claim at exact deadline is NotFound.</summary>
        [Fact]
        public async Task Fetch_at_exact_availability_deadline_is_not_found()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<race@example.test>");
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));
            time.Advance(Availability);
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>In-flight claim keeps bytes after expiry; second claim fails.</summary>
        [Fact]
        public async Task Expiry_during_in_flight_fetch_keeps_claim_bytes_and_rejects_second_claim()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<inflight@example.test>");
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));

            using (var claim = ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData))
            {
                time.Advance(Availability);
                Assert.True(claim.ArticleBytes.Span.SequenceEqual(prepared.ArtData.AsSpan()));
                ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
            }

            Assert.Equal(0, authority.RetainedCount);
        }

        /// <summary>Concurrent claims: second is InDelivery while first holds.</summary>
        [Fact]
        public async Task Concurrent_fetch_while_claimed_is_in_delivery()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<concurrent@example.test>");
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));

            using var first = ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData);
            var second = authority.TryClaimForDelivery(System.Text.Encoding.ASCII.GetBytes(prepared.MessageId));
            Assert.Equal(ArticleDeliveryClaimKind.InDelivery, second.Kind);
        }

        /// <summary>Activation after pending expiry fails; entry is gone.</summary>
        [Fact]
        public async Task Activation_after_pending_expiry_fails()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<late@example.test>");
            time.Advance(Pending);
            Assert.False(authority.TryActivateClientAvailability(prepared.RequestId));
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>Unknown RequestId activation returns false.</summary>
        [Fact]
        public async Task Activation_unknown_request_id_returns_false()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            _ = RetentionTestArticles.RetainPrepared(authority, "<known@example.test>");
            Assert.False(authority.TryActivateClientAvailability(Guid.NewGuid()));
        }

        /// <summary>Factory pending budget equals RetentionTtl + PublishConfirmTimeout (relational).</summary>
        [Theory]
        [InlineData(10, 10, 20)]
        [InlineData(1, 10, 11)]
        [InlineData(60, 30, 90)]
        [InlineData(10, 1, 11)]
        public void Factory_publication_pending_budget_is_ttl_plus_confirm(
            int ttlSeconds,
            int confirmSeconds,
            int expectedPendingSeconds)
        {
            var retention = new BackFillerArticleRetentionOptions { RetentionTtlSeconds = ttlSeconds };
            var built = BackFillerRuntimeOptionsFactory.CreateArticleRetention(retention, confirmSeconds);
            Assert.Equal(TimeSpan.FromSeconds(ttlSeconds), built.RetentionTtl);
            Assert.Equal(TimeSpan.FromSeconds(expectedPendingSeconds), built.PublicationPendingBudget);
        }

        /// <summary>Authority rejects PublicationPendingBudget shorter than RetentionTtl.</summary>
        [Fact]
        public void Authority_rejects_pending_budget_shorter_than_availability_ttl()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                new ArticleRetentionAuthority(
                    new BackFillerArticleRetentionRuntimeOptions(
                        1024 * 1024,
                        TimeSpan.FromSeconds(10),
                        TimeSpan.FromSeconds(1),
                        16,
                        PublicationPendingBudget: TimeSpan.FromSeconds(9)),
                    "backfiller.test",
                    1190,
                    new ManualTimeProvider(Start),
                    NullLogger.Instance));
        }

        /// <summary>
        /// Pipeline confirmed Success activates availability; entry survives confirm budget then gets full window.
        /// </summary>
        [Fact]
        public async Task Pipeline_confirmed_success_activates_availability_window()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.Create("<pipeline@example.test>");
            var publisher = new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true };
            var handler = new RetainThenSuccessHandler(authority, prepared);
            var pipeline = new ArticleWorkDeliveryPipeline(
                handler,
                publisher,
                1024,
                retention: authority);

            var channel = new FakeBackFillerRabbitMqChannel(1);
            var delivery = CreateDelivery(prepared);
            var outcome = await pipeline.ProcessAsync(
                delivery,
                "Giganews",
                channel,
                static () => true,
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.Success, outcome);
            Assert.Single(publisher.Published);
            // Confirm was instantaneous; activation stamped Availability from cycle start.
            Assert.True(authority.TryActivateClientAvailability(prepared.RequestId));

            time.Advance(Availability - TimeSpan.FromTicks(1));
            using (ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData))
            {
            }

            time.Advance(TimeSpan.FromTicks(1));
            ArticleRetentionAuthorityTests.AssertNotFound(authority, prepared.MessageId);
        }

        /// <summary>Pipeline Success publish failure cancels RequestId capability.</summary>
        [Fact]
        public async Task Pipeline_success_publish_failure_cancels_request_id()
        {
            var time = new ManualTimeProvider(Start);
            await using var authority = Create(time);
            var prepared = RetentionTestArticles.Create("<pubfail@example.test>");
            var publisher = new RecordingArticleWorkResponsePublisher
            {
                CompletesSuccessPublication = true,
                PublishException = new InvalidOperationException("confirm-timeout"),
            };
            var handler = new RetainThenSuccessHandler(authority, prepared);
            var pipeline = new ArticleWorkDeliveryPipeline(handler, publisher, 1024, retention: authority);

            var channel = new FakeBackFillerRabbitMqChannel(1);
            _ = await pipeline.ProcessAsync(
                CreateDelivery(prepared),
                "Giganews",
                channel,
                static () => true,
                CancellationToken.None);

            Assert.False(authority.TryCancelPendingRequest(prepared.RequestId));
        }

        private static ArticleRetentionAuthority Create(ManualTimeProvider time) =>
            ArticleRetentionAuthorityTests.Create(
                time,
                maxBytes: 1024 * 1024,
                ttl: Availability,
                publicationPendingBudget: Pending);

        private static RabbitMqManualAckDelivery CreateDelivery(RetentionTestArticles.PreparedCanonical prepared)
        {
            var json =
                "{\"version\":1,\"requestId\":\""
                + prepared.RequestId.ToString("D")
                + "\",\"messageId\":\""
                + prepared.MessageId
                + "\",\"backbone\":\"Giganews\"}";
            return ArticleWorkTestDeliveries.Create(
                json,
                requestIdHeader: prepared.RequestId.ToString("D"));
        }

        private sealed class RetainThenSuccessHandler(
            IArticleRetentionAuthority retention,
            RetentionTestArticles.PreparedCanonical prepared) : IArticleWorkHandler
        {
            public ValueTask<ArticleWorkHandlerResult> HandleAsync(ArticleWorkItem item, CancellationToken cancellationToken)
            {
                var retained = retention.RetainCanonical(
                    prepared.MessageId,
                    prepared.RequestId,
                    prepared.Record,
                    prepared.SelectedDateHeaderName);
                Assert.True(retained.IsAvailable);
                return ValueTask.FromResult(
                    new ArticleWorkHandlerResult(
                        ArticleWorkOutcome.Success,
                        null,
                        Fqdn: retained.Fqdn,
                        ListenerPort: retained.ListenerPort,
                        ArticleId: prepared.Record.ArtId));
            }
        }
    }
}
