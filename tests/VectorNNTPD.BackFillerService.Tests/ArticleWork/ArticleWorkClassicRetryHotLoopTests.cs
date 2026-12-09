using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// BF-REL-02: classic-queue cancel and deterministic reply-publish failures must not hot-loop NNTP work.
    /// </summary>
    public sealed class ArticleWorkClassicRetryHotLoopTests
    {
        /// <summary>
        /// Planner: classic cancel requeues only while <c>allowCancelRequeue</c> is true (shutdown/retire window).
        /// </summary>
        [Fact]
        public void Classic_cancel_requeues_only_while_shutdown_requeue_window_is_open()
        {
            var duringShutdown = ArticleWorkDispositionPlanner.Create(
                ArticleWorkOutcome.Cancelled,
                replyable: true,
                cancellationRequested: true,
                deliveryCount: null,
                redelivered: false,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false,
                allowCancelRequeue: true);

            Assert.False(duringShutdown.Acknowledge);
            Assert.True(duringShutdown.Requeue);
            Assert.False(duringShutdown.PublishResponse);

            var outsideShutdown = ArticleWorkDispositionPlanner.Create(
                ArticleWorkOutcome.Cancelled,
                replyable: true,
                cancellationRequested: true,
                deliveryCount: null,
                redelivered: false,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false,
                allowCancelRequeue: false);

            Assert.False(outsideShutdown.Acknowledge);
            Assert.False(outsideShutdown.Requeue);
            Assert.False(outsideShutdown.PublishResponse);
        }

        /// <summary>
        /// Planner: cancel requested against a terminal outcome follows the same classic shutdown gate.
        /// </summary>
        [Fact]
        public void Classic_cancel_override_does_not_requeue_outside_shutdown_window()
        {
            var disposition = ArticleWorkDispositionPlanner.Create(
                ArticleWorkOutcome.Success,
                replyable: true,
                cancellationRequested: true,
                deliveryCount: null,
                redelivered: false,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false,
                allowCancelRequeue: false);

            Assert.False(disposition.Acknowledge);
            Assert.False(disposition.Requeue);
            Assert.False(disposition.PublishResponse);
        }

        /// <summary>
        /// Quorum cancel still requeues below the delivery limit when the cancel gate is open.
        /// </summary>
        [Fact]
        public void Quorum_cancel_still_requeues_below_delivery_limit_when_cancel_gate_is_open()
        {
            var disposition = ArticleWorkDispositionPlanner.Create(
                ArticleWorkOutcome.Cancelled,
                replyable: true,
                cancellationRequested: true,
                deliveryCount: 2,
                redelivered: true,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: true,
                allowCancelRequeue: true);

            Assert.False(disposition.Acknowledge);
            Assert.True(disposition.Requeue);
            Assert.False(disposition.PublishResponse);
        }

        /// <summary>
        /// Quorum cancel at the delivery limit still discards without requeue.
        /// </summary>
        [Fact]
        public void Quorum_cancel_at_delivery_limit_still_discards()
        {
            var disposition = ArticleWorkDispositionPlanner.Create(
                ArticleWorkOutcome.Cancelled,
                replyable: true,
                cancellationRequested: true,
                deliveryCount: 10,
                redelivered: true,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: true,
                allowCancelRequeue: true);

            Assert.False(disposition.Acknowledge);
            Assert.False(disposition.Requeue);
            Assert.False(disposition.PublishResponse);
        }

        /// <summary>
        /// Pipeline: cancelled work outside the classic shutdown window settles without requeue.
        /// </summary>
        [Fact]
        public async Task Classic_pipeline_cancel_outside_shutdown_does_not_requeue()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var pipeline = new ArticleWorkDeliveryPipeline(
                new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.Success },
                new RecordingArticleWorkResponsePublisher(),
                maxPayloadBytes: 1024,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false);

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();

            var outcome = await pipeline.ProcessAsync(
                ArticleWorkTestDeliveries.Canonical(),
                "Giganews",
                channel,
                static () => true,
                cts.Token,
                allowCancelRequeue: static () => false);

            Assert.Equal(ArticleWorkOutcome.Cancelled, outcome);
            var settlement = Assert.Single(channel.Settlements);
            Assert.False(settlement.Acknowledge);
            Assert.False(settlement.Requeue);
        }

        /// <summary>
        /// Pipeline: cancelled work during the classic shutdown window still requeues.
        /// </summary>
        [Fact]
        public async Task Classic_pipeline_cancel_during_shutdown_still_requeues()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var pipeline = new ArticleWorkDeliveryPipeline(
                new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.Success },
                new RecordingArticleWorkResponsePublisher(),
                maxPayloadBytes: 1024,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false);

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();

            var outcome = await pipeline.ProcessAsync(
                ArticleWorkTestDeliveries.Canonical(),
                "Giganews",
                channel,
                static () => true,
                cts.Token,
                allowCancelRequeue: static () => true);

            Assert.Equal(ArticleWorkOutcome.Cancelled, outcome);
            var settlement = Assert.Single(channel.Settlements);
            Assert.False(settlement.Acknowledge);
            Assert.True(settlement.Requeue);
        }

        /// <summary>
        /// Typed <see cref="ArticleWorkResponseValidationException"/> is terminal without requeue (one handler call).
        /// </summary>
        /// <remarks>
        /// Old behaviour treated validation as a transient publish failure and requeued, which would re-run ARTICLE.
        /// </remarks>
        [Fact]
        public async Task Typed_validation_exception_from_publisher_nacks_without_requeue()
        {
            var publisher = new RecordingArticleWorkResponsePublisher
            {
                CompletesSuccessPublication = true,
                PublishException = new ArticleWorkResponseValidationException(
                    "Success response requires a lowercase dotted DNS fqdn."),
            };
            var handler = SuccessHandler();
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var pipeline = new ArticleWorkDeliveryPipeline(
                handler,
                publisher,
                maxPayloadBytes: 1024,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false);

            var outcome = await pipeline.ProcessAsync(
                ArticleWorkTestDeliveries.Canonical(),
                "Giganews",
                channel,
                static () => true,
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.UnexpectedFailure, outcome);
            Assert.Equal(1, handler.HandleCount);
            var settlement = Assert.Single(channel.Settlements);
            Assert.False(settlement.Acknowledge);
            Assert.False(settlement.Requeue);
        }

        /// <summary>
        /// Ambiguous non-validation publish failures remain retryable on classic topology.
        /// </summary>
        [Fact]
        public async Task Transient_publish_failure_still_requeues_on_classic()
        {
            var publisher = new RecordingArticleWorkResponsePublisher
            {
                CompletesSuccessPublication = true,
                PublishException = new InvalidOperationException("channel closed mid-confirm"),
            };
            var handler = SuccessHandler();
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var pipeline = new ArticleWorkDeliveryPipeline(
                handler,
                publisher,
                maxPayloadBytes: 1024,
                deliveryLimit: 10,
                treatMissingRedeliveryCountAsExhausted: false);

            var outcome = await pipeline.ProcessAsync(
                ArticleWorkTestDeliveries.Canonical(),
                "Giganews",
                channel,
                static () => true,
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.UnexpectedFailure, outcome);
            Assert.Equal(1, handler.HandleCount);
            var settlement = Assert.Single(channel.Settlements);
            Assert.False(settlement.Acknowledge);
            Assert.True(settlement.Requeue);
        }

        /// <summary>
        /// Unroutable Success remains terminal without requeue.
        /// </summary>
        [Fact]
        public async Task Unroutable_reply_remains_terminal_without_requeue()
        {
            var publisher = new RecordingArticleWorkResponsePublisher
            {
                CompletesSuccessPublication = true,
                PublishException = new RabbitMqPublicationUnroutableException(),
            };
            var handler = SuccessHandler();
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var pipeline = new ArticleWorkDeliveryPipeline(handler, publisher, 1024);

            var outcome = await pipeline.ProcessAsync(
                ArticleWorkTestDeliveries.Canonical(),
                "Giganews",
                channel,
                static () => true,
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.UnexpectedFailure, outcome);
            Assert.Equal(1, handler.HandleCount);
            var settlement = Assert.Single(channel.Settlements);
            Assert.False(settlement.Acknowledge);
            Assert.False(settlement.Requeue);
        }

        /// <summary>
        /// Wire protocol validation throws the dedicated exception type.
        /// </summary>
        [Fact]
        public void SerializeV1_throws_dedicated_validation_exception_for_non_terminal_outcome()
        {
            var intent = new ArticleWorkResponseIntent(
                ArticleWorkOutcome.Cancelled,
                Guid.Parse(ArticleWorkTestDeliveries.CanonicalRequestId),
                ArticleWorkTestDeliveries.CanonicalMessageId,
                "Giganews",
                ArticleWorkTestDeliveries.CanonicalCorrelationId,
                ArticleWorkTestDeliveries.CanonicalReplyTo,
                "cancelled");

            Assert.Throws<ArticleWorkResponseValidationException>(
                () => ArticleWorkResponseWireProtocol.SerializeV1(intent));
        }

        private static ControllableArticleWorkHandler SuccessHandler() =>
            new()
            {
                Outcome = ArticleWorkOutcome.Success,
                Fqdn = ArticleWorkTestDeliveries.CanonicalFqdn,
                ListenerPort = ArticleWorkTestDeliveries.CanonicalListenerPort,
                ArticleId = ArticleId.ParseLowerHex(ArticleWorkTestDeliveries.CanonicalArticleIdHex),
            };
    }
}
