using Microsoft.Extensions.Logging;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// H5: structured settlement results, diagnostics, and channel retirement on unconfirmed ACK/REJECT.
    /// </summary>
    public sealed class ArticleWorkSettlementH5Tests
    {
        /// <summary>ACK success is Settled with exactly one broker ACK.</summary>
        [Fact]
        public async Task Ack_success_is_settled_once()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var logger = new CollectingLogger<object>();
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false),
                logger);

            Assert.Equal(ArticleWorkSettlementStatus.Settled, result.Status);
            Assert.False(result.ChannelRetirementInitiated);
            Assert.True(Assert.Single(channel.Settlements).Acknowledge);
            Assert.DoesNotContain(logger.Entries, static e => e.EventId.Id == 5335);
        }

        /// <summary>REJECT success is Settled with exactly one broker REJECT.</summary>
        [Fact]
        public async Task Reject_success_is_settled_once()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var lease = new ArticleWorkSettlementLease(channel, 9, 1);
            var result = await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: false, Requeue: true, PublishResponse: false));

            Assert.Equal(ArticleWorkSettlementStatus.Settled, result.Status);
            Assert.False(Assert.Single(channel.Settlements).Acknowledge);
            Assert.True(channel.Settlements[0].Requeue);
        }

        /// <summary>ACK throw while channel remains open is Ambiguous, logged, and retires the channel.</summary>
        [Fact]
        public async Task Ack_throw_while_open_is_ambiguous_logged_and_retires_channel()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckException = new InvalidOperationException("ack boom"),
            };
            var logger = new CollectingLogger<object>();
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false),
                logger,
                requestId: "11111111-1111-1111-1111-111111111111",
                messageId: "<h5@example.invalid>",
                backbone: "Giganews");

            Assert.Equal(ArticleWorkSettlementStatus.Ambiguous, result.Status);
            Assert.True(result.ChannelRetirementInitiated);
            Assert.True(channel.AbortCount >= 1);
            Assert.Empty(channel.Settlements);
            var entry = Assert.Single(
                logger.Entries,
                static e => e.EventId.Id == 5335 && e.Message.StartsWith("Article Work", StringComparison.Ordinal));
            Assert.Contains("Ambiguous", entry.Message, StringComparison.Ordinal);
            Assert.Contains("ACK", entry.Message, StringComparison.Ordinal);
            Assert.Contains("11111111-1111-1111-1111-111111111111", entry.Message, StringComparison.Ordinal);
            Assert.Contains("<h5@example.invalid>", entry.Message, StringComparison.Ordinal);
            Assert.Contains("Giganews", entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("password", entry.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>REJECT throw while open retires the channel and is not Settled.</summary>
        [Fact]
        public async Task Reject_throw_while_open_is_not_settled_and_retires_channel()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                NackException = new InvalidOperationException("reject boom"),
            };
            var logger = new CollectingLogger<object>();
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: false, Requeue: false, PublishResponse: false),
                logger);

            // InvalidOperationException without a definite "not open" marker is Ambiguous.
            Assert.Equal(ArticleWorkSettlementStatus.Ambiguous, result.Status);
            Assert.True(result.ChannelRetirementInitiated);
            Assert.True(channel.AbortCount >= 1);
            Assert.Contains(logger.Entries, static e => e.EventId.Id == 5335);
        }

        /// <summary>ObjectDisposedException during ACK is Failed (definite non-delivery) and retires the channel.</summary>
        [Fact]
        public async Task Ack_object_disposed_is_failed_and_retires_channel()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckException = new ObjectDisposedException("channel"),
            };
            var logger = new CollectingLogger<object>();
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false),
                logger);

            Assert.Equal(ArticleWorkSettlementStatus.Failed, result.Status);
            Assert.True(result.ChannelRetirementInitiated);
            Assert.Contains(logger.Entries, static e => e.EventId.Id == 5335);
        }

        /// <summary>ACK throw after the fake records broker-op entry is Ambiguous; no retry.</summary>
        [Fact]
        public async Task Ack_throw_after_broker_op_started_is_ambiguous_without_retry()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckStarted = NewSource(),
                AckGate = NewSource(),
            };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var disposition = new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false);
            var settle = SettleAsync(lease, disposition);
            await channel.AckStarted!.Task.WaitAsync(TimeSpan.FromSeconds(2));
            channel.AckException = new InvalidOperationException("late ack boom");
            channel.AckGate!.TrySetResult();

            var result = await settle;
            Assert.Equal(ArticleWorkSettlementStatus.Ambiguous, result.Status);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await SettleAsync(lease, disposition)).Status);
            Assert.Empty(channel.Settlements);
        }

        /// <summary>REJECT throw after broker-op entry is Ambiguous; no retry.</summary>
        [Fact]
        public async Task Reject_throw_after_broker_op_started_is_ambiguous_without_retry()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                NackEntered = NewSource(),
                NackGate = NewSource(),
            };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var disposition = new ArticleWorkDisposition(Acknowledge: false, Requeue: true, PublishResponse: false);
            var settle = SettleAsync(lease, disposition);
            await channel.NackEntered!.Task.WaitAsync(TimeSpan.FromSeconds(2));
            channel.NackException = new InvalidOperationException("late reject boom");
            channel.NackGate!.TrySetResult();

            var result = await settle;
            Assert.Equal(ArticleWorkSettlementStatus.Ambiguous, result.Status);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await SettleAsync(lease, disposition)).Status);
        }

        /// <summary>Two concurrent callers issue exactly one broker settlement attempt.</summary>
        [Fact]
        public async Task Concurrent_callers_issue_exactly_one_broker_settlement()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckStarted = NewSource(),
                AckGate = NewSource(),
            };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var disposition = new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false);
            var first = SettleAsync(lease, disposition);
            await channel.AckStarted!.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var second = SettleAsync(lease, disposition);
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => ArticleWorkSettlementLease.SettlementWaiters(channel) >= 1,
                TimeSpan.FromSeconds(2));
            channel.AckGate!.TrySetResult();

            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await first).Status);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await second).Status);
            Assert.Single(channel.Settlements);
        }

        /// <summary>Second caller after confirmed settlement does not call the broker again.</summary>
        [Fact]
        public async Task Second_caller_after_confirmed_settlement_is_already_settled()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var disposition = new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false);
            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await SettleAsync(lease, disposition)).Status);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await SettleAsync(lease, disposition)).Status);
            Assert.Single(channel.Settlements);
        }

        /// <summary>Closed channel before settlement is NotAttempted without claiming the lease.</summary>
        [Fact]
        public async Task Closed_channel_before_settlement_is_not_attempted()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1) { IsOpen = false };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false));

            Assert.Equal(ArticleWorkSettlementStatus.NotAttempted, result.Status);
            Assert.False(lease.IsAttemptClaimed);
            Assert.Equal(0, channel.AbortCount);
        }

        /// <summary>
        /// External abort during a gated ACK fails the RPC as Ambiguous without deadlock or a second broker ACK.
        /// </summary>
        [Fact]
        public async Task External_abort_during_gated_ack_is_ambiguous_without_deadlock()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckStarted = NewSource(),
                AckGate = NewSource(),
            };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var settle = SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false));
            await channel.AckStarted!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            channel.Abort("H5 race abort");
            var result = await settle.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkSettlementStatus.Ambiguous, result.Status);
            Assert.True(result.ChannelRetirementInitiated);
            Assert.True(channel.AbortCount >= 2);
            Assert.Empty(channel.Settlements);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false))).Status);
        }

        /// <summary>
        /// Concurrent Abort calls during Failed settlement do not throw and do not issue a broker ACK.
        /// </summary>
        [Fact]
        public async Task Concurrent_abort_during_failed_settlement_does_not_duplicate_broker_ack()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckException = new ObjectDisposedException("channel"),
            };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var settle = SettleAsync(
                lease,
                new ArticleWorkDisposition(Acknowledge: true, Requeue: false, PublishResponse: false));
            channel.Abort("external retire");
            var result = await settle;

            Assert.Equal(ArticleWorkSettlementStatus.Failed, result.Status);
            Assert.True(channel.AbortCount >= 1);
            Assert.Empty(channel.Settlements);
        }

        /// <summary>Pipeline ACK failure after confirm aborts the channel and emits event 5335.</summary>
        [Fact]
        public async Task Pipeline_confirm_then_ack_failure_retires_channel_and_logs()
        {
            await using var harness = await BackFillerPipelineHarness.StartAsync();
            harness.EnqueueArticle(ArticleWorkTestArticles.Valid());
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckException = new InvalidOperationException("ack failed"),
            };
            var logger = new CollectingLogger<object>();
            var pipeline = new ArticleWorkDeliveryPipeline(
                harness.Handler,
                harness.Publisher,
                1024,
                logger: logger);

            var outcome = await pipeline.ProcessAsync(
                ArticleWorkTestDeliveries.Canonical(),
                "Giganews",
                channel,
                static () => true,
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.Success, outcome);
            Assert.Empty(channel.Settlements);
            Assert.True(channel.AbortCount >= 1);
            Assert.Contains(logger.Entries, static e => e.EventId.Id == 5335);
            Assert.DoesNotContain(
                logger.Messages,
                static message => message.Contains("password", StringComparison.OrdinalIgnoreCase));
        }

        private static TaskCompletionSource NewSource() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static Task<ArticleWorkSettlementResult> SettleAsync(
            ArticleWorkSettlementLease lease,
            ArticleWorkDisposition disposition,
            ILogger? logger = null,
            bool channelStillCurrent = true,
            string? requestId = null,
            string? messageId = null,
            string? backbone = null) =>
            lease.TrySettleAsync(
                disposition,
                () => channelStillCurrent,
                new ArticleWorkSettlementLogContext(requestId, messageId, backbone),
                logger ?? new CollectingLogger<object>(),
                CancellationToken.None);
    }
}
