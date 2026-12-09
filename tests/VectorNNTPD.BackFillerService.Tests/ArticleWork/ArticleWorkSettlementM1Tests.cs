using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// M1: channel/generation validity must be re-evaluated after settlement-gate acquisition, not from a stale Boolean.
    /// </summary>
    public sealed class ArticleWorkSettlementM1Tests
    {
        private static ArticleWorkSettlementLogContext EmptyLogContext { get; } = new(null, null, null);

        /// <summary>Current generation: predicate true after gate acquisition; ACK succeeds once.</summary>
        [Fact]
        public async Task Current_generation_predicate_true_after_gate_acks_once()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var evaluations = 0;
            var result = await SettleAsync(
                lease,
                Ack(),
                () =>
                {
                    Interlocked.Increment(ref evaluations);
                    return true;
                });

            Assert.Equal(ArticleWorkSettlementStatus.Settled, result.Status);
            Assert.Equal(1, evaluations);
            Assert.True(Assert.Single(channel.Settlements).Acknowledge);
        }

        /// <summary>Replaced generation: predicate false after gate acquisition → NotAttempted, no claim, no ACK.</summary>
        [Fact]
        public async Task Replaced_generation_predicate_false_is_not_attempted()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await SettleAsync(lease, Ack(), static () => false);

            Assert.Equal(ArticleWorkSettlementStatus.NotAttempted, result.Status);
            Assert.False(lease.IsAttemptClaimed);
            Assert.Empty(channel.Settlements);
        }

        /// <summary>
        /// Primary M1 regression: a second settlement whose predicate would have been true when queued must
        /// re-evaluate after acquiring the gate; generation replacement while waiting yields NotAttempted
        /// with no broker ACK/REJECT and no attempt claim.
        /// </summary>
        /// <remarks>
        /// Against the pre-M1 Boolean API, callers snapshotted <c>true</c> before the gate wait, so this
        /// sequence would ACK the stale channel after replacement. The live predicate fails that path.
        /// </remarks>
        [Fact]
        public async Task Queued_settlement_re_evaluates_predicate_after_gate_when_generation_replaced()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckStarted = NewSource(),
                AckGate = NewSource(),
            };
            var holder = new ArticleWorkSettlementLease(channel, 7, 1);
            var waiting = new ArticleWorkSettlementLease(channel, 8, 1);
            var stillCurrent = true;
            var predicateEvaluations = 0;
            var predicateSawHolderCompleted = 0;

            var holding = SettleAsync(holder, Ack(), static () => true);
            await channel.AckStarted!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var blocked = SettleAsync(
                waiting,
                Ack(),
                () =>
                {
                    Interlocked.Increment(ref predicateEvaluations);
                    if (holding.IsCompleted)
                    {
                        Interlocked.Exchange(ref predicateSawHolderCompleted, 1);
                    }

                    return Volatile.Read(ref stillCurrent);
                });

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => ArticleWorkSettlementLease.SettlementWaiters(channel) >= 1,
                TimeSpan.FromSeconds(2));

            // Generation replaced while the second settlement is queued behind the gate.
            // Pre-M1: a Boolean snapshotted as true before WaitAsync would still settle here.
            Assert.Equal(0, Volatile.Read(ref predicateEvaluations));
            Volatile.Write(ref stillCurrent, false);

            channel.AckGate!.TrySetResult();
            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await holding).Status);

            var waitingResult = await blocked.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkSettlementStatus.NotAttempted, waitingResult.Status);
            Assert.False(waiting.IsAttemptClaimed);
            Assert.Equal(1, Volatile.Read(ref predicateEvaluations));
            Assert.Equal(1, Volatile.Read(ref predicateSawHolderCompleted));
            Assert.Equal(7UL, Assert.Single(channel.Settlements).DeliveryTag);

            // NotAttempted left the lease eligible; a later live-true attempt can still settle once.
            Volatile.Write(ref stillCurrent, true);
            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await SettleAsync(waiting, Ack(), () => Volatile.Read(ref stillCurrent))).Status);
            Assert.Equal(2, channel.Settlements.Count);
            Assert.Equal(new ulong[] { 7, 8 }, channel.Settlements.Select(static s => s.DeliveryTag));
        }

        /// <summary>Predicate is not invoked before gate acquisition when another settlement holds the gate.</summary>
        [Fact]
        public async Task Predicate_is_not_evaluated_while_waiting_for_the_gate()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckStarted = NewSource(),
                AckGate = NewSource(),
            };
            var holder = new ArticleWorkSettlementLease(channel, 7, 1);
            var waiting = new ArticleWorkSettlementLease(channel, 8, 1);
            var evaluations = 0;

            var holding = SettleAsync(holder, Ack(), static () => true);
            await channel.AckStarted!.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var blocked = SettleAsync(
                waiting,
                Ack(),
                () =>
                {
                    Interlocked.Increment(ref evaluations);
                    return true;
                });

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => ArticleWorkSettlementLease.SettlementWaiters(channel) >= 1,
                TimeSpan.FromSeconds(2));
            Assert.Equal(0, Volatile.Read(ref evaluations));

            channel.AckGate!.TrySetResult();
            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await holding).Status);
            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await blocked).Status);
            Assert.Equal(1, Volatile.Read(ref evaluations));
            Assert.Equal(2, channel.Settlements.Count);
        }

        /// <summary>
        /// Predicate exceptions propagate without claiming the lease, without broker RPC, and without Settled.
        /// </summary>
        [Fact]
        public async Task Predicate_throw_propagates_without_claim_or_broker_rpc()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => SettleAsync(lease, Ack(), static () => throw new InvalidOperationException("predicate boom")));

            Assert.Equal("predicate boom", ex.Message);
            Assert.False(lease.IsAttemptClaimed);
            Assert.Empty(channel.Settlements);
        }

        /// <summary>Concurrent callers on one lease still issue at most one broker ACK.</summary>
        [Fact]
        public async Task Concurrent_callers_still_issue_at_most_one_broker_ack()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckStarted = NewSource(),
                AckGate = NewSource(),
            };
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var first = SettleAsync(lease, Ack(), static () => true);
            await channel.AckStarted!.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var second = SettleAsync(lease, Ack(), static () => true);
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => ArticleWorkSettlementLease.SettlementWaiters(channel) >= 1,
                TimeSpan.FromSeconds(2));
            channel.AckGate!.TrySetResult();

            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await first).Status);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await second).Status);
            Assert.Single(channel.Settlements);
        }

        /// <summary>H5 Ambiguous path still logs 5335 and aborts outside the gate after a true post-gate predicate.</summary>
        [Fact]
        public async Task H5_ambiguous_settlement_still_logs_and_aborts_with_live_predicate()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1)
            {
                AckException = new InvalidOperationException("ack boom"),
            };
            var logger = new CollectingLogger<object>();
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            var result = await lease.TrySettleAsync(
                Ack(),
                static () => true,
                new ArticleWorkSettlementLogContext("req", "<m1@example.invalid>", "Giganews"),
                logger,
                CancellationToken.None);

            Assert.Equal(ArticleWorkSettlementStatus.Ambiguous, result.Status);
            Assert.True(result.ChannelRetirementInitiated);
            Assert.Contains(logger.Entries, static e => e.EventId.Id == 5335);
            Assert.True(channel.AbortCount >= 1);
        }

        /// <summary>AlreadySettled still outranks a true live predicate on a second call.</summary>
        [Fact]
        public async Task Already_settled_outranks_live_true_predicate()
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            var lease = new ArticleWorkSettlementLease(channel, 7, 1);
            Assert.Equal(ArticleWorkSettlementStatus.Settled, (await SettleAsync(lease, Ack(), static () => true)).Status);
            Assert.Equal(ArticleWorkSettlementStatus.AlreadySettled, (await SettleAsync(lease, Ack(), static () => true)).Status);
            Assert.Single(channel.Settlements);
        }

        private static ArticleWorkDisposition Ack() =>
            new(Acknowledge: true, Requeue: false, PublishResponse: false);

        private static TaskCompletionSource NewSource() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static Task<ArticleWorkSettlementResult> SettleAsync(
            ArticleWorkSettlementLease lease,
            ArticleWorkDisposition disposition,
            Func<bool> channelStillCurrent) =>
            lease.TrySettleAsync(
                disposition,
                channelStillCurrent,
                EmptyLogContext,
                NullLogger.Instance,
                CancellationToken.None);
    }
}
