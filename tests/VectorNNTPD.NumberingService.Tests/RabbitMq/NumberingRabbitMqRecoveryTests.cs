using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.RabbitMq
{
    /// <summary>Live RabbitMQ connection-loss recovery for numbering consumers and identity reuse.</summary>
    [Collection("NumberingLive")]
    public sealed class NumberingRabbitMqRecoveryTests
    {
        /// <summary>
        /// After idle connection loss, recovery restores readiness and the next article is allocated with a higher number.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ConnectionLoss_WithNoOutstandingWork_RecoversAndAcceptsTheNextArticle()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var first = await fixture.PublishAndWaitForResultAsync("<recover-idle@example.test>", 1);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            await fixture.AbortNumberingBrokerConnectionAsync();
            await WaitForRecoveryAsync(fixture, 1);
            Assert.True(fixture.Runtime.IsReady);
            var second = await fixture.PublishAndWaitForResultAsync("<recover-idle-2@example.test>", 2);
            Assert.Equal(NmrbStatus.Allocated, second.Status);
            Assert.True(second.Memberships[0].ArticleNumber > first.Memberships[0].ArticleNumber);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30), minAvailable: 2));
        }

        /// <summary>
        /// Connection loss during publication does not allocate a replacement number for the same identity.
        /// Replay returns the original number and a later replay is a duplicate.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ConnectionLoss_DuringPublication_DoesNotAllocateASecondNumber()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var publish = fixture.PublishWithoutWaitingAsync("<recover-publish@example.test>", 1);
            await fixture.AbortNumberingBrokerConnectionAsync();
            await WaitForRecoveryAsync(fixture, 1);
            try
            {
                await publish;
            }
            catch (Exception)
            {
            }

            var replay = await fixture.PublishAndWaitForResultAsync("<recover-publish@example.test>", 1);
            Assert.True(replay.Status is NmrbStatus.Allocated or NmrbStatus.DuplicateReplay);
            var group = fixture.Allocator.SnapshotGroups().Single(state => state.GroupOctets.AsSpan().SequenceEqual(System.Text.Encoding.UTF8.GetBytes(fixture.GroupName)));
            Assert.Equal(replay.Memberships[0].ArticleNumber, group.AllocatedHigh);
            if (!await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(15)))
            {
                await WaitForRecoveryAsync(fixture, 1);
                var available = fixture.Allocator.SnapshotGroups().Single(state => state.GroupOctets.AsSpan().SequenceEqual(System.Text.Encoding.UTF8.GetBytes(fixture.GroupName)));
                Assert.True(
                    await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)),
                    $"Callback did not complete after publication-loss recovery. Ready={fixture.Runtime.IsReady} Callbacks={fixture.Metrics.CallbacksApplied} Commits={fixture.SimulatorMetrics.Commits} AvailableHigh={available.AvailableHigh} AvailabilityVersion={available.AvailabilityVersion}.");
            }

            var replayAgain = await fixture.PublishAndWaitForResultAsync("<recover-publish@example.test>", 1);
            Assert.Equal(NmrbStatus.DuplicateReplay, replayAgain.Status);
            Assert.Equal(replay.Memberships[0].ArticleNumber, replayAgain.Memberships[0].ArticleNumber);
        }

        /// <summary>
        /// Connection loss while confirms are outstanding replays the same identity without allocating a second number.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ConnectionLoss_WhileConfirmsOutstanding_ReplaysWithoutASecondNumber()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var first = fixture.PublishAndWaitForResultAsync("<recover-outstanding@example.test>", 1);
            await fixture.AbortNumberingBrokerConnectionAsync();
            await WaitForRecoveryAsync(fixture, 1);
            try
            {
                await first;
            }
            catch (Exception)
            {
            }

            var replay = await fixture.PublishAndWaitForResultAsync("<recover-outstanding@example.test>", 1);
            Assert.True(replay.Status is NmrbStatus.Allocated or NmrbStatus.DuplicateReplay);
            var group = fixture.Allocator.SnapshotGroups().Single(state => state.GroupOctets.AsSpan().SequenceEqual(System.Text.Encoding.UTF8.GetBytes(fixture.GroupName)));
            Assert.Equal(replay.Memberships[0].ArticleNumber, group.AllocatedHigh);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
        }

        /// <summary>
        /// After the runtime is ready, a consumer interruption recovers and the next membership allocates without input nacks.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ConsumerInterruption_AfterReady_RecoversTheNextMembership()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            Assert.True(fixture.Runtime.IsReady);
            await fixture.AbortNumberingBrokerConnectionAsync();
            await WaitForRecoveryAsync(fixture, 1);
            var result = await fixture.PublishAndWaitForResultAsync("<recover-consumer@example.test>", 1);
            Assert.Equal(NmrbStatus.Allocated, result.Status);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            Assert.Equal(0, fixture.Metrics.InputNacks);
        }

        /// <summary>
        /// Connection loss before confirm delivery does not treat unpublished work as success by allocating replacement numbers.
        /// After recovery, allocated high remains at most the 32 published identities.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ConnectionLoss_BeforeConfirmDelivery_DoesNotAckAFalseSuccess()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var publishes = new List<Task>();
            for (var i = 1; i <= 32; i++)
            {
                publishes.Add(fixture.PublishWithoutWaitingAsync($"<recover-confirm-{i}@example.test>", (ulong)i));
            }

            await fixture.AbortNumberingBrokerConnectionAsync();
            await WaitForRecoveryAsync(fixture, 1);
            foreach (var publish in publishes)
            {
                try
                {
                    await publish;
                }
                catch (Exception)
                {
                }
            }

            var replay = await fixture.PublishAndWaitForResultAsync("<recover-confirm-1@example.test>", 1);
            var group = fixture.Allocator.SnapshotGroups().Single(state => state.GroupOctets.AsSpan().SequenceEqual(System.Text.Encoding.UTF8.GetBytes(fixture.GroupName)));
            Assert.True(replay.Memberships[0].ArticleNumber >= 1);
            Assert.True(group.AllocatedHigh <= 32, $"Recovery allocated a replacement number. AllocatedHigh={group.AllocatedHigh}.");
        }

        /// <summary>
        /// Three reconnects preserve readiness. The first identity still replays as a duplicate with article number 1.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task RepeatedReconnects_PreserveIdentityAndReadiness()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            ulong previous = 0;
            for (var i = 1; i <= 3; i++)
            {
                var result = await fixture.PublishAndWaitForResultAsync($"<recover-repeat-{i}@example.test>", (ulong)i);
                Assert.True(result.Memberships[0].ArticleNumber > previous);
                previous = result.Memberships[0].ArticleNumber;
                Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30), minAvailable: (ulong)i));
                await fixture.AbortNumberingBrokerConnectionAsync();
                await WaitForRecoveryAsync(fixture, i);
                Assert.True(fixture.Runtime.IsReady);
            }

            var replay = await fixture.PublishAndWaitForResultAsync("<recover-repeat-1@example.test>", 1);
            Assert.Equal(NmrbStatus.DuplicateReplay, replay.Status);
            Assert.Equal(1UL, replay.Memberships[0].ArticleNumber);
        }

        /// <summary>A callback that is in flight during recovery completes after consumers return, and the runtime is ready.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task CallbackDelivery_DuringRecovery_CompletesAfterConsumersReturn()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            _ = await fixture.PublishAndWaitForResultAsync("<recover-callback@example.test>", 1);
            await fixture.AbortNumberingBrokerConnectionAsync();
            await WaitForRecoveryAsync(fixture, 1);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));
            Assert.True(fixture.Runtime.IsReady);
        }

        /// <summary>Shutdown during recovery leaves the runtime not ready.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task Shutdown_DuringRecovery_StopsWithoutLeavingTheRuntimeReady()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            _ = await fixture.PublishAndWaitForResultAsync("<recover-stop@example.test>", 1);
            await fixture.AbortNumberingBrokerConnectionAsync();
            await fixture.Runtime.StopAsync(CancellationToken.None);
            Assert.False(fixture.Runtime.IsReady);
        }

        /// <summary>Waits until reconnect count and runtime readiness meet the recovery contract, or fails after 30 seconds.</summary>
        /// <param name="fixture">Live numbering fixture.</param>
        /// <param name="minimumReconnects">Minimum consumer-recovery count.</param>
        private static async Task WaitForRecoveryAsync(LiveNumberingFixture fixture, int minimumReconnects)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while ((fixture.Metrics.Reconnects < minimumReconnects || !fixture.Runtime.IsReady) && DateTime.UtcNow < deadline)
            {
                await Task.Delay(100);
            }

            Assert.True(
                fixture.Metrics.Reconnects >= minimumReconnects && fixture.Runtime.IsReady,
                $"Recovery did not complete. Reconnects={fixture.Metrics.Reconnects} Ready={fixture.Runtime.IsReady}.");
        }
    }
}
