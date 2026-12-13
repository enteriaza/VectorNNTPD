using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// Serializes M10 dispose-race tests so ambient profiler/host noise from parallel classes cannot starve gate waits.
    /// </summary>
    [CollectionDefinition(nameof(ArticleWorkResponsePublisherDisposeRaceTests), DisableParallelization = true)]
    public sealed class ArticleWorkResponsePublisherDisposeRaceTestsCollection
    {
    }

    /// <summary>
    /// M10: deterministic admission-and-drain races for <see cref="ArticleWorkResponsePublisher"/> dispose vs publish.
    /// </summary>
    [Collection(nameof(ArticleWorkResponsePublisherDisposeRaceTests))]
    public sealed class ArticleWorkResponsePublisherDisposeRaceTests
    {
        /// <summary>Safety bound for waits that must complete via explicit gates, not timing.</summary>
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Disposal stays incomplete while an admitted publish holds the protected section, then both complete without
        /// <see cref="ObjectDisposedException"/>.
        /// </summary>
        [Fact]
        public async Task Dispose_during_active_publish_waits_for_release()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var confirmGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.PublishChannel.ConfirmBehavior = FakePublishConfirmBehavior.Wait;
            context.PublishChannel.ConfirmGate = confirmGate;
            context.PublishChannel.ConfirmGateIgnoresCancellation = true;
            context.PublishChannel.Enqueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var publish = context.Publisher.PublishAsync(ValidIntent(), CancellationToken.None);
            await context.PublishChannel.Enqueued.Task.WaitAsync(TestTimeout);
            Assert.Equal(1, context.Publisher.AdmittedPublicationCount);

            var disposing = context.Publisher.DisposeAsync().AsTask();
            await WaitUntilDisposeClearedChannelAsync(context.Publisher, disposing, TestTimeout);
            Assert.Equal(1, context.Publisher.AdmittedPublicationCount);

            confirmGate.SetResult();
            // Channel is cleared during dispose before drain; generation/open checks fail after the hold releases.
            await Assert.ThrowsAsync<InvalidOperationException>(() => publish.WaitAsync(TestTimeout));
            await disposing.WaitAsync(TestTimeout);

            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);
            Assert.Equal(0, context.Publisher.AdmittedPublicationCount);
            Assert.Single(context.PublishChannel.Publications);
        }

        /// <summary>
        /// A waiter behind a held gate is admitted before dispose, cannot reach RabbitMQ after stop-admission, and drains.
        /// </summary>
        [Fact]
        public async Task Dispose_with_waiting_publisher_blocks_rabbitmq_entry_and_drains()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var holderGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.PublishChannel.ConfirmBehavior = FakePublishConfirmBehavior.Wait;
            context.PublishChannel.ConfirmGate = holderGate;
            context.PublishChannel.ConfirmGateIgnoresCancellation = true;
            context.PublishChannel.Enqueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var holding = context.Publisher.PublishAsync(ValidIntent(requestSuffix: "1"), CancellationToken.None);
            await context.PublishChannel.Enqueued.Task.WaitAsync(TestTimeout);
            Assert.Single(context.PublishChannel.Publications);

            var waiting = context.Publisher.PublishAsync(ValidIntent(requestSuffix: "2"), CancellationToken.None);
            await WaitUntilAsync(() => context.Publisher.AdmittedPublicationCount == 2, TestTimeout);
            Assert.Single(context.PublishChannel.Publications);

            var disposing = context.Publisher.DisposeAsync().AsTask();
            await WaitUntilDisposeClearedChannelAsync(context.Publisher, disposing, TestTimeout);

            var waitingEx = await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => waiting.WaitAsync(TestTimeout));
            Assert.IsType<OperationCanceledException>(waitingEx);
            Assert.Single(context.PublishChannel.Publications);

            holderGate.SetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(() => holding.WaitAsync(TestTimeout));
            await disposing.WaitAsync(TestTimeout);

            Assert.Equal(0, context.Publisher.AdmittedPublicationCount);
            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);
            Assert.Single(context.PublishChannel.Publications);
        }

        /// <summary>
        /// Cancelling a gate waiter releases admission without blocking disposal.
        /// </summary>
        [Fact]
        public async Task Cancellation_while_waiting_does_not_leak_admission()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var holderGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.PublishChannel.ConfirmBehavior = FakePublishConfirmBehavior.Wait;
            context.PublishChannel.ConfirmGate = holderGate;
            context.PublishChannel.ConfirmGateIgnoresCancellation = true;
            context.PublishChannel.Enqueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var holding = context.Publisher.PublishAsync(ValidIntent(requestSuffix: "1"), CancellationToken.None);
            await context.PublishChannel.Enqueued.Task.WaitAsync(TestTimeout);

            using var waitingCts = new CancellationTokenSource();
            var waiting = context.Publisher.PublishAsync(ValidIntent(requestSuffix: "2"), waitingCts.Token);
            await WaitUntilAsync(() => context.Publisher.AdmittedPublicationCount == 2, TestTimeout);

            await waitingCts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(TestTimeout));
            await WaitUntilAsync(() => context.Publisher.AdmittedPublicationCount == 1, TestTimeout);
            Assert.Single(context.PublishChannel.Publications);

            var disposing = context.Publisher.DisposeAsync().AsTask();
            await WaitUntilDisposeClearedChannelAsync(context.Publisher, disposing, TestTimeout);
            holderGate.SetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(() => holding.WaitAsync(TestTimeout));
            await disposing.WaitAsync(TestTimeout);

            Assert.Equal(0, context.Publisher.AdmittedPublicationCount);
            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);
        }

        /// <summary>
        /// Publish failure while disposal waits remains observable; release and dispose still complete.
        /// </summary>
        [Fact]
        public async Task Publish_exception_during_disposal_preserves_exception_and_drains()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var enterPublish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var failGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.PublishChannel.ConfirmBehavior = FakePublishConfirmBehavior.Wait;
            context.PublishChannel.ConfirmGate = failGate;
            context.PublishChannel.ConfirmGateIgnoresCancellation = true;
            context.PublishChannel.Enqueued = enterPublish;

            var publish = context.Publisher.PublishAsync(ValidIntent(), CancellationToken.None);
            await enterPublish.Task.WaitAsync(TestTimeout);

            var disposing = context.Publisher.DisposeAsync().AsTask();
            await WaitUntilAsync(
                () => context.Publisher.State == ArticleWorkResponsePublisherState.Retiring,
                TestTimeout);
            Assert.False(disposing.IsCompleted);

            failGate.SetException(new InvalidOperationException("publish failed during dispose"));

            var publishEx = await Assert.ThrowsAsync<InvalidOperationException>(() => publish.WaitAsync(TestTimeout));
            Assert.Equal("publish failed during dispose", publishEx.Message);
            await disposing.WaitAsync(TestTimeout);

            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);
            Assert.Equal(0, context.Publisher.AdmittedPublicationCount);
        }

        /// <summary>
        /// Concurrent DisposeAsync callers share one disposal and complete only after the active publish drains.
        /// </summary>
        [Fact]
        public async Task Concurrent_dispose_calls_share_one_disposal()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var confirmGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.PublishChannel.ConfirmBehavior = FakePublishConfirmBehavior.Wait;
            context.PublishChannel.ConfirmGate = confirmGate;
            context.PublishChannel.ConfirmGateIgnoresCancellation = true;
            context.PublishChannel.Enqueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var publish = context.Publisher.PublishAsync(ValidIntent(), CancellationToken.None);
            await context.PublishChannel.Enqueued.Task.WaitAsync(TestTimeout);

            var first = context.Publisher.DisposeAsync().AsTask();
            var second = context.Publisher.DisposeAsync().AsTask();
            var third = context.Publisher.DisposeAsync().AsTask();
            await WaitUntilDisposeClearedChannelAsync(context.Publisher, first, TestTimeout);
            Assert.Equal(1, context.Publisher.AdmittedPublicationCount);
            Assert.False(second.IsCompleted);
            Assert.False(third.IsCompleted);

            confirmGate.SetResult();
            var publishError = await Record.ExceptionAsync(() => publish.WaitAsync(TestTimeout));
            Assert.NotNull(publishError);
            Assert.IsNotType<ObjectDisposedException>(publishError);
            await Task.WhenAll(first, second, third).WaitAsync(TestTimeout);

            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);
            await context.Publisher.DisposeAsync();
            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);
            Assert.True(first.IsCompletedSuccessfully);
            Assert.True(second.IsCompletedSuccessfully);
            Assert.True(third.IsCompletedSuccessfully);
        }

        /// <summary>
        /// A publish that starts after disposal begins is rejected without reaching RabbitMQ.
        /// </summary>
        [Fact]
        public async Task Publish_after_disposal_begins_is_rejected_without_rabbitmq()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var confirmGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            context.PublishChannel.ConfirmBehavior = FakePublishConfirmBehavior.Wait;
            context.PublishChannel.ConfirmGate = confirmGate;
            context.PublishChannel.ConfirmGateIgnoresCancellation = true;
            context.PublishChannel.Enqueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var holding = context.Publisher.PublishAsync(ValidIntent(requestSuffix: "1"), CancellationToken.None);
            await context.PublishChannel.Enqueued.Task.WaitAsync(TestTimeout);
            var publicationsAtHold = context.PublishChannel.Publications.Count;

            var disposing = context.Publisher.DisposeAsync().AsTask();
            await WaitUntilDisposeClearedChannelAsync(context.Publisher, disposing, TestTimeout);

            var rejected = await Assert.ThrowsAsync<InvalidOperationException>(
                () => context.Publisher.PublishAsync(ValidIntent(requestSuffix: "2"), CancellationToken.None));
            Assert.Contains("not accepting publications", rejected.Message, StringComparison.Ordinal);
            Assert.Equal(publicationsAtHold, context.PublishChannel.Publications.Count);

            confirmGate.SetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(() => holding.WaitAsync(TestTimeout));
            await disposing.WaitAsync(TestTimeout);
        }

        /// <summary>
        /// After disposal returns, publish is rejected without entering the RabbitMQ path.
        /// </summary>
        [Fact]
        public async Task Publish_after_disposal_completes_is_rejected_without_rabbitmq()
        {
            await using var context = await DisposeRaceContext.StartAsync(maxConcurrent: 1);
            var channel = context.PublishChannel;
            await context.Publisher.DisposeAsync();
            Assert.Equal(ArticleWorkResponsePublisherState.Stopped, context.Publisher.State);

            var rejected = await Assert.ThrowsAsync<InvalidOperationException>(
                () => context.Publisher.PublishAsync(ValidIntent(), CancellationToken.None));
            Assert.Contains("not accepting publications", rejected.Message, StringComparison.Ordinal);
            Assert.Empty(channel.Publications);
        }

        /// <summary>Builds a valid Article Work response intent for direct publisher calls.</summary>
        /// <param name="requestSuffix">Optional Message-ID / request discriminator.</param>
        /// <returns>Intent accepted by wire validation.</returns>
        private static ArticleWorkResponseIntent ValidIntent(string requestSuffix = "0")
        {
            var requestId = Guid.Parse(
                requestSuffix == "0"
                    ? ArticleWorkTestDeliveries.CanonicalRequestId
                    : $"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeee{requestSuffix[^1]}");
            return new ArticleWorkResponseIntent(
                ArticleWorkOutcome.Success,
                requestId,
                ArticleWorkTestDeliveries.CanonicalMessageId + "-" + requestSuffix,
                "Giganews",
                ArticleWorkTestDeliveries.CanonicalCorrelationId,
                ArticleWorkTestDeliveries.CanonicalReplyTo,
                Error: null,
                ArticleWorkTestDeliveries.CanonicalFqdn,
                ArticleWorkTestDeliveries.CanonicalListenerPort,
                ArticleWorkTestDeliveries.CanonicalArticleIdHex);
        }

        /// <summary>
        /// Polls an observable condition. The short delay is only a scheduler yield under load; the timeout is a safety bound.
        /// </summary>
        /// <param name="condition">Condition that must become true.</param>
        /// <param name="timeout">Safety bound.</param>
        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            using var timeoutCts = new CancellationTokenSource(timeout);
            while (!condition())
            {
                try
                {
                    await Task.Delay(1, timeoutCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    throw new TimeoutException("Condition was not observed before the test safety bound.");
                }
            }
        }

        /// <summary>
        /// Waits until disposal has cleared the publish channel while an admitted publish still holds the drain.
        /// </summary>
        /// <remarks>
        /// <see cref="ArticleWorkResponsePublisher.DisposeAsync"/> sets <see cref="ArticleWorkResponsePublisherState.Retiring"/>
        /// before <c>DisposeChannelAsync</c>. Releasing a confirm-hold gate in that window lets the post-confirm
        /// generation/open check succeed and defeats assertions that expect <see cref="InvalidOperationException"/>.
        /// Channel clear is observable and happens before the admitted-publication drain wait.
        /// </remarks>
        /// <param name="publisher">Publisher under disposal.</param>
        /// <param name="disposing">Shared disposal task that must still be incomplete (drain held).</param>
        /// <param name="timeout">Safety bound.</param>
        private static async Task WaitUntilDisposeClearedChannelAsync(
            ArticleWorkResponsePublisher publisher,
            Task disposing,
            TimeSpan timeout)
        {
            await WaitUntilAsync(
                () => publisher.State == ArticleWorkResponsePublisherState.Retiring
                    && publisher.Channel is null
                    && !disposing.IsCompleted,
                timeout).ConfigureAwait(false);
        }

        /// <summary>Running publisher with a reduced concurrency bound for deterministic gate waiters.</summary>
        private sealed class DisposeRaceContext : IAsyncDisposable
        {
            /// <summary>Binds factory, connections, and publisher.</summary>
            /// <param name="factory">Fake RabbitMQ factory.</param>
            /// <param name="connections">Started connection service.</param>
            /// <param name="publisher">Publisher under test.</param>
            private DisposeRaceContext(
                FakeBackFillerRabbitMqConnectionFactory factory,
                RabbitMqService connections,
                ArticleWorkResponsePublisher publisher)
            {
                Factory = factory;
                Connections = connections;
                Publisher = publisher;
            }

            /// <summary>Fake factory.</summary>
            public FakeBackFillerRabbitMqConnectionFactory Factory { get; }

            /// <summary>Connection service.</summary>
            public RabbitMqService Connections { get; }

            /// <summary>Publisher under test.</summary>
            public ArticleWorkResponsePublisher Publisher { get; }

            /// <summary>
            /// Fake publish channel captured at start (remains usable after the publisher clears <see cref="ArticleWorkResponsePublisher.Channel"/>).
            /// </summary>
            internal FakeBackFillerRabbitMqPublishChannel PublishChannel { get; private set; } = null!;

            /// <summary>
            /// Starts a publisher with <paramref name="maxConcurrent"/> confirmed-publication slots.
            /// </summary>
            /// <param name="maxConcurrent">Semaphore depth (use 1 to force waiters).</param>
            /// <returns>Disposable test context.</returns>
            internal static async Task<DisposeRaceContext> StartAsync(int maxConcurrent)
            {
                var factory = new FakeBackFillerRabbitMqConnectionFactory();
                var connections = RabbitMqServiceTests.CreateService(factory);
                await connections.StartAsync(CancellationToken.None);
                factory.LastConnection!.DefaultPublishConfirmBehavior = FakePublishConfirmBehavior.Confirm;
                var publisher = new ArticleWorkResponsePublisher(
                    connections,
                    RabbitMqServiceTests.CreateFastRuntime(),
                    NullLogger<ArticleWorkResponsePublisher>.Instance,
                    maxConcurrent);
                await publisher.StartAsync(CancellationToken.None);
                Assert.Equal(ArticleWorkResponsePublisherState.Running, publisher.State);
                Assert.Equal(maxConcurrent, publisher.MaxConcurrentPublications);
                var context = new DisposeRaceContext(factory, connections, publisher)
                {
                    PublishChannel = Assert.IsType<FakeBackFillerRabbitMqPublishChannel>(publisher.Channel),
                };
                return context;
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                // Unblock any hold that ignored cancellation so admission drain can finish on teardown.
                _ = PublishChannel.ConfirmGate?.TrySetResult();
                await Publisher.DisposeAsync().AsTask().WaitAsync(TestTimeout);
                await Connections.DisposeAsync();
            }
        }
    }
}
