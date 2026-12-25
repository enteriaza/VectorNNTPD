using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.RabbitMq
{
    /// <summary>
    /// Live producer reply-queue lifecycle. NumberingService does not own these queues.
    /// </summary>
    [Collection("NumberingLive")]
    public sealed class NumberingReplyQueueLifecycleTests
    {
        /// <summary>
        /// An exclusive classic reply queue exists while the producer holds it and is gone after dispose.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ExclusiveReplyQueue_IsRemovedOnProducerDispose()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints()
                ?? throw new InvalidOperationException(NumberingLiveEnvironment.SkipReason);
            var queue = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
            var name = queue.ReplyKey;
            try
            {
                Assert.StartsWith(NumberingProducerReplyQueue.NamePrefix, name);
                Assert.True(await NumberingProducerReplyQueue.ExistsAsync(endpoints, name));
            }
            finally
            {
                await queue.DisposeAsync();
            }

            Assert.False(await NumberingProducerReplyQueue.ExistsAsync(endpoints, name));
        }

        /// <summary>
        /// Closing the declaring connection removes the exclusive reply queue, matching unexpected process termination.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ExclusiveReplyQueue_IsRemovedWhenDeclaringConnectionCloses()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints()
                ?? throw new InvalidOperationException(NumberingLiveEnvironment.SkipReason);
            var queue = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
            var name = queue.ReplyKey;
            Assert.True(await NumberingProducerReplyQueue.ExistsAsync(endpoints, name));

            await queue.CloseDeclaringConnectionAsync();

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            var exists = true;
            while (exists && DateTime.UtcNow < deadline)
            {
                exists = await NumberingProducerReplyQueue.ExistsAsync(endpoints, name);
                if (exists)
                {
                    await Task.Delay(50);
                }
            }

            Assert.False(exists);
        }

        /// <summary>
        /// Two live producers keep distinct reply queues. Disposing one leaves the other intact.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task TwoProducers_DisposeDoesNotDeleteTheOtherQueue()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints()
                ?? throw new InvalidOperationException(NumberingLiveEnvironment.SkipReason);
            var first = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
            var second = await NumberingProducerReplyQueue.DeclareAsync(endpoints);
            try
            {
                Assert.NotEqual(first.ReplyKey, second.ReplyKey);
                Assert.True(await NumberingProducerReplyQueue.ExistsAsync(endpoints, first.ReplyKey));
                Assert.True(await NumberingProducerReplyQueue.ExistsAsync(endpoints, second.ReplyKey));

                await first.DisposeAsync();
                Assert.False(await NumberingProducerReplyQueue.ExistsAsync(endpoints, first.ReplyKey));
                Assert.True(await NumberingProducerReplyQueue.ExistsAsync(endpoints, second.ReplyKey));
            }
            finally
            {
                await second.DisposeAsync();
            }

            Assert.False(await NumberingProducerReplyQueue.ExistsAsync(endpoints, second.ReplyKey));
        }

        /// <summary>
        /// Live numbering fixture start and dispose leave no producer reply queue behind.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task LiveFixture_RemovesReplyQueueAfterRuntimeStop()
        {
            var fixture = await LiveNumberingFixture.StartAsync();
            var name = fixture.ReplyKey;
            try
            {
                Assert.True(await NumberingProducerReplyQueue.ExistsAsync(fixture.Endpoints, name));
            }
            finally
            {
                await fixture.DisposeAsync();
            }

            Assert.False(await NumberingProducerReplyQueue.ExistsAsync(fixture.Endpoints, name));
        }
    }
}
