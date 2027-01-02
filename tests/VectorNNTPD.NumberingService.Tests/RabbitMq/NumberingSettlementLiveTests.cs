using RabbitMQ.Client;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.RabbitMq
{
    /// <summary>
    /// Live RabbitMQ settlement paths and the counters that distinguish ACK, NACK, reject, and requeue.
    /// Serialized with other live numbering tests because they share RabbitMQ topology.
    /// </summary>
    [Collection("NumberingLive")]
    public sealed class NumberingSettlementLiveTests
    {
        /// <summary>A successful article path ACKs input and callback deliveries and records no NACK or reject.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task SuccessfulSettlement_AcksInputAndCallbackWithoutNackOrReject()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var result = await fixture.PublishAndWaitForResultAsync("<settle-ack@example.test>", 1);
            Assert.Equal(NmrbStatus.Allocated, result.Status);
            Assert.True(await fixture.WaitForConfirmedAsync(TimeSpan.FromSeconds(30)));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (DateTime.UtcNow < deadline && (fixture.Metrics.InputAcks < 1 || fixture.Metrics.CallbackAcks < 1))
            {
                await Task.Delay(50);
            }

            Assert.True(fixture.Metrics.InputAcks >= 1);
            Assert.True(fixture.Metrics.CallbackAcks >= 1);
            Assert.Equal(0, fixture.Metrics.InputNacks);
            Assert.Equal(0, fixture.Metrics.DeadLetters);
            Assert.Equal(0, fixture.Metrics.CallbackNacks);
            Assert.Equal(0, fixture.Metrics.CallbackNackRequeues);
            Assert.Equal(0, fixture.Metrics.CallbackNackNoRequeues);
            Assert.Equal(0, await QueueDepthAsync(fixture.Endpoints, NumberingTopology.DeadLetterQueue));
        }

        /// <summary>A malformed NMIB envelope is rejected without requeue, counted as a dead letter, and lands on the DLQ.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task MalformedInput_RejectsWithoutRequeueAndIncrementsDeadLetters()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            var acksBefore = fixture.Metrics.InputAcks;
            await PublishRawAsync(fixture.Endpoints, NumberingTopology.InputQueue, "not-an-nmib"u8.ToArray());

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTime.UtcNow < deadline && fixture.Metrics.DeadLetters < 1)
            {
                await Task.Delay(50);
            }

            Assert.Equal(1, fixture.Metrics.DeadLetters);
            Assert.Equal(0, fixture.Metrics.InputNacks);
            Assert.Equal(acksBefore, fixture.Metrics.InputAcks);

            var dlqDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            var dlq = 0;
            while (DateTime.UtcNow < dlqDeadline)
            {
                dlq = await QueueDepthAsync(fixture.Endpoints, NumberingTopology.DeadLetterQueue);
                if (dlq >= 1)
                {
                    break;
                }

                await Task.Delay(50);
            }

            Assert.True(dlq >= 1, "Malformed input was not observed on numbering.dlq.");
            Assert.Equal(0, await QueueDepthAsync(fixture.Endpoints, NumberingTopology.InputQueue));
        }

        /// <summary>A malformed NMCB envelope is NACKed without requeue and is not acknowledged.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task MalformedCallback_NacksWithoutRequeue()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            await PublishRawAsync(fixture.Endpoints, NumberingTopology.CallbackQueue, "not-an-nmcb"u8.ToArray());

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTime.UtcNow < deadline && fixture.Metrics.CallbackNackNoRequeues < 1)
            {
                await Task.Delay(50);
            }

            Assert.Equal(1, fixture.Metrics.CallbackNackNoRequeues);
            Assert.Equal(1, fixture.Metrics.CallbackNacks);
            Assert.Equal(0, fixture.Metrics.CallbackNackRequeues);
            Assert.Equal(0, fixture.Metrics.CallbackAcks);
            Assert.Equal(0, await QueueDepthAsync(fixture.Endpoints, NumberingTopology.CallbackQueue));
        }

        /// <summary>
        /// After the owner lease is expired, a later input delivery is NACKed with requeue and is not dead-lettered.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task LostOwnership_NacksInputWithRequeue()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync();
            fixture.ExpireOwnershipForTests();

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            var published = 0;
            while (DateTime.UtcNow < deadline && fixture.Metrics.InputNacks < 1)
            {
                published++;
                await fixture.PublishWithoutWaitingAsync("<settle-nack-" + published + "@example.test>", (ulong)published);
                await Task.Delay(250);
            }

            Assert.True(fixture.Metrics.InputNacks >= 1, "Input NACK-with-requeue was not observed after ownership loss.");
            Assert.Equal(0, fixture.Metrics.DeadLetters);
        }

        /// <summary>
        /// When callback apply cannot commit, the delivery is NACKed with requeue and is not counted as a no-requeue NACK.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task CallbackApplyFailure_NacksWithRequeue()
        {
            await using var fixture = await LiveNumberingFixture.StartAsync(startSimulator: false);
            var allocated = await fixture.PublishAndWaitForResultAsync("<settle-callback-nack@example.test>", 1);
            Assert.Equal(NmrbStatus.Allocated, allocated.Status);

            fixture.Allocator.Identities.Dispose();
            await fixture.StartSimulatorAsync();
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            while (DateTime.UtcNow < deadline && fixture.Metrics.CallbackNackRequeues < 1)
            {
                await Task.Delay(50);
            }

            Assert.True(
                fixture.Metrics.CallbackNackRequeues >= 1,
                $"Callback NACK-with-requeue was not observed after membership apply failed. acks={fixture.Metrics.CallbackAcks} nacks={fixture.Metrics.CallbackNacks} requeues={fixture.Metrics.CallbackNackRequeues} noRequeues={fixture.Metrics.CallbackNackNoRequeues} applied={fixture.Metrics.CallbacksApplied}");
            Assert.Equal(0, fixture.Metrics.CallbackNackNoRequeues);
            Assert.True(fixture.Metrics.CallbackNacks >= fixture.Metrics.CallbackNackRequeues);
        }

        /// <summary>Publishes one raw persistent body to a numbering routing key.</summary>
        private static async Task PublishRawAsync(NumberingLiveEndpoints endpoints, string routingKey, byte[] body)
        {
            var factory = CreateFactory(endpoints);
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();
            var properties = new BasicProperties { DeliveryMode = DeliveryModes.Persistent, Persistent = true };
            await channel.BasicPublishAsync(NumberingTopology.Exchange, routingKey, false, properties, body);
        }

        /// <summary>Returns the current queue depth, or -1 when the queue cannot be queried.</summary>
        private static async Task<int> QueueDepthAsync(NumberingLiveEndpoints endpoints, string queue)
        {
            try
            {
                var factory = CreateFactory(endpoints);
                await using var connection = await factory.CreateConnectionAsync();
                await using var channel = await connection.CreateChannelAsync();
                var declare = await channel.QueueDeclarePassiveAsync(queue);
                return (int)declare.MessageCount;
            }
            catch (Exception ex) when (ex is RabbitMQ.Client.Exceptions.OperationInterruptedException or InvalidOperationException)
            {
                return -1;
            }
        }

        /// <summary>Creates a RabbitMQ connection factory from live endpoints. Password is not logged.</summary>
        private static ConnectionFactory CreateFactory(NumberingLiveEndpoints endpoints) =>
            new()
            {
                HostName = endpoints.RabbitHost,
                Port = endpoints.RabbitPort,
                UserName = endpoints.Username,
                Password = endpoints.Password,
                VirtualHost = endpoints.VirtualHost,
            };
    }
}
