using Microsoft.Extensions.DependencyInjection;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.RabbitMq;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.RabbitMq
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbRabbitMqTopologyTests
    {
        [Fact]
        public void TopologyConstants_MatchExistingPublisherDeclaration()
        {
            Assert.Equal("overviewdb.queue", OverviewDbTopology.QueueName);
            Assert.Equal(OverviewDbTopology.QueueName, OverviewDbTopology.RoutingKey);
            Assert.Equal(OverviewDbTopology.DefaultExchange, string.Empty);
            Assert.True(OverviewDbTopology.QueueDurable);
            Assert.False(OverviewDbTopology.QueueExclusive);
            Assert.False(OverviewDbTopology.QueueAutoDelete);
            Assert.Equal(OverviewDbTopology.ExpirationMilliseconds, string.Empty);
            Assert.True(OverviewDbTopology.Mandatory);
            Assert.Equal("x-queue-type", OverviewDbTopology.QueueTypeArgumentName);
            Assert.Equal("quorum", OverviewDbTopology.QuorumQueueType);
            Assert.Single(OverviewDbTopology.QueueArguments);
            Assert.Equal("quorum", OverviewDbTopology.QueueArguments[OverviewDbTopology.QueueTypeArgumentName]);
            Assert.False(OverviewDbTopology.QueueArguments.ContainsKey("x-max-length"));
            Assert.False(OverviewDbTopology.QueueArguments.ContainsKey("x-message-ttl"));
            Assert.False(OverviewDbTopology.QueueArguments.ContainsKey("x-dead-letter-exchange"));
            Assert.False(OverviewDbTopology.QueueArguments.ContainsKey("x-dead-letter-routing-key"));
        }

        [Fact]
        public async Task MembershipHost_DoesNotDeclareOverviewQueue()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var rabbitMq = new FakeOverviewDbRabbitMqConnectionFactory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory, rabbitMq: rabbitMq);
                Assert.Null(host.Services.GetService<OverviewDbRabbitMqTopologyService>());
                await host.StartAsync(TestContext.Current.CancellationToken);
                Assert.Equal(ApplicationState.Running, host.Services.GetRequiredService<ApplicationLifecycle>().State);
                Assert.True(rabbitMq.ConnectCount >= 1);
                Assert.DoesNotContain(
                    rabbitMq.LastConnection!.QueueDeclarations,
                    declaration => declaration.Name == OverviewDbTopology.QueueName);
                await host.StopAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }
}
