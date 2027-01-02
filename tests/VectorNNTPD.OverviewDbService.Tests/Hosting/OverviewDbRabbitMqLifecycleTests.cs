using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.NntpDb;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Hosting
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbRabbitMqLifecycleTests
    {
        [Fact]
        public void Host_RegistersSingleRabbitMqConnectionOwner()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                var rabbit = host.Services.GetRequiredService<RabbitMqService>();
                Assert.Same(rabbit, host.Services.GetRequiredService<IRabbitMqService>());
                Assert.Single(host.Services.GetServices<RabbitMqService>());
                Assert.Single(host.Services.GetServices<IRabbitMqService>());
                Assert.IsType<RabbitMqSharedOptionsStore>(host.Services.GetRequiredService<IOptions<RabbitMqOptions>>());

                var application = host.Services.GetServices<IApplicationService>().ToArray();
                Assert.Equal(10, application.Length);
                Assert.IsType<NntpDbService>(application[0]);
                Assert.IsType<VectorNNTPD.OverviewDbService.Placement.OverviewDbPlacementCatalogueService>(application[1]);
                Assert.IsType<OverviewDbOptionalRabbitMqLoggingService>(application[2]);
                Assert.IsType<OverviewStoreApplicationService>(application[3]);
                Assert.IsType<VectorNNTPD.OverviewDbService.Hosting.LocatorShardApplicationService>(application[4]);
                Assert.IsType<OverviewLocatorRebuildOperatorService>(application[5]);
                Assert.IsType<VectorNNTPD.OverviewDbService.Locator.OverviewLocatorListenerService>(application[6]);
                Assert.IsType<OverviewLocatorMovementOperatorService>(application[7]);
                Assert.IsType<VectorNNTPD.OverviewDbService.Membership.OverviewMembershipListenerService>(application[8]);
                Assert.IsType<VectorNNTPD.OverviewDbService.Membership.OverviewDbNumberingConsumerService>(application[9]);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task ValidSharedConfiguration_PublishesMysqlRabbitMqOptions_AndConnects()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var nntpDb = new FakeOverviewDbNntpDbConnectionFactory(
                [FakeOverviewDbNntpDbConnectionFactory.SharedRow(
                    rabbitMqUsername: "mysql-user",
                    rabbitMqPassword: "mysql-password")]);
            var rabbitMq = new FakeOverviewDbRabbitMqConnectionFactory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?>
                    {
                        ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true",
                        ["RabbitMQ:Username"] = "json-user",
                        ["RabbitMQ:Password"] = "json-password",
                        ["RabbitMQ:Hosts:0"] = "json-host",
                    },
                    nntpDb: nntpDb,
                    rabbitMq: rabbitMq);

                var store = Assert.IsType<RabbitMqSharedOptionsStore>(
                    host.Services.GetRequiredService<IOptions<RabbitMqOptions>>());
                Assert.False(store.IsMysqlPublished);

                await host.StartAsync(TestContext.Current.CancellationToken);

                Assert.True(store.IsMysqlPublished);
                Assert.Equal("mysql-user", store.Value.Username);
                Assert.Equal("mysql-password", store.Value.Password);
                Assert.Equal("127.0.0.1", store.Value.Hosts![0]);
                Assert.True(host.Services.GetRequiredService<IRabbitMqService>().IsReady);
                Assert.Equal(1, host.Services.GetRequiredService<IRabbitMqService>().ConnectionGeneration);
                Assert.True(host.Services.GetRequiredService<OverviewDbSharedConfigurationService>().HasSnapshot);
                Assert.True(host.Services.GetRequiredService<OverviewDbRabbitMqConnectionObserver>().IsSubscribed);
                Assert.Equal(1, rabbitMq.ConnectCount);

                await host.StopAsync(TestContext.Current.CancellationToken);
                Assert.False(host.Services.GetRequiredService<OverviewDbRabbitMqConnectionObserver>().IsSubscribed);
                Assert.False(host.Services.GetRequiredService<IRabbitMqService>().IsReady);
                Assert.Equal(1, rabbitMq.LastConnection!.DisposeCount);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task MissingNntpDbConnectionString_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    includeNntpDbConnectionString: false,
                    useInfrastructureFakes: false);
                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.Contains("ConnectionStrings:NntpDB", error.ToString(), StringComparison.Ordinal);
                Assert.NotEqual(
                    ApplicationState.Running,
                    host.Services.GetRequiredService<ApplicationLifecycle>().State);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task MissingSharedConfigurationRow_FailsStartup_AndDoesNotReportRunning()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var nntpDb = new FakeOverviewDbNntpDbConnectionFactory([]);
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?> { ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true" },
                    nntpDb: nntpDb);
                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.Contains("nntpsharedconfig has no row", error.ToString(), StringComparison.Ordinal);

                var lifecycle = host.Services.GetRequiredService<ApplicationLifecycle>();
                Assert.NotEqual(ApplicationState.Running, lifecycle.State);
                Assert.False(host.Services.GetRequiredService<IRabbitMqService>().IsReady);
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task InvalidSharedConfiguration_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var invalid = FakeOverviewDbNntpDbConnectionFactory.SharedRow() with { SiteName = null };
            var nntpDb = new FakeOverviewDbNntpDbConnectionFactory([invalid]);
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?> { ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true" },
                    nntpDb: nntpDb);
                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.Contains("sitename", error.ToString(), StringComparison.Ordinal);
                Assert.NotEqual(
                    ApplicationState.Running,
                    host.Services.GetRequiredService<ApplicationLifecycle>().State);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task NntpDbOpenFailure_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var nntpDb = new FakeOverviewDbNntpDbConnectionFactory
            {
                OpenException = new NntpDbAuthenticationException("nntpdb authentication failed"),
            };
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory, nntpDb: nntpDb);
                await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.NotEqual(
                    ApplicationState.Running,
                    host.Services.GetRequiredService<ApplicationLifecycle>().State);
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task InitialRabbitMqConnectFailure_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var rabbitMq = new FakeOverviewDbRabbitMqConnectionFactory
            {
                ConnectException = new InvalidOperationException("broker unavailable"),
            };
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?> { ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true" },
                    rabbitMq: rabbitMq);
                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.Contains("broker unavailable", error.ToString(), StringComparison.Ordinal);
                Assert.NotEqual(
                    ApplicationState.Running,
                    host.Services.GetRequiredService<ApplicationLifecycle>().State);
                Assert.False(host.Services.GetRequiredService<IRabbitMqService>().IsReady);
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task ConnectionLoss_IsObserved_AndReplacementRestoresReady()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var rabbitMq = new FakeOverviewDbRabbitMqConnectionFactory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?> { ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true" },
                    rabbitMq: rabbitMq);
                await host.StartAsync(TestContext.Current.CancellationToken);

                var service = host.Services.GetRequiredService<IRabbitMqService>();
                var observer = host.Services.GetRequiredService<OverviewDbRabbitMqConnectionObserver>();
                Assert.True(service.IsReady);
                Assert.Equal(1, service.ConnectionGeneration);

                var replaced = new TaskCompletionSource<RabbitMqConnectionReplacedEventArgs>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                service.ConnectionReplaced += (_, args) =>
                {
                    if (args.IsReplacement)
                    {
                        replaced.TrySetResult(args);
                    }
                };

                rabbitMq.LastConnection!.SimulateLost();
                Assert.False(service.IsReady);

                var args = await replaced.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
                Assert.True(args.IsReplacement);
                Assert.Equal(2, args.ConnectionGeneration);
                Assert.True(service.IsReady);
                Assert.Equal(2, rabbitMq.ConnectCount);
                Assert.Equal(1, observer.ReplacementCount);
                Assert.Equal(ApplicationState.Running, host.Services.GetRequiredService<ApplicationLifecycle>().State);

                await host.StopAsync(TestContext.Current.CancellationToken);
                Assert.False(observer.IsSubscribed);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task RepeatedShutdown_DoesNotDisposeConnectionTwice()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var rabbitMq = new FakeOverviewDbRabbitMqConnectionFactory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?> { ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true" },
                    rabbitMq: rabbitMq);
                await host.StartAsync(TestContext.Current.CancellationToken);
                var observer = host.Services.GetRequiredService<OverviewDbRabbitMqConnectionObserver>();
                await host.StopAsync(TestContext.Current.CancellationToken);
                await host.StopAsync(TestContext.Current.CancellationToken);

                Assert.Equal(1, observer.SubscribeCount);
                Assert.False(observer.IsSubscribed);
                Assert.Equal(1, rabbitMq.LastConnection!.DisposeCount);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task BrokerUnavailable_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var rabbitMq = new FakeOverviewDbRabbitMqConnectionFactory
            {
                ConnectException = new InvalidOperationException("broker unavailable"),
            };
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory, rabbitMq: rabbitMq);
                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.Contains("broker unavailable", error.ToString(), StringComparison.Ordinal);
                Assert.NotEqual(ApplicationState.Running, host.Services.GetRequiredService<ApplicationLifecycle>().State);
                Assert.False(host.Services.GetRequiredService<IRabbitMqService>().IsReady);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public void RabbitMqLoggingEnabled_BuildsWhenConnectionOwnerIsRegistered()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    new Dictionary<string, string?> { ["OverviewDb:Logging:RabbitMQ:Enabled"] = "true" });
                Assert.NotNull(host.Services.GetRequiredService<IRabbitMqService>());
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }
}
