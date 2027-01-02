using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Tests.Catalogue;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Hosting
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbHostLifecycleTests
    {
        [Fact]
        public async Task ValidConfiguration_StartsHost_AndRecoversStoreBeforeRunning()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                var holder = host.Services.GetRequiredService<OverviewStoreHolder>();
                Assert.False(holder.IsAvailable);
                Assert.Throws<InvalidOperationException>(() => holder.Store);

                await host.StartAsync(TestContext.Current.CancellationToken);

                var lifecycle = host.Services.GetRequiredService<ApplicationLifecycle>();
                Assert.Equal(ApplicationState.Running, lifecycle.State);
                Assert.True(holder.IsAvailable);
                Assert.Equal(Path.GetFullPath(directory), holder.Store.DataDirectory);
                Assert.True(host.Services.GetRequiredService<VectorNNTPD.Common.Messaging.RabbitMq.IRabbitMqService>().IsReady);
                var endpoint = host.Services.GetRequiredService<Microsoft.Extensions.Options.IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                Assert.True(VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipEndpoint.TryParse(endpoint, out var hostName, out var port));
                using var client = new System.Net.Sockets.TcpClient();
                await client.ConnectAsync(hostName, port, TestContext.Current.CancellationToken);

                var again = host.Services.GetRequiredService<OverviewStoreHolder>();
                Assert.Same(holder.Store, again.Store);

                await host.StopAsync(TestContext.Current.CancellationToken);
                Assert.Equal(ApplicationState.Stopped, lifecycle.State);
                Assert.False(holder.IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task ExistingPartition_IsRecoveredBeforeRunning()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var partitionDirectory = Path.Combine(directory, "partitions", 3UL.ToString("x16"));
                await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(partitionDirectory)))
                {
                    await partition.IngestAsync(
                        PartitionTestSupport.Batch(1, 1, ("<recover@example.com>", "alt.test", 10)),
                        TestContext.Current.CancellationToken);
                }

                var catalogue = new VectorNNTPD.OverviewDbService.Tests.TestDoubles.InMemoryOverviewDbPlacementCatalogue(1);
                await catalogue.CreateNewsgroupWithTailAsync(3, "alt.test"u8.ToArray(), 3, 16);
                var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
                builder.Services.RemoveAll<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>();
                builder.Services.AddSingleton<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>(catalogue);
                using var host = builder.Build();
                await host.StartAsync(TestContext.Current.CancellationToken);

                var store = host.Services.GetRequiredService<OverviewStoreHolder>().Store;
                var recovered = await store.GetPartitionAsync(3);
                Assert.Equal(1, recovered.RecordCount);

                await host.StopAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task CatalogueUnavailable_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
                var catalogue = new VectorNNTPD.OverviewDbService.Tests.TestDoubles.InMemoryOverviewDbPlacementCatalogue(1)
                {
                    Unavailable = true,
                };
                builder.Services.RemoveAll<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>();
                builder.Services.AddSingleton<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>(catalogue);
                using var host = builder.Build();
                await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task InvalidConfiguration_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var error = Assert.Throws<OptionsValidationException>(
                    () => OverviewDbHostTestSupport.CreateHost(
                        directory,
                        new Dictionary<string, string?> { ["OverviewDb:MaxPendingRecords"] = "0" }));
                Assert.Contains("MaxPendingRecords", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task StoreOpenFailure_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var filePath = Path.Combine(directory, "not-a-directory");
            await File.WriteAllTextAsync(filePath, "blocked", TestContext.Current.CancellationToken);
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(filePath);
                await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(TestContext.Current.CancellationToken));

                var lifecycle = host.Services.GetRequiredService<ApplicationLifecycle>();
                Assert.NotEqual(ApplicationState.Running, lifecycle.State);
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task StoreRecoveryFailure_FailsStartup_AndDoesNotPublishStore()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var partitionDirectory = Path.Combine(directory, "partitions", 3UL.ToString("x16"));
                await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(partitionDirectory)))
                {
                    await partition.IngestAsync(
                        PartitionTestSupport.Batch(1, 1, ("<corrupt@example.com>", "alt.test", 10)),
                        TestContext.Current.CancellationToken);
                }

                var log = Directory.GetFiles(Path.Combine(partitionDirectory, "log"), "*.ovlg").Single();
                var bytes = await File.ReadAllBytesAsync(log, TestContext.Current.CancellationToken);
                bytes[^1] ^= 0xFF;
                await File.WriteAllBytesAsync(log, bytes, TestContext.Current.CancellationToken);

                var catalogue = new VectorNNTPD.OverviewDbService.Tests.TestDoubles.InMemoryOverviewDbPlacementCatalogue(1);
                await catalogue.CreateNewsgroupWithTailAsync(3, "alt.test"u8.ToArray(), 3, 16);
                var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
                builder.Services.RemoveAll<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>();
                builder.Services.AddSingleton<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>(catalogue);
                using var host = builder.Build();
                await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(TestContext.Current.CancellationToken));

                var lifecycle = host.Services.GetRequiredService<ApplicationLifecycle>();
                Assert.NotEqual(ApplicationState.Running, lifecycle.State);
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task CancellationDuringStartup_DoesNotPublishStore()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                using var cts = new CancellationTokenSource();
                await cts.CancelAsync();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => host.StartAsync(cts.Token));
                Assert.False(host.Services.GetRequiredService<OverviewStoreHolder>().IsAvailable);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task NormalShutdown_DisposesStoreExactlyOnce()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                await host.StartAsync(TestContext.Current.CancellationToken);
                var service = host.Services.GetRequiredService<OverviewStoreApplicationService>();
                await host.StopAsync(TestContext.Current.CancellationToken);

                Assert.Equal(1, service.DisposeCount);
                await service.DisposeAsync();
                Assert.Equal(1, service.DisposeCount);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task DisposalFailure_IsSurfaced()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
                builder.Services.RemoveAll<OverviewStoreApplicationService>();
                builder.Services.AddSingleton(static sp =>
                    new OverviewStoreApplicationService(
                        sp.GetRequiredService<IOptions<OverviewDbOptions>>(),
                        sp.GetRequiredService<OverviewStoreHolder>(),
                        sp.GetRequiredService<VectorNNTPD.OverviewDbService.Placement.IOverviewDbPlacementCatalogue>(),
                        sp.GetRequiredService<ILogger<OverviewStoreApplicationService>>(),
                        static _ => throw new IOException("dispose failed")));
                using var host = builder.Build();
                await host.StartAsync(TestContext.Current.CancellationToken);

                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => host.StopAsync(TestContext.Current.CancellationToken));
                Assert.Contains("dispose failed", error.ToString(), StringComparison.Ordinal);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }
}
