using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardHostTests
    {
        [Fact]
        public async Task Startup_OpensAllLocallyOwnedShards()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            try
            {
                await host.StartAsync(directory, 256L * 1024 * 1024);
                Assert.Equal(OverviewDbPlacementLimits.InitialLocatorShardCount, host.OpenedCount);
                var shard = await catalogue.GetLocatorShardAsync(1);
                Assert.True(shard.StoreInitialized);
            }
            finally
            {
                await host.StopAsync();
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task Startup_RejectsCatalogueFailure()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1) { Unavailable = true };
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            try
            {
                await Assert.ThrowsAsync<OverviewDbPlacementException>(
                    () => host.StartAsync(directory, 256L * 1024 * 1024));
                Assert.Equal(0, host.OpenedCount);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task DamagedLocalStore_BecomesUnavailable()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using (var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance))
            {
                await host.StartAsync(directory, 256L * 1024 * 1024);
                await host.StopAsync();
            }

            var shardDirectory = LocatorShardStore.ShardDirectory(directory, 1);
            await File.WriteAllBytesAsync(Path.Combine(shardDirectory, "state.ovls"), [1, 2, 3, 4]);
            await using var restarted = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            try
            {
                await restarted.StartAsync(directory, 256L * 1024 * 1024);
                var shard = await catalogue.GetLocatorShardAsync(1);
                Assert.Equal(OverviewDbLocatorShardState.Unavailable, shard.State);
                Assert.Throws<OverviewDbPlacementException>(() => restarted.GetShard(1));
            }
            finally
            {
                await restarted.StopAsync();
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task MissingInitializedDirectory_BecomesUnavailableAndIsNotRecreatedEmpty()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using (var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance))
            {
                await host.StartAsync(directory, 256L * 1024 * 1024);
                await host.StopAsync();
            }

            var shardDirectory = LocatorShardStore.ShardDirectory(directory, 1);
            Directory.Delete(shardDirectory, recursive: true);
            await using var restarted = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            try
            {
                await restarted.StartAsync(directory, 256L * 1024 * 1024);
                var shard = await catalogue.GetLocatorShardAsync(1);
                Assert.Equal(OverviewDbLocatorShardState.Unavailable, shard.State);
                Assert.False(Directory.Exists(shardDirectory));
            }
            finally
            {
                await restarted.StopAsync();
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task MissingUninitializedDirectory_CreatesEmptyLocalShard()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            try
            {
                var before = await catalogue.GetLocatorShardAsync(1);
                Assert.False(before.StoreInitialized);
                await host.StartAsync(directory, 256L * 1024 * 1024);
                Assert.True(Directory.Exists(LocatorShardStore.ShardDirectory(directory, 1)));
                var after = await catalogue.GetLocatorShardAsync(1);
                Assert.True(after.StoreInitialized);
            }
            finally
            {
                await host.StopAsync();
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task RestartWhileUnavailable_KeepsShardClosed()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using (var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance))
            {
                await host.StartAsync(directory, 256L * 1024 * 1024);
                await host.StopAsync();
            }

            var shardDirectory = LocatorShardStore.ShardDirectory(directory, 1);
            Directory.Delete(shardDirectory, recursive: true);
            await using (var restarted = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance))
            {
                await restarted.StartAsync(directory, 256L * 1024 * 1024);
                await restarted.StopAsync();
            }

            await using var again = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            try
            {
                await again.StartAsync(directory, 256L * 1024 * 1024);
                var shard = await catalogue.GetLocatorShardAsync(1);
                Assert.Equal(OverviewDbLocatorShardState.Unavailable, shard.State);
                Assert.Equal(OverviewDbPlacementLimits.InitialLocatorShardCount - 1, again.OpenedCount);
                Assert.Throws<OverviewDbPlacementException>(() => again.GetShard(1));
                Assert.False(Directory.Exists(shardDirectory));
            }
            finally
            {
                await again.StopAsync();
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task Shutdown_ReleasesWriterLocks()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var directory = LocatorTestSupport.CreateDataDirectory();
            await using var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            await host.StartAsync(directory, 256L * 1024 * 1024);
            await host.StopAsync();
            await using (var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(directory, 1)))
            {
                Assert.Equal(1UL, reopened.ShardId);
            }

            Directory.Delete(directory, recursive: true);
        }
    }
}
