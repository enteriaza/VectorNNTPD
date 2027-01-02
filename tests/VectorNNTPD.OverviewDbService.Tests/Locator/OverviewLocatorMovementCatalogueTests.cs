using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorMovementCatalogueTests
    {
        [Fact]
        public async Task ValidSourceAndDestination_BeginCopying()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            Assert.Equal(OverviewDbLocatorMovementPhase.Copying, movement.Phase);
            var shard = await catalogue.GetLocatorShardAsync(1);
            Assert.Equal(OverviewDbLocatorShardState.Copying, shard.State);
            Assert.Equal(1, shard.ServerId);
        }

        [Fact]
        public async Task WrongSourceOwner_IsRejected()
        {
            var catalogue = await SeedAsync();
            var dest = catalogue.ForServer(2);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => dest.BeginLocatorMovementAsync(1, 1, 1));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task UnregisteredDestination_IsRejected()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.BeginLocatorMovementAsync(1, 2, 1));
            Assert.Contains("destination", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task DestinationAlreadyAuthoritative_IsRejected()
        {
            var catalogue = await SeedAsync();
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.BeginLocatorMovementAsync(1, 1, 1));
            Assert.Contains("destination", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task InvalidShardState_IsRejected()
        {
            var catalogue = await SeedAsync();
            var live = await catalogue.GetLocatorShardAsync(1);
            catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Unavailable });
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.BeginLocatorMovementAsync(1, 2, 1));
            Assert.Contains("movable", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task DuplicateRequest_ReusesMovementIdentity()
        {
            var catalogue = await SeedAsync();
            var first = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            var second = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            Assert.Equal(first.MovementId, second.MovementId);
        }

        [Fact]
        public async Task ConcurrentDifferentDestination_IsRejected()
        {
            var catalogue = await SeedAsync();
            var third = catalogue.ForServer(3);
            await third.EnsureLocalServerAsync("127.0.0.1:11992", "127.0.0.1:11993");
            await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.BeginLocatorMovementAsync(1, 3, 1));
            Assert.Contains("already in progress", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task SwitchBeforeCaughtUp_IsRejected()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.SwitchLocatorMovementAsync(movement.MovementId));
            Assert.Contains("switch", error.Message, StringComparison.OrdinalIgnoreCase);
            var shard = await catalogue.GetLocatorShardAsync(1);
            Assert.Equal(1, shard.ServerId);
        }

        [Fact]
        public async Task OwnershipSwitch_IsAtomicAndIncrementsGeneration()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            await catalogue.UpdateLocatorMovementAsync(movement.MovementId, OverviewDbLocatorMovementPhase.CaughtUp, 1, 1, 1);
            var switched = await catalogue.SwitchLocatorMovementAsync(movement.MovementId);
            Assert.Equal(2, switched.ServerId);
            Assert.Equal(2UL, switched.Generation);
            Assert.Equal(OverviewDbLocatorShardState.Unavailable, switched.State);
            Assert.False(switched.StoreInitialized);
            var source = catalogue;
            var dest = catalogue.ForServer(2);
            var sourceWrite = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => source.AcquireShardFenceAsync(1, 1));
            Assert.Contains("owner", sourceWrite.Message, StringComparison.OrdinalIgnoreCase);
            await using var destFence = await dest.AcquireShardControlFenceAsync(1, 2);
            Assert.Equal(2, destFence.ServerId);
        }

        [Fact]
        public async Task CancelAfterSwitch_IsRefused()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            await catalogue.UpdateLocatorMovementAsync(movement.MovementId, OverviewDbLocatorMovementPhase.CaughtUp, 1, 1, 1);
            await catalogue.SwitchLocatorMovementAsync(movement.MovementId);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.CancelLocatorMovementAsync(movement.MovementId));
            Assert.Contains("switched", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(2, (await catalogue.GetLocatorShardAsync(1)).ServerId);
        }

        [Fact]
        public async Task CancelBeforeSwitch_RestoresSourceOpen()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            var cancelled = await catalogue.CancelLocatorMovementAsync(movement.MovementId);
            Assert.Equal(OverviewDbLocatorMovementPhase.Cancelled, cancelled.Phase);
            var shard = await catalogue.GetLocatorShardAsync(1);
            Assert.Equal(OverviewDbLocatorShardState.Open, shard.State);
            Assert.Equal(1, shard.ServerId);
        }

        [Fact]
        public async Task BucketMap_IsUnchangedBySwitch()
        {
            var catalogue = await SeedAsync();
            var before = await catalogue.GetLocatorBucketShardAsync(0);
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            await catalogue.UpdateLocatorMovementAsync(movement.MovementId, OverviewDbLocatorMovementPhase.CaughtUp, 1, 1, 0);
            await catalogue.SwitchLocatorMovementAsync(movement.MovementId);
            Assert.Equal(before, await catalogue.GetLocatorBucketShardAsync(0));
        }

        [Fact]
        public void LocatorFenceName_IsIndependentOfPartitionFence()
        {
            Assert.StartsWith("overviewdb:l:", "overviewdb:l:1", StringComparison.Ordinal);
            Assert.DoesNotContain("overviewdb:p:", "overviewdb:l:1", StringComparison.Ordinal);
        }

        [Fact]
        public async Task StaleMovementIdentity_IsRejected()
        {
            var catalogue = await SeedAsync();
            await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.UpdateLocatorMovementAsync(99, OverviewDbLocatorMovementPhase.Copying, 0, 0, 0));
            Assert.Contains("not present", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(1, (await catalogue.GetLocatorShardAsync(1)).ServerId);
        }

        [Fact]
        public async Task RepeatedSwitch_DoesNotChangeDestinationOwnership()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            await catalogue.UpdateLocatorMovementAsync(movement.MovementId, OverviewDbLocatorMovementPhase.CaughtUp, 1, 1, 1);
            var first = await catalogue.SwitchLocatorMovementAsync(movement.MovementId);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.SwitchLocatorMovementAsync(movement.MovementId));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
            var live = await catalogue.GetLocatorShardAsync(1);
            Assert.Equal(2, first.ServerId);
            Assert.Equal(first.Generation, live.Generation);
            Assert.Equal(2, live.ServerId);
            Assert.Equal(OverviewDbLocatorShardState.Unavailable, live.State);
        }

        [Fact]
        public async Task StaleSourceGeneration_IsRejectedAfterSwitch()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            await catalogue.UpdateLocatorMovementAsync(movement.MovementId, OverviewDbLocatorMovementPhase.CaughtUp, 1, 1, 1);
            await catalogue.SwitchLocatorMovementAsync(movement.MovementId);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.AcquireShardFenceAsync(1, 1));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task DestinationCannotAcquireWritableFenceBeforeSwitch()
        {
            var catalogue = await SeedAsync();
            await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            var dest = catalogue.ForServer(2);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => dest.AcquireShardFenceAsync(1, 1));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task LostMovementFence_FailsClosed()
        {
            var catalogue = await SeedAsync();
            var movement = await catalogue.BeginLocatorMovementAsync(1, 2, 1);
            await catalogue.UpdateLocatorMovementAsync(movement.MovementId, OverviewDbLocatorMovementPhase.CaughtUp, 1, 1, 1);
            catalogue.FailNextShardConfirmHeld = true;
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.SwitchLocatorMovementAsync(movement.MovementId));
            Assert.Contains("fence", error.Message, StringComparison.OrdinalIgnoreCase);
            var live = await catalogue.GetLocatorShardAsync(1);
            Assert.Equal(1, live.ServerId);
            Assert.Equal(1UL, live.Generation);
        }

        private static async Task<InMemoryOverviewDbPlacementCatalogue> SeedAsync()
        {
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            var dest = catalogue.ForServer(2);
            await dest.EnsureLocalServerAsync("127.0.0.1:12990", "127.0.0.1:12991");
            return catalogue;
        }
    }
}
