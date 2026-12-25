using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Catalogue
{
    /// <summary>Live MySQL catalogue, SQLite ownership, reservation fencing, and watermark contracts.</summary>
    [Collection("NumberingLive")]
    public sealed class NumberingMysqlCatalogueTests
    {
        /// <summary>
        /// Reservation does not change <c>count_high</c>. A stale owner lease is fenced from reserving.
        /// Availability writes keep <c>count_low</c> at 0 and publish <c>count_high</c> from availability evidence.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task OwnershipReservationAndWatermark_FenceAndKeepCountHighSeparate()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.DeleteLeftoverTestGroupsAsync(endpoints.ConnectionString);
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
            var (catalogue, first, database, directory) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints);
            try
            {
                Assert.True(await catalogue.HoldsOwnershipAsync(first, CancellationToken.None));
                Assert.True(catalogue.ContainsKnownGroup(System.Text.Encoding.UTF8.GetBytes(groupName)));

                var groupHash = new byte[NumberingLimits.HashLength];
                NumberingIdentity.HashGroup(System.Text.Encoding.UTF8.GetBytes(groupName), groupHash);
                var reserved = await catalogue.ReserveRangeAsync(first, System.Text.Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None);
                Assert.Equal(100UL, reserved.ReservedHigh);
                var afterReserve = await NumberingLiveMySql.ReadWatermarksAsync(endpoints.ConnectionString, groupName);
                Assert.Equal(0UL, afterReserve.CountLow);
                Assert.Equal(0UL, afterReserve.CountHigh);

                catalogue.ExpireOwnershipForTests();
                var second = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromSeconds(20), CancellationToken.None);
                Assert.True(second.Generation > first.Generation);
                Assert.False(await catalogue.HoldsOwnershipAsync(first, CancellationToken.None));
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    catalogue.ReserveRangeAsync(first, System.Text.Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None));

                reserved.AvailableHigh = 7;
                reserved.AllocatedHigh = 7;
                reserved.PublishedHigh = 7;
                reserved.NextAllocationGeneration = 8;
                reserved.AvailabilityVersion = 1;
                await catalogue.WriteAvailabilityAsync(second, reserved, CancellationToken.None);
                var watermarks = await NumberingLiveMySql.ReadWatermarksAsync(endpoints.ConnectionString, groupName);
                Assert.Equal(0UL, watermarks.CountLow);
                Assert.Equal(7UL, watermarks.CountHigh);
                var loaded = await catalogue.TryGetCheckpointAsync(System.Text.Encoding.UTF8.GetBytes(groupName), CancellationToken.None);
                Assert.NotNull(loaded);
                Assert.Equal(100UL, loaded.ReservedHigh);
                Assert.Equal(200UL, (await catalogue.ReserveRangeAsync(second, System.Text.Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None)).ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
            }
        }

        /// <summary>
        /// While ownership is held, a second takeover fails. Graceful release expires the lease so another instance
        /// can take ownership immediately. A stale release of the previous generation is rejected and does not steal the new owner.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task ReleaseOwnership_AllowsImmediateTakeoverByAnotherInstance()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var (catalogue, first, database, directory) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints);
            try
            {
                Assert.True(await catalogue.HoldsOwnershipAsync(first, CancellationToken.None));
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromSeconds(20), CancellationToken.None));

                Assert.True(await catalogue.ReleaseOwnershipAsync(first, CancellationToken.None));
                Assert.False(await catalogue.HoldsOwnershipAsync(first, CancellationToken.None));

                var second = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromSeconds(20), CancellationToken.None);
                Assert.True(second.Generation > first.Generation);
                Assert.True(await catalogue.HoldsOwnershipAsync(second, CancellationToken.None));
                Assert.False(await catalogue.ReleaseOwnershipAsync(first, CancellationToken.None));
                Assert.True(await catalogue.HoldsOwnershipAsync(second, CancellationToken.None));
                Assert.True(await catalogue.ReleaseOwnershipAsync(second, CancellationToken.None));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
            }
        }

        /// <summary>Reservation of an unknown group fails and does not insert an <c>nntpgroups</c> row.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task MissingGroup_IsNotInsertedByReservation()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var groupName = "vector.numbering.missing." + Guid.NewGuid().ToString("N");
            var (catalogue, lease, database, directory) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints);
            try
            {
                var groupHash = new byte[NumberingLimits.HashLength];
                NumberingIdentity.HashGroup(System.Text.Encoding.UTF8.GetBytes(groupName), groupHash);
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    catalogue.ReserveRangeAsync(lease, System.Text.Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None));
                Assert.False(catalogue.ContainsKnownGroup(System.Text.Encoding.UTF8.GetBytes(groupName)));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
            }
        }

        /// <summary>
        /// SQLite availability commits first. A MySQL failure after that commit leaves SQLite unchanged and a retry
        /// rewrites <c>count_high</c> without reading it as a reservation source.
        /// </summary>
        [NumberingLiveRabbitMqFact]
        public async Task MysqlFailureAfterSqliteAvailabilityCommit_DoesNotRewindReservation()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var groupName = "vector.numbering.live." + Guid.NewGuid().ToString("N");
            await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
            var (catalogue, lease, database, directory) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints);
            try
            {
                var groupHash = new byte[NumberingLimits.HashLength];
                NumberingIdentity.HashGroup(System.Text.Encoding.UTF8.GetBytes(groupName), groupHash);
                var reserved = await catalogue.ReserveRangeAsync(lease, System.Text.Encoding.UTF8.GetBytes(groupName), groupHash, 100, CancellationToken.None);
                reserved.AvailableHigh = 9;
                reserved.AllocatedHigh = 9;
                reserved.PublishedHigh = 9;
                reserved.NextAllocationGeneration = 10;
                reserved.AvailabilityVersion = 1;
                await catalogue.WriteAvailabilityAsync(lease, reserved, CancellationToken.None);
                Assert.Equal(9UL, (await NumberingLiveMySql.ReadWatermarksAsync(endpoints.ConnectionString, groupName)).CountHigh);

                reserved.AvailableHigh = 11;
                reserved.AllocatedHigh = 11;
                reserved.PublishedHigh = 11;
                reserved.AvailabilityVersion = 2;
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
                await Assert.ThrowsAsync<InvalidOperationException>(() => catalogue.WriteAvailabilityAsync(lease, reserved, CancellationToken.None));

                var sqlite = await catalogue.TryGetCheckpointAsync(System.Text.Encoding.UTF8.GetBytes(groupName), CancellationToken.None);
                Assert.NotNull(sqlite);
                Assert.Equal(100UL, sqlite.ReservedHigh);
                Assert.Equal(11UL, sqlite.AvailableHigh);

                await NumberingLiveMySql.InsertGroupAsync(endpoints.ConnectionString, groupName);
                Assert.Equal(0UL, (await NumberingLiveMySql.ReadWatermarksAsync(endpoints.ConnectionString, groupName)).CountHigh);
                await catalogue.RewriteAvailabilityWatermarksAsync(CancellationToken.None);
                Assert.Equal(11UL, (await NumberingLiveMySql.ReadWatermarksAsync(endpoints.ConnectionString, groupName)).CountHigh);
                await catalogue.RewriteAvailabilityWatermarksAsync(CancellationToken.None);
                Assert.Equal(11UL, (await NumberingLiveMySql.ReadWatermarksAsync(endpoints.ConnectionString, groupName)).CountHigh);
                var after = await catalogue.TryGetCheckpointAsync(System.Text.Encoding.UTF8.GetBytes(groupName), CancellationToken.None);
                Assert.NotNull(after);
                Assert.Equal(100UL, after.ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
                await NumberingLiveMySql.DeleteTestGroupAsync(endpoints.ConnectionString, groupName);
            }
        }

        /// <summary>A second catalogue on the same data directory is rejected by the process lock.</summary>
        [NumberingLiveRabbitMqFact]
        public async Task SecondCatalogueOnSameDirectory_IsRejected()
        {
            var endpoints = NumberingLiveEnvironment.TryGetEndpoints();
            Assert.NotNull(endpoints);
            var (catalogue, _, database, directory) = await NumberingLiveMySql.OpenCatalogueAsync(endpoints);
            try
            {
                var secondDatabase = await NumberingLiveMySql.StartDatabaseAsync(endpoints);
                try
                {
                    Assert.Throws<InvalidOperationException>(() =>
                        new NumberingCatalogue(secondDatabase, directory, TimeProvider.System));
                }
                finally
                {
                    await secondDatabase.StopAsync(CancellationToken.None);
                    await secondDatabase.DisposeAsync();
                }
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(catalogue, directory);
                await database.StopAsync(CancellationToken.None);
                await database.DisposeAsync();
            }
        }
    }
}
