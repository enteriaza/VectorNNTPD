using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardConcurrencyTests
    {
        [Fact]
        public async Task ConcurrentDistinctUpserts_BothBecomeDurable()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var group = LocatorTestSupport.Group("alt.test");
            var first = store.UpsertAsync(LocatorTestSupport.MessageId("c-a"), group, 3, 10).AsTask();
            var second = store.UpsertAsync(LocatorTestSupport.MessageId("c-b"), group, 3, 11).AsTask();
            var results = await Task.WhenAll(first, second);
            Assert.All(results, status => Assert.Equal(LocatorUpsertStatus.Inserted, status));
            Assert.Equal(2, store.MembershipCount);
        }

        [Fact]
        public async Task ConcurrentIdenticalUpserts_ProduceOneLogicalMembership()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var messageId = LocatorTestSupport.MessageId("c-same");
            var group = LocatorTestSupport.Group("alt.test");
            var first = store.UpsertAsync(messageId, group, 3, 10).AsTask();
            var second = store.UpsertAsync(messageId, group, 3, 10).AsTask();
            var results = await Task.WhenAll(first, second);
            Assert.Contains(LocatorUpsertStatus.Inserted, results);
            Assert.Contains(LocatorUpsertStatus.AlreadyPresent, results);
            Assert.Equal(1, store.MembershipCount);
        }

        [Fact]
        public async Task ConcurrentLookupAndUpsert_NeverObservesAPartialIdentity()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var messageId = LocatorTestSupport.MessageId("c-look");
            var group = LocatorTestSupport.Group("alt.test");
            var upsert = store.UpsertAsync(messageId, group, 3, 10).AsTask();
            var lookups = Enumerable.Range(0, 32).Select(_ => Task.Run(() => store.Lookup(messageId))).ToArray();
            await upsert;
            var observed = await Task.WhenAll(lookups);
            foreach (var found in observed)
            {
                Assert.True(found.Count is 0 or 1);
                if (found.Count == 1)
                {
                    Assert.Equal(10UL, found[0].ArticleNumber);
                    Assert.Equal(messageId, found[0].MessageId);
                }
            }

            Assert.Single(store.Lookup(messageId));
        }

        [Fact]
        public async Task DisposeRacingWithUpsert_HasADeterministicSerialisedOutcome()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var messageId = LocatorTestSupport.MessageId("c-dispose");
            var group = LocatorTestSupport.Group("alt.test");
            var upsert = Task.Run(async () =>
            {
                try
                {
                    return await store.UpsertAsync(messageId, group, 3, 10);
                }
                catch (LocatorShardException)
                {
                    return (LocatorUpsertStatus?)null;
                }
            });
            await store.DisposeAsync();
            var outcome = await upsert;

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            if (outcome == LocatorUpsertStatus.Inserted)
            {
                Assert.Equal(1, reopened.MembershipCount);
                Assert.Equal(10UL, reopened.Lookup(messageId)[0].ArticleNumber);
            }
            else
            {
                Assert.Null(outcome);
                Assert.Equal(0, reopened.MembershipCount);
            }
        }

        [Fact]
        public async Task ConcurrentConflictingUpserts_NeverOverwriteTheFirstDurableAssignment()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var messageId = LocatorTestSupport.MessageId("c-conflict");
            var group = LocatorTestSupport.Group("alt.test");
            var outcomes = await Task.WhenAll(
                ObserveAsync(store, messageId, group, 10),
                ObserveAsync(store, messageId, group, 11));
            Assert.Contains(LocatorUpsertStatus.Inserted, outcomes.Where(static status => status is not null).Select(static status => status!.Value));
            Assert.Contains(null, outcomes);
            var found = Assert.Single(store.Lookup(messageId));
            Assert.True(found.ArticleNumber is 10UL or 11UL);
            await store.DisposeAsync();
            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var recovered = Assert.Single(reopened.Lookup(messageId));
            Assert.Equal(found.ArticleNumber, recovered.ArticleNumber);
            Assert.Equal(found.PartitionId, recovered.PartitionId);
        }

        [Fact]
        public async Task ConcurrentLookupDuringIdenticalUpserts_NeverInventsASecondMembership()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var messageId = LocatorTestSupport.MessageId("c-identical-lookup");
            var group = LocatorTestSupport.Group("alt.test");
            var upserts = Enumerable.Range(0, 8).Select(_ => store.UpsertAsync(messageId, group, 3, 10).AsTask()).ToArray();
            var lookups = Enumerable.Range(0, 32).Select(_ => Task.Run(() => store.Lookup(messageId))).ToArray();
            var statuses = await Task.WhenAll(upserts);
            var observed = await Task.WhenAll(lookups);
            Assert.Equal(1, statuses.Count(static status => status == LocatorUpsertStatus.Inserted));
            Assert.Equal(7, statuses.Count(static status => status == LocatorUpsertStatus.AlreadyPresent));
            Assert.All(observed, found => Assert.True(found.Count is 0 or 1));
            Assert.Single(store.Lookup(messageId));
        }

        private static async Task<LocatorUpsertStatus?> ObserveAsync(
            LocatorShardStore store,
            byte[] messageId,
            byte[] group,
            ulong articleNumber)
        {
            try
            {
                return await store.UpsertAsync(messageId, group, 3, articleNumber);
            }
            catch (LocatorShardException)
            {
                return null;
            }
        }
    }
}
