using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardStoreTests
    {
        [Fact]
        public async Task EmptyShard_OpensAndLooksUpMisses()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(0, store.MembershipCount);
            Assert.Empty(store.Lookup(LocatorTestSupport.MessageId("missing")));
            Assert.True(Directory.Exists(LocatorTestSupport.ShardDirectory(dataDirectory)));
        }

        [Fact]
        public async Task SequentialInserts_ReplaceSidecarWithoutWriterFailure()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            for (var i = 0; i < 250; i++)
            {
                var status = await store.UpsertAsync(
                    LocatorTestSupport.MessageId("seq-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                    LocatorTestSupport.Group("alt.test"),
                    3,
                    (ulong)i + 1);
                Assert.Equal(LocatorUpsertStatus.Inserted, status);
            }

            Assert.Equal(250, store.MembershipCount);
            for (var i = 250; i < 2_000; i++)
            {
                var status = await store.UpsertAsync(
                    LocatorTestSupport.MessageId("seq-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                    LocatorTestSupport.Group("alt.test"),
                    3,
                    (ulong)i + 1);
                Assert.Equal(LocatorUpsertStatus.Inserted, status);
            }

            Assert.Equal(2_000, store.MembershipCount);
        }

        [Fact]
        public async Task ConcurrentInserts_ShareDurabilityAndSurviveReopen()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var ids = new byte[64][];
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                var tasks = new Task<LocatorUpsertStatus>[ids.Length];
                for (var i = 0; i < ids.Length; i++)
                {
                    ids[i] = LocatorTestSupport.MessageId("concurrent-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture));
                    tasks[i] = store.UpsertAsync(ids[i], LocatorTestSupport.Group("alt.test"), 3, (ulong)i + 1).AsTask();
                }

                var statuses = await Task.WhenAll(tasks);
                Assert.All(statuses, status => Assert.Equal(LocatorUpsertStatus.Inserted, status));
                Assert.Equal(64, store.MembershipCount);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(64, reopened.MembershipCount);
            for (var i = 0; i < ids.Length; i++)
            {
                var found = Assert.Single(reopened.Lookup(ids[i]));
                Assert.Equal((ulong)i + 1, found.ArticleNumber);
            }
        }

        [Fact]
        public async Task InsertLookupAndMultipleMemberships_AreIndependent()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("multi");
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.binaries"), 3, 11));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.other"), 4, 20));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(LocatorTestSupport.MessageId("other"), LocatorTestSupport.Group("alt.test"), 3, 12));

            var found = store.Lookup(messageId);
            Assert.Equal(3, found.Count);
            Assert.Contains(found, item => item.Newsgroup.AsSpan().SequenceEqual("alt.test"u8) && item.PartitionId == 3 && item.ArticleNumber == 10);
            Assert.Contains(found, item => item.Newsgroup.AsSpan().SequenceEqual("alt.binaries"u8) && item.ArticleNumber == 11);
            Assert.Contains(found, item => item.PartitionId == 4 && item.ArticleNumber == 20);
            Assert.Single(store.Lookup(LocatorTestSupport.MessageId("other")));
        }

        [Fact]
        public async Task IdenticalRetry_IsIdempotentAndDoesNotCreateASecondLogicalMembership()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("idem");
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Equal(1, store.MembershipCount);
            Assert.Single(store.Lookup(messageId));
        }

        [Fact]
        public async Task ConflictingAssignment_FailsClosedAndDoesNotOverwrite()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("conflict");
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10);

            var partitionConflict = await Assert.ThrowsAsync<LocatorShardException>(
                () => store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 4, 10).AsTask());
            Assert.Contains("conflict", partitionConflict.Message, StringComparison.OrdinalIgnoreCase);

            var articleConflict = await Assert.ThrowsAsync<LocatorShardException>(
                () => store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 11).AsTask());
            Assert.Contains("conflict", articleConflict.Message, StringComparison.OrdinalIgnoreCase);

            var found = Assert.Single(store.Lookup(messageId));
            Assert.Equal(3UL, found.PartitionId);
            Assert.Equal(10UL, found.ArticleNumber);
        }

        [Fact]
        public async Task CaseDifferentMessageIds_RemainDistinct()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync("<Case@example.com>"u8.ToArray(), LocatorTestSupport.Group("alt.test"), 3, 10);
            await store.UpsertAsync("<case@example.com>"u8.ToArray(), LocatorTestSupport.Group("alt.test"), 3, 11);
            Assert.Equal(10UL, store.Lookup("<Case@example.com>"u8)[0].ArticleNumber);
            Assert.Equal(11UL, store.Lookup("<case@example.com>"u8)[0].ArticleNumber);
        }

        [Fact]
        public async Task UnsignedArticleNumberBoundaries_SurviveReopen()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var aboveSigned = LocatorTestSupport.MessageId("above-signed");
            var max = LocatorTestSupport.MessageId("ulong-max");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(aboveSigned, LocatorTestSupport.Group("alt.test"), 3, (ulong)long.MaxValue + 1);
                await store.UpsertAsync(max, LocatorTestSupport.Group("alt.test"), 3, ulong.MaxValue);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal((ulong)long.MaxValue + 1, reopened.Lookup(aboveSigned)[0].ArticleNumber);
            Assert.Equal(ulong.MaxValue, reopened.Lookup(max)[0].ArticleNumber);
        }
    }
}
