using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardLookupTests
    {
        [Fact]
        public async Task Lookup_ReturnsDeterministicMembershipOrder()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("order");
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.zzz"), 4, 20);
            await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.mmm"), 5, 30);
            await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.aaa"), 3, 10);
            var found = store.Lookup(messageId);
            Assert.Equal(3, found.Count);
            Assert.True(found[0].Newsgroup.AsSpan().SequenceEqual("alt.aaa"u8));
            Assert.Equal(10UL, found[0].ArticleNumber);
            Assert.True(found[1].Newsgroup.AsSpan().SequenceEqual("alt.mmm"u8));
            Assert.Equal(30UL, found[1].ArticleNumber);
            Assert.True(found[2].Newsgroup.AsSpan().SequenceEqual("alt.zzz"u8));
        }

        [Fact]
        public async Task Lookup_ReturnsIndependentIdentityCopies()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("copy");
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            var first = store.Lookup(messageId);
            first[0].MessageId[1] ^= 0x20;
            first[0].Newsgroup[0] ^= 0x20;
            var second = store.Lookup(messageId);
            Assert.True(second[0].MessageId.AsSpan().SequenceEqual(messageId));
            Assert.True(second[0].Newsgroup.AsSpan().SequenceEqual("alt.test"u8));
            Assert.False(ReferenceEquals(first[0].MessageId, second[0].MessageId));
        }

        [Fact]
        public async Task Recovery_RebuildsMessageIdIndexWithoutChangingIdentity()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("recover-index");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.binaries"), 4, 20);
                await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var found = reopened.Lookup(messageId);
            Assert.Equal(2, found.Count);
            Assert.True(found[0].Newsgroup.AsSpan().SequenceEqual("alt.binaries"u8));
            Assert.True(found[1].Newsgroup.AsSpan().SequenceEqual("alt.test"u8));
            Assert.Empty(reopened.Lookup(LocatorTestSupport.MessageId("missing")));
        }

        [Fact]
        public async Task HashCollision_ReturnsOnlyTheExactMessageId()
        {
            var first = LocatorTestSupport.MessageId("lookup-collision-a");
            byte[]? second = null;
            var bucket = LocatorHash.BucketId(first);
            for (var i = 0; i < 200_000; i++)
            {
                var candidate = LocatorTestSupport.MessageId("lookup-collision-b-" + i);
                if (!first.AsSpan().SequenceEqual(candidate) && LocatorHash.BucketId(candidate) == bucket)
                {
                    second = candidate;
                    break;
                }
            }

            Assert.NotNull(second);
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(first, LocatorTestSupport.Group("alt.test"), 3, 10);
            await store.UpsertAsync(second, LocatorTestSupport.Group("alt.other"), 4, 11);
            var found = store.Lookup(first);
            Assert.Single(found);
            Assert.True(found[0].MessageId.AsSpan().SequenceEqual(first));
            Assert.Equal(10UL, found[0].ArticleNumber);
        }
    }
}
