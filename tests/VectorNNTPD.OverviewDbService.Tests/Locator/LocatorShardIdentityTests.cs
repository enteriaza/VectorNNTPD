using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardIdentityTests
    {
        [Fact]
        public async Task LookupResults_CannotMutateStoredIdentity()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("alias");
            var group = LocatorTestSupport.Group("alt.test");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(messageId, group, 3, 10);
                var found = Assert.Single(store.Lookup(messageId));
                var mutatedMessageId = found.MessageId;
                var mutatedNewsgroup = found.Newsgroup;
                mutatedMessageId[1] = mutatedMessageId[1] == (byte)'x' ? (byte)'y' : (byte)'x';
                mutatedNewsgroup[0] = mutatedNewsgroup[0] == (byte)'x' ? (byte)'y' : (byte)'x';

                Assert.Single(store.Lookup(messageId));
                Assert.Empty(store.Lookup(mutatedMessageId));
                Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await store.UpsertAsync(messageId, group, 3, 10));
                var conflict = await Assert.ThrowsAsync<LocatorShardException>(
                    () => store.UpsertAsync(messageId, group, 4, 10).AsTask());
                Assert.Contains("conflict", conflict.Message, StringComparison.OrdinalIgnoreCase);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var recovered = Assert.Single(reopened.Lookup(messageId));
            Assert.Equal(messageId, recovered.MessageId);
            Assert.Equal(group, recovered.Newsgroup);
            Assert.Equal(3UL, recovered.PartitionId);
            Assert.Equal(10UL, recovered.ArticleNumber);
        }

        [Fact]
        public async Task MutatingCallerOwnedUpsertArrays_DoesNotChangeStoredIdentity()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("caller");
            var group = LocatorTestSupport.Group("alt.test");
            var originalMessageId = messageId.ToArray();
            var originalGroup = group.ToArray();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(messageId, group, 3, 10);
            messageId[1] = messageId[1] == (byte)'x' ? (byte)'y' : (byte)'x';
            group[0] = group[0] == (byte)'x' ? (byte)'y' : (byte)'x';

            var found = Assert.Single(store.Lookup(originalMessageId));
            Assert.Equal(originalMessageId, found.MessageId);
            Assert.Equal(originalGroup, found.Newsgroup);
            Assert.Empty(store.Lookup(messageId));
            Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await store.UpsertAsync(originalMessageId, originalGroup, 3, 10));
        }
    }
}
