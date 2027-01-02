using Microsoft.Extensions.DependencyInjection;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Tests.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class OverviewPartitionMembershipListTests
    {
        [Fact]
        public async Task ListMemberships_ReturnsDurableAssignments()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var article = await harness.PublishAsync("<list@example.com>", "alt.test", 21, 1);
            var store = harness.Host.Services.GetRequiredService<VectorNNTPD.OverviewDbService.Hosting.OverviewStoreHolder>().Store;
            var partition = await store.GetPartitionAsync(21);
            var memberships = partition.ListMemberships();
            var membership = Assert.Single(memberships);
            Assert.Equal(article, membership.ArticleNumber);
            Assert.True(membership.MessageId.AsSpan().SequenceEqual("<list@example.com>"u8));
            Assert.True(membership.Newsgroup.AsSpan().SequenceEqual("alt.test"u8));
            Assert.Equal(21UL, partition.PartitionId);
        }
    }
}
