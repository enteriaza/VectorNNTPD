using System.Text;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    internal sealed class FanOutTestSupport : IAsyncDisposable
    {
        private FanOutTestSupport(string root, InMemoryOverviewDbPlacementCatalogue catalogue)
        {
            Root = root;
            Catalogue = catalogue;
        }

        public string Root { get; }

        public InMemoryOverviewDbPlacementCatalogue Catalogue { get; }

        public OverviewMembershipFanOut FanOut { get; private set; } = null!;

        public Dictionary<int, OverviewStore> Stores { get; } = [];

        public static async Task<FanOutTestSupport> CreateAsync(
            params (ulong NewsgroupId, string Name, ulong PartitionId, int ServerId, ulong GrantSize)[] groups)
        {
            var root = Path.Combine(Path.GetTempPath(), "overviewdb-fanout-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var support = new FanOutTestSupport(root, new InMemoryOverviewDbPlacementCatalogue(1));
            foreach (var group in groups)
            {
                var owner = group.ServerId == 1 ? support.Catalogue : support.Catalogue.ForServer(group.ServerId);
                await owner.CreateNewsgroupWithTailAsync(
                    group.NewsgroupId,
                    Encoding.ASCII.GetBytes(group.Name),
                    group.PartitionId,
                    group.GrantSize);
                if (!support.Stores.ContainsKey(group.ServerId))
                {
                    support.Stores[group.ServerId] = await support.OpenStoreAsync(group.ServerId);
                }
            }

            support.FanOut = new OverviewMembershipFanOut(support.Catalogue, support.Stores);
            return support;
        }

        private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, ulong> ArticleNumbers = new(StringComparer.Ordinal);
        private static long _nextArticleNumber;

        public static ulong Number(string messageId, string group) =>
            ArticleNumbers.GetOrAdd(
                messageId + "\0" + group.ToLowerInvariant(),
                static _ => (ulong)System.Threading.Interlocked.Increment(ref _nextArticleNumber));

        public static OverviewLogicalArticle Article(string messageId, params string[] groups)
        {
            var names = new byte[groups.Length][];
            var numbers = new ulong[groups.Length];
            for (var i = 0; i < groups.Length; i++)
            {
                names[i] = Encoding.ASCII.GetBytes(groups[i]);
                numbers[i] = Number(messageId, groups[i]);
            }

            return new OverviewLogicalArticle
            {
                MessageId = Encoding.ASCII.GetBytes(messageId),
                Newsgroups = names,
                Subject = "subject"u8.ToArray(),
                From = "a@b.c"u8.ToArray(),
                References = "refs"u8.ToArray(),
                CanonicalUtc = 1798027200,
                Bytes = 100,
                Lines = 2,
                ArticleNumbers = numbers,
            };
        }

        public async Task ReopenAllAsync()
        {
            var serverIds = new int[Stores.Count];
            Stores.Keys.CopyTo(serverIds, 0);
            foreach (var serverId in serverIds)
            {
                await Stores[serverId].DisposeAsync();
                Stores[serverId] = await OpenStoreAsync(serverId);
            }

            FanOut = new OverviewMembershipFanOut(Catalogue, Stores);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var store in Stores.Values)
            {
                await store.DisposeAsync();
            }

            try
            {
                Directory.Delete(Root, recursive: true);
            }
            catch (IOException)
            {
            }
        }

        private Task<OverviewStore> OpenStoreAsync(int serverId)
        {
            var owner = serverId == 1 ? Catalogue : Catalogue.ForServer(serverId);
            return OverviewStore.OpenAsync(
                Path.Combine(Root, "server-" + serverId),
                new PartitionOptions
                {
                    Directory = Root,
                    Placement = owner,
                    MaxPendingRecords = 1,
                    CommitInterval = TimeSpan.Zero,
                });
        }
    }
}
