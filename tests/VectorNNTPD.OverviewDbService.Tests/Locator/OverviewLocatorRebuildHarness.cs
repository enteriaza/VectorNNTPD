using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    internal sealed class OverviewLocatorRebuildHarness : IAsyncDisposable
    {
        private OverviewLocatorRebuildHarness(
            string directory,
            InMemoryOverviewDbPlacementCatalogue catalogue,
            IHost host,
            ulong startingArticleNumber)
        {
            Directory = directory;
            Catalogue = catalogue;
            Host = host;
            _nextArticleNumber = startingArticleNumber == 0 ? 1UL : startingArticleNumber;
            Lookup = host.Services.GetRequiredService<IOverviewMessageIdLookup>();
            Rebuild = (OverviewLocatorRebuild)host.Services.GetRequiredService<IOverviewLocatorRebuild>();
            ShardHost = host.Services.GetRequiredService<LocatorShardHost>();
            Endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
        }

        public string Directory { get; }

        public InMemoryOverviewDbPlacementCatalogue Catalogue { get; }

        public IHost Host { get; }

        public IOverviewMessageIdLookup Lookup { get; }

        public OverviewLocatorRebuild Rebuild { get; }

        public LocatorShardHost ShardHost { get; }

        public string Endpoint { get; }

        private ulong _nextArticleNumber;

        public static Task<OverviewLocatorRebuildHarness> CreateAsync(
            (string Name, ulong NewsgroupId, ulong PartitionId)[] groups) =>
            CreateAsync(groups, startingArticleNumber: 1);

        public static async Task<OverviewLocatorRebuildHarness> CreateAsync(
            (string Name, ulong NewsgroupId, ulong PartitionId)[] groups,
            ulong startingArticleNumber)
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            foreach (var group in groups)
            {
                await catalogue.CreateNewsgroupWithTailAsync(
                    group.NewsgroupId,
                    Encoding.ASCII.GetBytes(group.Name),
                    group.PartitionId,
                    8);
                if (startingArticleNumber != 1)
                {
                    catalogue.SetNextUnallocated(group.NewsgroupId, startingArticleNumber);
                }
            }

            var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
            builder.Services.RemoveAll<IOverviewDbPlacementCatalogue>();
            builder.Services.AddSingleton<IOverviewDbPlacementCatalogue>(catalogue);
            var host = builder.Build();
            await host.StartAsync();
            return new OverviewLocatorRebuildHarness(directory, catalogue, host, startingArticleNumber);
        }

        public async Task<ulong> PublishAsync(string messageId, string group, ulong partitionId, ulong producerSeq)
        {
            var response = await TryPublishAsync(messageId, group, partitionId, producerSeq);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, response.Status);
            return response.ArticleNumber;
        }

        public async Task<OverviewMembershipRpcResponse> TryPublishAsync(
            string messageId,
            string group,
            ulong partitionId,
            ulong producerSeq)
        {
            var live = await Catalogue.GetPartitionAsync(partitionId);
            var store = Host.Services.GetRequiredService<OverviewStoreHolder>().Store;
            var locator = Host.Services.GetRequiredService<IOverviewLocatorPublisher>();
            return await NumberedMembershipCommit.CommitAsync(
                store,
                Catalogue,
                locator,
                1,
                partitionId,
                live.Generation,
                7,
                producerSeq,
                Encoding.ASCII.GetBytes(group),
                Decode(messageId, group),
                _nextArticleNumber == ulong.MaxValue ? ulong.MaxValue : _nextArticleNumber++,
                CancellationToken.None);
        }

        public async Task<ulong> ShardForAsync(string messageId) =>
            await Catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(Encoding.ASCII.GetBytes(messageId)));

        public async ValueTask DisposeAsync()
        {
            await Host.StopAsync();
            Host.Dispose();
            try
            {
                System.IO.Directory.Delete(Directory, recursive: true);
            }
            catch (IOException)
            {
            }
        }

        private static OverviewArticleV1 Decode(string messageId, string group)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + group + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: rebuild\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            var journalDir = Path.Combine(Path.GetTempPath(), "overviewdb-rebuild-" + Guid.NewGuid().ToString("N"));
            System.IO.Directory.CreateDirectory(journalDir);
            try
            {
                using var journal = OverviewPublisherJournal.Open(journalDir);
                var entry = journal.Append(created.Record);
                return OverviewArticleV1Codec.Decode(entry.Payload);
            }
            finally
            {
                System.IO.Directory.Delete(journalDir, recursive: true);
            }
        }
    }

    internal sealed class ActionObserver : ILocatorRebuildObserver
    {
        private readonly LocatorRebuildCheckpoint _checkpoint;
        private readonly Func<Task> _action;

        public ActionObserver(LocatorRebuildCheckpoint checkpoint, Func<Task> action)
        {
            _checkpoint = checkpoint;
            _action = action;
        }

        public Task OnCheckpointAsync(LocatorRebuildCheckpoint checkpoint, CancellationToken cancellationToken) =>
            checkpoint == _checkpoint ? _action() : Task.CompletedTask;
    }

    internal sealed class CheckpointObserver : ILocatorRebuildObserver
    {
        private readonly LocatorRebuildCheckpoint _checkpoint;
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _resume = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly bool _fail;

        public CheckpointObserver(LocatorRebuildCheckpoint checkpoint, bool fail = true)
        {
            _checkpoint = checkpoint;
            _fail = fail;
        }

        public Task Reached => _reached.Task;

        public void Resume() => _resume.TrySetResult();

        public async Task OnCheckpointAsync(LocatorRebuildCheckpoint checkpoint, CancellationToken cancellationToken)
        {
            if (checkpoint != _checkpoint)
            {
                return;
            }

            _reached.TrySetResult();
            if (_fail)
            {
                throw new IOException("Injected rebuild interruption.");
            }

            await _resume.Task.WaitAsync(cancellationToken);
        }
    }
}
