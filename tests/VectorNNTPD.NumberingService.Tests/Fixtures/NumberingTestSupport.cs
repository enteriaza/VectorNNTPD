using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>Shared numbering test helpers for directories, overview payloads, and in-memory allocators.</summary>
    internal static class NumberingTestSupport
    {
        /// <summary>
        /// Creates a unique directory under <c>VECTORNNTP_NUMBERING_DATA_DIR</c> when set, otherwise under the temp path.
        /// </summary>
        /// <returns>The created directory path.</returns>
        internal static string CreateTempDirectory()
        {
            var root = Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_DATA_DIR");
            if (string.IsNullOrWhiteSpace(root))
            {
                root = Path.GetTempPath();
            }

            var path = Path.Combine(root, "vectornntp-numbering-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        /// <summary>Encodes a CanonicalV1 overview payload for one Message-ID and group list.</summary>
        /// <param name="messageId">ASCII Message-ID.</param>
        /// <param name="producerSeq">Producer sequence stored on the overview record.</param>
        /// <param name="groups">UTF-8 group names.</param>
        /// <returns>Encoded overview payload bytes.</returns>
        internal static byte[] EncodeOverview(string messageId, ulong producerSeq, params string[] groups)
        {
            var messageIdOctets = Encoding.ASCII.GetBytes(messageId);
            var articleId = new byte[32];
            ArticleId.FromMessageId(messageIdOctets).CopyTo(articleId);
            var canonical = new OverviewCanonicalArticle
            {
                ArticleId = articleId,
                MessageId = messageIdOctets,
                Newsgroups = groups.Select(static group => Encoding.UTF8.GetBytes(group)).ToArray(),
                Subject = "subject"u8.ToArray(),
                From = "poster@example.test"u8.ToArray(),
                Date = "Sun, 06 Nov 1994 08:49:37 +0000"u8.ToArray(),
                References = [],
                Bytes = 128,
                Lines = 4,
            };
            return OverviewArticleV1Codec.Encode(canonical, 1UL, producerSeq);
        }

        /// <summary>Encodes a CanonicalV1 overview payload with producer sequence 1.</summary>
        /// <param name="messageId">ASCII Message-ID.</param>
        /// <param name="groups">UTF-8 group names.</param>
        /// <returns>Encoded overview payload bytes.</returns>
        internal static byte[] EncodeOverview(string messageId, params string[] groups) =>
            EncodeOverview(messageId, 1UL, groups);

        /// <summary>Encodes a one-record NMIB batch for live producer publishes.</summary>
        /// <param name="replyKey">Producer reply routing key.</param>
        /// <param name="messageId">ASCII Message-ID.</param>
        /// <param name="producerSeq">Producer sequence used as both record sequence and overview producer sequence.</param>
        /// <param name="groups">UTF-8 group names.</param>
        /// <returns>Encoded NMIB body.</returns>
        internal static byte[] EncodeNmib(string replyKey, string messageId, ulong producerSeq, params string[] groups)
        {
            var payload = EncodeOverview(messageId, producerSeq, groups);
            return NmibCodec.Encode(
                producerSeq,
                [
                    new NmibRecord
                    {
                        ProducerId = 1,
                        ProducerSeq = producerSeq,
                        ReplyKey = Encoding.ASCII.GetBytes(replyKey),
                        OverviewPayload = payload,
                    },
                ]);
        }

        /// <summary>Creates allocator options sized from <paramref name="rangeSize"/>.</summary>
        /// <param name="rangeSize">Ordinary reservation size. Other range sizes are at least this large or their production defaults.</param>
        /// <returns>Numbering options sufficient for in-memory allocation tests.</returns>
        internal static NumberingOptions CreateAllocatorOptions(ulong rangeSize = 10_000) =>
            new()
            {
                RangeSizeOrdinary = rangeSize,
                RangeSizeModerate = Math.Max(rangeSize, 25_000),
                RangeSizeBusy = Math.Max(rangeSize, 50_000),
                RangeSizeVeryBusy = Math.Max(rangeSize, 100_000),
                RangeReplenishThreshold = Math.Max(1, rangeSize / 5),
                AllocatorPartitionCount = 256,
                CheckpointPartitionCount = 256,
            };

        /// <summary>
        /// Opens an in-memory catalogue, takes ownership, and constructs an allocator with a membership index.
        /// </summary>
        /// <param name="rangeSize">Ordinary reservation size passed to <see cref="CreateAllocatorOptions"/>.</param>
        /// <param name="groups">Known groups registered on the in-memory catalogue.</param>
        /// <returns>The catalogue, lease, allocator, and membership index.</returns>
        internal static async Task<(InMemoryNumberingCatalogue Catalogue, OwnerLease Lease, NumberingAllocator Allocator, MembershipIndex Identities)> OpenAllocatorAsync(
            ulong rangeSize,
            params string[] groups)
        {
            var catalogue = new InMemoryNumberingCatalogue();
            foreach (var group in groups)
            {
                catalogue.AddGroup(group);
            }

            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = OpenMembershipIndex(CreateTempDirectory());
            var allocator = new NumberingAllocator(catalogue, CreateAllocatorOptions(rangeSize), TimeProvider.System, identities);
            allocator.SetLease(lease);
            return (catalogue, lease, allocator, identities);
        }

        /// <summary>Opens a membership index with a small Bloom filter for tests.</summary>
        /// <param name="directory">Data directory that will contain <c>membership.sqlite</c>.</param>
        /// <param name="retention">Optional retention window. Defaults to permanent retention.</param>
        /// <param name="timeProvider">Optional clock. Defaults to <see cref="TimeProvider.System"/>.</param>
        /// <param name="bloomMemoryBytes">Bloom memory budget. Defaults to 1 MiB.</param>
        /// <param name="metrics">Optional membership metrics.</param>
        /// <returns>The opened membership index. The caller owns disposal.</returns>
        internal static MembershipIndex OpenMembershipIndex(
            string directory,
            TimeSpan? retention = null,
            TimeProvider? timeProvider = null,
            long bloomMemoryBytes = 1L * 1024 * 1024,
            VectorNNTPD.NumberingService.Diagnostics.NumberingMetrics? metrics = null) =>
            new(
                directory,
                retention ?? TimeSpan.Zero,
                bloomMemoryBytes,
                0.01,
                1_000,
                timeProvider ?? TimeProvider.System,
                metrics);

        /// <summary>Allocates one overview with producer sequence 1.</summary>
        /// <param name="allocator">Allocator under test.</param>
        /// <param name="messageId">ASCII Message-ID.</param>
        /// <param name="groups">Membership groups.</param>
        /// <returns>The allocation batch.</returns>
        internal static Task<AllocationBatch> AllocateAsync(NumberingAllocator allocator, string messageId, params string[] groups) =>
            AllocateAsync(allocator, messageId, 1UL, groups);

        /// <summary>Allocates one overview through the allocator.</summary>
        /// <param name="allocator">Allocator under test.</param>
        /// <param name="messageId">ASCII Message-ID.</param>
        /// <param name="producerSeq">Producer sequence.</param>
        /// <param name="groups">Membership groups.</param>
        /// <returns>The allocation batch.</returns>
        internal static Task<AllocationBatch> AllocateAsync(NumberingAllocator allocator, string messageId, ulong producerSeq, params string[] groups)
        {
            var payload = EncodeOverview(messageId, producerSeq, groups);
            var overview = OverviewArticleV1Codec.Decode(payload);
            return allocator.AllocateAsync(
                overview.ProducerId,
                overview.ProducerSeq,
                payload,
                overview.Newsgroups,
                overview.MessageId,
                CancellationToken.None);
        }
    }
}
