using System.Collections.Concurrent;
using System.Text;
using VectorNNTPD.Common.Articles.DateParser;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Membership;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.Fixtures
{
    /// <summary>
    /// Commits one numbered catalogue membership for tests that no longer use OverviewDB local allocation.
    /// </summary>
    internal static class NumberedMembershipCommit
    {
        private static readonly ConcurrentDictionary<string, ulong> Numbers = new(StringComparer.Ordinal);
        private static long _next;

        internal static ulong NumberFor(string group, string messageId) =>
            Numbers.GetOrAdd(group + "\0" + messageId, static _ => (ulong)Interlocked.Increment(ref _next));

        internal static async Task<OverviewMembershipRpcResponse> CommitAsync(
            OverviewStore store,
            IOverviewDbPlacementCatalogue catalogue,
            IOverviewLocatorPublisher locator,
            int serverId,
            ulong partitionId,
            ulong generation,
            ulong producerId,
            ulong producerSeq,
            byte[] newsgroup,
            OverviewArticleV1 article,
            ulong articleNumber,
            CancellationToken cancellationToken)
        {
            if (articleNumber == 0)
            {
                return Fail(OverviewMembershipPublishStatus.InvalidAssignment, partitionId, generation, "Live catalogue ingest requires a NumberingService article number.");
            }

            if (!NewsDateParser.TryGetCanonicalUtc(article.Date, out var utc, out _))
            {
                return Fail(OverviewMembershipPublishStatus.InvalidAssignment, partitionId, generation, "Overview Date is not a canonical UTC timestamp.");
            }

            var live = await catalogue.GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId != serverId)
            {
                return Fail(OverviewMembershipPublishStatus.OwnershipMismatch, partitionId, generation, "Local server is not the recorded partition owner.");
            }

            var sealedDrain = live.State == OverviewDbPartitionState.Sealed && generation != 0 && generation <= live.Generation;
            if (live.Generation != generation && !sealedDrain)
            {
                return Fail(OverviewMembershipPublishStatus.GenerationMismatch, partitionId, generation, "Frozen membership generation is stale.");
            }

            var partition = await store.GetPartitionAsync(partitionId).ConfigureAwait(false);
            if (!partition.IsPublished)
            {
                await partition.FinaliseAsync().ConfigureAwait(false);
            }

            var existing = partition.TryGetByMessageId(newsgroup, article.MessageId);
            if (existing is not null)
            {
                if (existing.Record.ArticleNumber != articleNumber)
                {
                    return Fail(OverviewMembershipPublishStatus.InvalidAssignment, partitionId, generation, "Catalogue membership already stores a different article number for this identity.");
                }

                var assignment = partition.TryGetMembershipAssignment(newsgroup, article.MessageId);
                if (assignment is not null
                    && (assignment.ProducerId != producerId || assignment.ProducerSeq != producerSeq))
                {
                    return new OverviewMembershipRpcResponse
                    {
                        Status = (byte)OverviewMembershipPublishStatus.AssignmentConflict,
                        PartitionId = partitionId,
                        Generation = live.Generation,
                        ArticleNumber = existing.Record.ArticleNumber,
                        ProducerSeq = assignment.ProducerSeq,
                        FailureReason = "Frozen producer assignment does not match the original membership.",
                    };
                }

                var locatorExisting = await locator.UpsertConfirmAsync(
                        article.MessageId,
                        newsgroup,
                        partitionId,
                        existing.Record.ArticleNumber,
                        cancellationToken)
                    .ConfigureAwait(false);
                if (!locatorExisting.Durable)
                {
                    return Fail(OverviewMembershipPublishStatus.Indeterminate, partitionId, generation, locatorExisting.FailureReason ?? "Locator confirmation failed.");
                }

                return new OverviewMembershipRpcResponse
                {
                    Status = (byte)OverviewMembershipPublishStatus.AlreadyPresent,
                    PartitionId = partitionId,
                    Generation = live.Generation,
                    ArticleNumber = existing.Record.ArticleNumber,
                    ProducerSeq = assignment?.ProducerSeq ?? producerSeq,
                };
            }

            var occupied = partition.TryGetByArticleNumber(newsgroup, articleNumber);
            if (occupied is not null && !occupied.Record.MessageId.AsSpan().SequenceEqual(article.MessageId))
            {
                return Fail(OverviewMembershipPublishStatus.InvalidAssignment, partitionId, generation, "Catalogue article number is already occupied by a different Message-ID.");
            }

            var nextSeq = partition.GetNextProducerSeq(producerId);
            await partition.IngestAsync(
                    new IngestionBatch
                    {
                        ProducerId = producerId,
                        FirstProducerSeq = nextSeq,
                        Records =
                        [
                            new IngestionRecord
                            {
                                SourceKind = SourceKind.Live,
                                DateMode = DateMode.Canonical,
                                CanonicalUtc = new DateTimeOffset(DateTime.SpecifyKind(utc, DateTimeKind.Utc)).ToUnixTimeSeconds(),
                                Bytes = article.Bytes,
                                Lines = article.Lines,
                                ProducerSeq = nextSeq,
                                MessageId = article.MessageId,
                                Subject = article.Subject,
                                From = article.From,
                                References = article.References,
                                DateRaw = [],
                                Newsgroups = [newsgroup],
                                ArticleNumber = articleNumber,
                            },
                        ],
                    },
                    cancellationToken)
                .ConfigureAwait(false);

            var written = partition.TryGetByMessageId(newsgroup, article.MessageId);
            if (written is null || written.Record.ArticleNumber != articleNumber)
            {
                return Fail(OverviewMembershipPublishStatus.Indeterminate, partitionId, generation, "Catalogue commit did not store the NumberingService article number.");
            }

            var confirmed = await locator.UpsertConfirmAsync(
                    article.MessageId,
                    newsgroup,
                    partitionId,
                    articleNumber,
                    cancellationToken)
                .ConfigureAwait(false);
            if (!confirmed.Durable)
            {
                return Fail(OverviewMembershipPublishStatus.Indeterminate, partitionId, generation, confirmed.FailureReason ?? "Locator confirmation failed.");
            }

            return new OverviewMembershipRpcResponse
            {
                Status = (byte)OverviewMembershipPublishStatus.Durable,
                PartitionId = partitionId,
                Generation = live.Generation,
                ArticleNumber = articleNumber,
                ProducerSeq = nextSeq,
            };
        }

        private static OverviewMembershipRpcResponse Fail(
            OverviewMembershipPublishStatus status,
            ulong partitionId,
            ulong generation,
            string reason) =>
            new()
            {
                Status = (byte)status,
                PartitionId = partitionId,
                Generation = generation,
                FailureReason = reason,
            };

        internal static byte[] GroupOctets(string group) => Encoding.ASCII.GetBytes(group);

        /// <summary>
        /// Records NumberingService article numbers on unresolved journal memberships before catalogue publication.
        /// </summary>
        internal static void AllocateJournalMemberships(OverviewPublisherJournal journal, ulong logicalSeq)
        {
            var logical = journal.GetLogical(logicalSeq)
                ?? throw new InvalidOperationException("Logical journal entry is missing.");
            var article = OverviewArticleV1Codec.Decode(logical.Payload);
            var messageId = Encoding.ASCII.GetString(article.MessageId);
            var memberships = journal.GetMemberships(logicalSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                if (memberships[i].ArticleNumber != 0)
                {
                    continue;
                }

                journal.RecordMembershipAllocated(
                    logicalSeq,
                    memberships[i].Newsgroup,
                    NumberFor(Encoding.ASCII.GetString(memberships[i].Newsgroup), messageId));
            }
        }
    }
}
