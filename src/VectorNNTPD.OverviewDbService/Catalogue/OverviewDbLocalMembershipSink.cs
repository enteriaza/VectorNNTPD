using VectorNNTPD.Common.Articles.DateParser;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Local OverviewDB adapter for the publisher membership sink.
    /// </summary>
    /// <remarks>
    /// This adapter is the in-process reconciliation surface used by tests and local tools.
    /// Production Reader/Transit publication uses the remote membership RPC.
    /// Lookup distinguishes confirmed absence from catalogue or partition unavailability.
    /// </remarks>
    internal sealed class OverviewDbLocalMembershipSink : IOverviewDbMembershipSink
    {
        private readonly OverviewMembershipFanOut _fanOut;

        /// <summary>Creates an adapter over one local fan-out publisher.</summary>
        /// <param name="fanOut">Catalogue-backed membership fan-out.</param>
        public OverviewDbLocalMembershipSink(OverviewMembershipFanOut fanOut)
        {
            ArgumentNullException.ThrowIfNull(fanOut);
            _fanOut = fanOut;
        }

        /// <inheritdoc />
        public async Task<OverviewMembershipTarget> ResolveTargetAsync(
            byte[] newsgroup,
            CancellationToken cancellationToken = default)
        {
            var target = await _fanOut.ResolveTargetAsync(newsgroup, cancellationToken).ConfigureAwait(false);
            return new OverviewMembershipTarget
            {
                NewsgroupId = target.NewsgroupId,
                PartitionId = target.PartitionId,
                ServerId = target.ServerId,
                Generation = target.Generation,
            };
        }

        /// <inheritdoc />
        public Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default) =>
            _fanOut.AssignProducerSequenceAsync(partitionId, producerId, producerSeq, generation, cancellationToken);

        /// <inheritdoc />
        public async Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
            byte[] newsgroup,
            byte[] messageId,
            ulong partitionId = 0,
            ulong generation = 0,
            CancellationToken cancellationToken = default)
        {
            try
            {
                var hit = await _fanOut.TryGetMembershipAsync(newsgroup, messageId, cancellationToken, partitionId)
                    .ConfigureAwait(false);
                if (hit is null)
                {
                    return OverviewMembershipLookupResult.Absent();
                }

                if (hit.ProducerSeq == 0)
                {
                    return OverviewMembershipLookupResult.Fail(
                        OverviewMembershipLookupStatus.Indeterminate,
                        "Durable membership has no recorded producer assignment.");
                }

                return OverviewMembershipLookupResult.Present(new OverviewMembershipLookup
                {
                    PartitionId = hit.PartitionId,
                    ArticleNumber = hit.ArticleNumber,
                    ProducerSeq = hit.ProducerSeq,
                });
            }
            catch (OverviewDbPlacementException ex)
            {
                return OverviewMembershipLookupResult.Fail(
                    OverviewMembershipLookupStatus.CatalogueUnavailable,
                    ex.Message);
            }
            catch (OverviewStoreException ex)
            {
                return OverviewMembershipLookupResult.Fail(
                    OverviewMembershipLookupStatus.PartitionUnavailable,
                    ex.Message);
            }
        }

        /// <inheritdoc />
        public async Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
            OverviewMembershipPublishRequest request,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(request);
            if (!NewsDateParser.TryGetCanonicalUtc(request.Article.Date, out var utc, out _))
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.InvalidAssignment,
                    FailureReason = "Overview Date is not a canonical UTC timestamp.",
                };
            }

            var article = new OverviewLogicalArticle
            {
                MessageId = request.Article.MessageId,
                Newsgroups = [request.Newsgroup],
                Subject = request.Article.Subject,
                From = request.Article.From,
                References = request.Article.References,
                CanonicalUtc = new DateTimeOffset(DateTime.SpecifyKind(utc, DateTimeKind.Utc)).ToUnixTimeSeconds(),
                Bytes = request.Article.Bytes,
                Lines = request.Article.Lines,
                ArticleNumbers = [request.ArticleNumber],
            };
            var result = await _fanOut.PublishFrozenAsync(
                article,
                request.Newsgroup,
                request.ProducerId,
                request.ProducerSeq,
                request.PartitionId,
                request.Generation,
                cancellationToken).ConfigureAwait(false);
            return MapPublish(result);
        }

        private static OverviewMembershipPublishOutcome MapPublish(OverviewMembershipResult result)
        {
            if (result.State is OverviewMembershipState.Durable)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.Durable,
                    ArticleNumber = result.ArticleNumber,
                    ProducerSeq = result.ProducerSeq,
                };
            }

            if (result.State is OverviewMembershipState.AlreadyPresent)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.AlreadyPresent,
                    ArticleNumber = result.ArticleNumber,
                    ProducerSeq = result.ProducerSeq,
                };
            }

            var reason = result.FailureReason ?? "Membership publication did not become durable.";
            var status = OverviewMembershipPublishStatus.Indeterminate;
            if (reason.Contains("generation is stale", StringComparison.OrdinalIgnoreCase))
            {
                status = OverviewMembershipPublishStatus.GenerationMismatch;
            }
            else if (reason.Contains("unreachable", StringComparison.OrdinalIgnoreCase)
                || reason.Contains("unavailable", StringComparison.OrdinalIgnoreCase))
            {
                status = OverviewMembershipPublishStatus.PartitionUnavailable;
            }
            else if (reason.Contains("exhausted", StringComparison.OrdinalIgnoreCase))
            {
                status = OverviewMembershipPublishStatus.GrantExhausted;
            }

            return new OverviewMembershipPublishOutcome
            {
                Status = status,
                FailureReason = reason,
            };
        }
    }
}
