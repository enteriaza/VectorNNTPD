using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Measurement sink that drives the production publisher journal against the live catalogue and OVDM listener.
    /// </summary>
    /// <remarks>
    /// This type does not change publication semantics. Durable success still requires the partition owner's
    /// locator-confirmed ACK. Transport completion is never treated as durability.
    /// </remarks>
    internal sealed class OverviewDbD6MembershipSink : IOverviewDbMembershipSink
    {
        private readonly MySqlOverviewDbPlacementCatalogue _catalogue;
        private readonly OverviewMembershipRpcClient _client;

        /// <summary>Creates a sink over one live catalogue and membership RPC client.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="client">Membership RPC client.</param>
        public OverviewDbD6MembershipSink(MySqlOverviewDbPlacementCatalogue catalogue, OverviewMembershipRpcClient client)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(client);
            _catalogue = catalogue;
            _client = client;
        }

        /// <inheritdoc />
        public async Task<OverviewMembershipTarget> ResolveTargetAsync(
            byte[] newsgroup,
            CancellationToken cancellationToken = default)
        {
            var group = await _catalogue.GetNewsgroupByNameAsync(newsgroup, cancellationToken).ConfigureAwait(false);
            if (group.TailPartitionId is not { } tailId)
            {
                throw new InvalidOperationException("Newsgroup has no writable tail.");
            }

            var tail = await _catalogue.GetPartitionAsync(tailId, cancellationToken).ConfigureAwait(false);
            if (tail.State != OverviewDbPartitionState.Open)
            {
                throw new InvalidOperationException("Target partition is not the writable tail.");
            }

            return new OverviewMembershipTarget
            {
                NewsgroupId = group.NewsgroupId,
                PartitionId = tail.PartitionId,
                ServerId = tail.ServerId,
                Generation = tail.Generation,
            };
        }

        /// <inheritdoc />
        public Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default) =>
            _catalogue.AssignProducerSequenceAsync(partitionId, producerId, producerSeq, generation, cancellationToken);

        /// <inheritdoc />
        public Task<ulong> AssignProducerSequenceRangeAsync(
            ulong partitionId,
            ulong producerId,
            ulong firstProducerSeq,
            ulong lastProducerSeq,
            ulong generation,
            CancellationToken cancellationToken = default) =>
            _catalogue.AssignProducerSequenceRangeAsync(
                partitionId,
                producerId,
                firstProducerSeq,
                lastProducerSeq,
                generation,
                cancellationToken);

        /// <inheritdoc />
        public async Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
            byte[] newsgroup,
            byte[] messageId,
            ulong partitionId = 0,
            ulong generation = 0,
            CancellationToken cancellationToken = default)
        {
            OverviewDbPartitionRecord partition;
            try
            {
                if (partitionId == 0)
                {
                    var target = await ResolveTargetAsync(newsgroup, cancellationToken).ConfigureAwait(false);
                    partitionId = target.PartitionId;
                    generation = target.Generation;
                }

                partition = await _catalogue.GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return OverviewMembershipLookupResult.Fail(
                    OverviewMembershipLookupStatus.CatalogueUnavailable,
                    ex.Message);
            }

            OverviewDbServerRecord server;
            try
            {
                server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return OverviewMembershipLookupResult.Fail(
                    OverviewMembershipLookupStatus.CatalogueUnavailable,
                    ex.Message);
            }

            OverviewMembershipRpcResponse response;
            try
            {
                response = await _client.CallAsync(
                        server.Endpoint,
                        OverviewMembershipRpc.EncodeLookup(
                            newsgroup,
                            messageId,
                            partition.PartitionId,
                            partition.ServerId,
                            generation == 0 ? partition.Generation : generation),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return OverviewMembershipLookupResult.Fail(
                    OverviewMembershipLookupStatus.PartitionUnavailable,
                    ex.Message);
            }

            if (!Enum.IsDefined(typeof(OverviewMembershipLookupStatus), response.Status))
            {
                return OverviewMembershipLookupResult.Fail(
                    OverviewMembershipLookupStatus.Indeterminate,
                    "Membership lookup returned an unrecognised status.");
            }

            var status = (OverviewMembershipLookupStatus)response.Status;
            if (status == OverviewMembershipLookupStatus.Present)
            {
                return OverviewMembershipLookupResult.Present(new OverviewMembershipLookup
                {
                    PartitionId = response.PartitionId == 0 ? partition.PartitionId : response.PartitionId,
                    ArticleNumber = response.ArticleNumber,
                    ProducerSeq = response.ProducerSeq,
                });
            }

            if (status == OverviewMembershipLookupStatus.ConfirmedAbsent)
            {
                return OverviewMembershipLookupResult.Absent();
            }

            return OverviewMembershipLookupResult.Fail(
                status,
                string.IsNullOrWhiteSpace(response.FailureReason) ? status.ToString() : response.FailureReason);
        }

        /// <inheritdoc />
        public async Task<OverviewMembershipLookupResult[]> TryGetMembershipBatchAsync(
            byte[][] newsgroups,
            byte[][] messageIds,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            OverviewDbPartitionRecord partition;
            OverviewDbServerRecord server;
            try
            {
                partition = await _catalogue.GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return FailLookupBatch(newsgroups.Length, OverviewMembershipLookupStatus.CatalogueUnavailable, ex.Message);
            }

            OverviewMembershipRpcResponse[] responses;
            try
            {
                responses = await _client.CallBatchAsync(
                        server.Endpoint,
                        OverviewMembershipRpc.EncodeLookupBatch(
                            partition.PartitionId,
                            partition.ServerId,
                            generation == 0 ? partition.Generation : generation,
                            newsgroups,
                            messageIds),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return FailLookupBatch(newsgroups.Length, OverviewMembershipLookupStatus.PartitionUnavailable, ex.Message);
            }

            return MapLookupBatch(responses, partition.PartitionId);
        }

        /// <inheritdoc />
        public async Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
            OverviewMembershipPublishRequest request,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(request);
            OverviewDbServerRecord server;
            try
            {
                var partition = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken).ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.CatalogueUnavailable,
                    FailureReason = ex.Message,
                };
            }

            OverviewMembershipRpcResponse response;
            try
            {
                response = await _client.CallAsync(
                        server.Endpoint,
                        OverviewMembershipRpc.EncodePublish(request),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.Indeterminate,
                    FailureReason = ex.Message,
                };
            }

            if (!Enum.IsDefined(typeof(OverviewMembershipPublishStatus), response.Status))
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.Indeterminate,
                    FailureReason = "Membership publish returned an unrecognised status.",
                };
            }

            return new OverviewMembershipPublishOutcome
            {
                Status = (OverviewMembershipPublishStatus)response.Status,
                ArticleNumber = response.ArticleNumber,
                ProducerSeq = response.ProducerSeq,
                FailureReason = response.FailureReason,
            };
        }

        /// <inheritdoc />
        public async Task<OverviewMembershipPublishOutcome[]> PublishFrozenBatchAsync(
            OverviewMembershipPublishRequest[] requests,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(requests);
            if (requests.Length == 1)
            {
                return [await PublishFrozenAsync(requests[0], cancellationToken).ConfigureAwait(false)];
            }

            OverviewDbServerRecord server;
            try
            {
                var partition = await _catalogue.GetPartitionAsync(requests[0].PartitionId, cancellationToken).ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return FailBatch(requests.Length, OverviewMembershipPublishStatus.CatalogueUnavailable, ex.Message);
            }

            OverviewMembershipRpcResponse[] responses;
            try
            {
                responses = await _client.CallBatchAsync(
                        server.Endpoint,
                        OverviewMembershipRpc.EncodePublishBatch(requests),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return FailBatch(requests.Length, OverviewMembershipPublishStatus.Indeterminate, ex.Message);
            }

            if (responses.Length != requests.Length)
            {
                return FailBatch(
                    requests.Length,
                    OverviewMembershipPublishStatus.Indeterminate,
                    "Membership publish batch returned an unexpected outcome count.");
            }

            var outcomes = new OverviewMembershipPublishOutcome[responses.Length];
            for (var i = 0; i < responses.Length; i++)
            {
                outcomes[i] = new OverviewMembershipPublishOutcome
                {
                    Status = (OverviewMembershipPublishStatus)responses[i].Status,
                    ArticleNumber = responses[i].ArticleNumber,
                    ProducerSeq = responses[i].ProducerSeq,
                    FailureReason = responses[i].FailureReason,
                };
            }

            return outcomes;
        }

        private static OverviewMembershipLookupResult[] MapLookupBatch(
            OverviewMembershipRpcResponse[] responses,
            ulong partitionId)
        {
            var results = new OverviewMembershipLookupResult[responses.Length];
            for (var i = 0; i < responses.Length; i++)
            {
                var status = (OverviewMembershipLookupStatus)responses[i].Status;
                if (status == OverviewMembershipLookupStatus.Present)
                {
                    results[i] = OverviewMembershipLookupResult.Present(new OverviewMembershipLookup
                    {
                        PartitionId = responses[i].PartitionId == 0 ? partitionId : responses[i].PartitionId,
                        ArticleNumber = responses[i].ArticleNumber,
                        ProducerSeq = responses[i].ProducerSeq,
                    });
                }
                else if (status == OverviewMembershipLookupStatus.ConfirmedAbsent)
                {
                    results[i] = OverviewMembershipLookupResult.Absent();
                }
                else
                {
                    results[i] = OverviewMembershipLookupResult.Fail(
                        status,
                        string.IsNullOrWhiteSpace(responses[i].FailureReason) ? status.ToString() : responses[i].FailureReason!);
                }
            }

            return results;
        }

        private static OverviewMembershipLookupResult[] FailLookupBatch(
            int count,
            OverviewMembershipLookupStatus status,
            string reason)
        {
            var results = new OverviewMembershipLookupResult[count];
            for (var i = 0; i < count; i++)
            {
                results[i] = OverviewMembershipLookupResult.Fail(status, reason);
            }

            return results;
        }

        private static OverviewMembershipPublishOutcome[] FailBatch(
            int count,
            OverviewMembershipPublishStatus status,
            string reason)
        {
            var outcomes = new OverviewMembershipPublishOutcome[count];
            for (var i = 0; i < count; i++)
            {
                outcomes[i] = new OverviewMembershipPublishOutcome
                {
                    Status = status,
                    FailureReason = reason,
                };
            }

            return outcomes;
        }
    }
}
