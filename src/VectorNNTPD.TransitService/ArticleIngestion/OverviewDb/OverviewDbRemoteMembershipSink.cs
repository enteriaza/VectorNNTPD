using VectorNNTPD.Common.Articles.OverviewDb;

namespace VectorNNTPD.TransitService.ArticleIngestion.OverviewDb
{
    /// <summary>
    /// Production membership sink that resolves placement from MySQL and delivers to the owning OverviewDB server.
    /// </summary>
    /// <remarks>
    /// Ownership is read from the live catalogue on every call. An in-process server registry is not used.
    /// Transport completion is not durable membership success.
    /// </remarks>
    internal sealed class OverviewDbRemoteMembershipSink : IOverviewDbMembershipSink
    {
        private readonly OverviewDbPlacementReader _catalogue;
        private readonly OverviewMembershipRpcClient _client;

        /// <summary>Creates a remote sink over the live catalogue and membership RPC client.</summary>
        public OverviewDbRemoteMembershipSink(OverviewDbPlacementReader catalogue, OverviewMembershipRpcClient client)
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
            if (!string.Equals(tail.State, "Open", StringComparison.Ordinal))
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
            OverviewDbPlacementPartition partition;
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

            OverviewDbPlacementServer server;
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
                if (generation != 0
                    && partition.Generation != generation
                    && !AllowsSealedDrain(partition, generation))
                {
                    return OverviewMembershipLookupResult.Fail(
                        OverviewMembershipLookupStatus.GenerationMismatch,
                        "Frozen membership generation is stale.");
                }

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
            OverviewDbPlacementPartition partition;
            OverviewDbPlacementServer server;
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

            var results = new OverviewMembershipLookupResult[responses.Length];
            for (var i = 0; i < responses.Length; i++)
            {
                var status = (OverviewMembershipLookupStatus)responses[i].Status;
                if (status == OverviewMembershipLookupStatus.Present)
                {
                    results[i] = OverviewMembershipLookupResult.Present(new OverviewMembershipLookup
                    {
                        PartitionId = responses[i].PartitionId == 0 ? partition.PartitionId : responses[i].PartitionId,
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

        /// <inheritdoc />
        public async Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
            OverviewMembershipPublishRequest request,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(request);
            OverviewDbPlacementPartition partition;
            OverviewDbPlacementServer server;
            try
            {
                partition = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken).ConfigureAwait(false);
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

            if (partition.ServerId != request.ServerId)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.OwnershipMismatch,
                    FailureReason = "Frozen membership owner does not match the live catalogue owner.",
                };
            }

            if (partition.Generation != request.Generation && !AllowsSealedDrain(partition, request.Generation))
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.GenerationMismatch,
                    FailureReason = "Frozen membership generation is stale. Assignment is preserved.",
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

            if (!Enum.IsDefined(typeof(OverviewMembershipPublishStatus), response.Status)
                && response.Status != (byte)OverviewMembershipLookupStatus.Present)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.Indeterminate,
                    FailureReason = "Membership publish returned an unrecognised status.",
                };
            }

            var status = (OverviewMembershipPublishStatus)response.Status;
            return new OverviewMembershipPublishOutcome
            {
                Status = status,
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

            var first = requests[0];
            OverviewDbPlacementPartition partition;
            OverviewDbPlacementServer server;
            try
            {
                partition = await _catalogue.GetPartitionAsync(first.PartitionId, cancellationToken).ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return FailBatch(requests.Length, OverviewMembershipPublishStatus.CatalogueUnavailable, ex.Message);
            }

            if (partition.ServerId != first.ServerId)
            {
                return FailBatch(
                    requests.Length,
                    OverviewMembershipPublishStatus.OwnershipMismatch,
                    "Frozen membership owner does not match the live catalogue owner.");
            }

            if (partition.Generation != first.Generation && !AllowsSealedDrain(partition, first.Generation))
            {
                return FailBatch(
                    requests.Length,
                    OverviewMembershipPublishStatus.GenerationMismatch,
                    "Frozen membership generation is stale. Assignment is preserved.");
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
                var response = responses[i];
                if (!Enum.IsDefined(typeof(OverviewMembershipPublishStatus), response.Status)
                    && response.Status != (byte)OverviewMembershipLookupStatus.Present)
                {
                    outcomes[i] = new OverviewMembershipPublishOutcome
                    {
                        Status = OverviewMembershipPublishStatus.Indeterminate,
                        FailureReason = "Membership publish returned an unrecognised status.",
                    };
                    continue;
                }

                outcomes[i] = new OverviewMembershipPublishOutcome
                {
                    Status = (OverviewMembershipPublishStatus)response.Status,
                    ArticleNumber = response.ArticleNumber,
                    ProducerSeq = response.ProducerSeq,
                    FailureReason = response.FailureReason,
                };
            }

            return outcomes;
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

        /// <summary>
        /// Allows a frozen retry against a sealed partition whose generation advanced at seal.
        /// </summary>
        private static bool AllowsSealedDrain(OverviewDbPlacementPartition partition, ulong frozenGeneration) =>
            string.Equals(partition.State, "Sealed", StringComparison.Ordinal)
            && frozenGeneration != 0
            && frozenGeneration <= partition.Generation;
    }
}
