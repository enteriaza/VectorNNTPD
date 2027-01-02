using System.Diagnostics;
using VectorNNTPD.Common.Articles.DateParser;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Membership
{
    /// <summary>
    /// Applies one membership lookup or frozen ingest on partitions owned by this process.
    /// </summary>
    /// <remarks>
    /// Ownership and generation are read from the MySQL primary on every request.
    /// Durable ingest uses the existing partition writer lock and append fence.
    /// The partition fence is released before the locator write. Success is returned only after
    /// the locator reference is durable and the partition fence has been reconfirmed.
    /// </remarks>
    internal sealed class OverviewMembershipReceiver
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly OverviewStoreHolder _store;
        private readonly IOverviewLocatorPublisher _locator;
        private readonly ILogger _logger;

        /// <summary>Creates a receiver over the live catalogue, recovered store, and locator publisher.</summary>
        public OverviewMembershipReceiver(
            IOverviewDbPlacementCatalogue catalogue,
            OverviewStoreHolder store,
            IOverviewLocatorPublisher locator,
            ILogger logger)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(locator);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _store = store;
            _locator = locator;
            _logger = logger;
        }

        /// <summary>Handles one decoded membership RPC request.</summary>
        public async Task<OverviewMembershipRpcResponse> HandleAsync(
            OverviewMembershipRpcRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            var started = Environment.TickCount64;
            try
            {
                var response = request.Operation == OverviewMembershipRpc.OperationLookup
                    ? await LookupAsync(request, cancellationToken).ConfigureAwait(false)
                    : await PublishAsync(request, cancellationToken).ConfigureAwait(false);
                MembershipLogMessages.RequestCompleted(
                    _logger,
                    request.Operation,
                    Convert.ToHexString(request.MessageId),
                    Convert.ToHexString(request.Newsgroup),
                    request.PartitionId,
                    request.ServerId,
                    request.Generation,
                    response.ArticleNumber,
                    request.ProducerSeq,
                    response.Status,
                    Environment.TickCount64 - started);
                return response;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                MembershipLogMessages.RequestFailed(
                    _logger,
                    ex,
                    request.Operation,
                    Convert.ToHexString(request.MessageId),
                    request.PartitionId,
                    request.Generation);
                return Fail((byte)OverviewMembershipLookupStatus.Indeterminate, request, ex.Message);
            }
        }

        /// <summary>Handles one frozen publish batch and returns a durable outcome per record.</summary>
        /// <param name="request">Decoded publish-batch request.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>One response per batch record. Transport completion is not durable success.</returns>
        public async Task<OverviewMembershipRpcResponse[]> HandleBatchAsync(
            OverviewMembershipRpcRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            var records = request.Records;
            if (records.Length == 0)
            {
                return [Fail((byte)OverviewMembershipPublishStatus.InvalidAssignment, request, "Membership publish batch is empty.")];
            }

            var started = Environment.TickCount64;
            try
            {
                var responses = await PublishBatchAsync(records, cancellationToken).ConfigureAwait(false);
                MembershipLogMessages.RequestCompleted(
                    _logger,
                    OverviewMembershipRpc.OperationPublishBatch,
                    Convert.ToHexString(request.MessageId),
                    Convert.ToHexString(request.Newsgroup),
                    request.PartitionId,
                    request.ServerId,
                    request.Generation,
                    responses[0].ArticleNumber,
                    request.ProducerSeq,
                    responses[0].Status,
                    Environment.TickCount64 - started);
                return responses;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                MembershipLogMessages.RequestFailed(
                    _logger,
                    ex,
                    OverviewMembershipRpc.OperationPublishBatch,
                    Convert.ToHexString(request.MessageId),
                    request.PartitionId,
                    request.Generation);
                var failed = new OverviewMembershipRpcResponse[records.Length];
                for (var i = 0; i < records.Length; i++)
                {
                    failed[i] = Fail((byte)OverviewMembershipPublishStatus.Indeterminate, records[i], ex.Message);
                }

                return failed;
            }
        }

        /// <summary>Handles one lookup batch against a single live partition owner.</summary>
        public async Task<OverviewMembershipRpcResponse[]> HandleLookupBatchAsync(
            OverviewMembershipRpcRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            var records = request.Records;
            var responses = new OverviewMembershipRpcResponse[records.Length];
            if (records.Length == 0)
            {
                return responses;
            }

            var first = records[0];
            for (var i = 1; i < records.Length; i++)
            {
                if (records[i].PartitionId != first.PartitionId
                    || records[i].ServerId != first.ServerId
                    || records[i].Generation != first.Generation)
                {
                    for (var r = 0; r < records.Length; r++)
                    {
                        responses[r] = await LookupAsync(records[r], cancellationToken).ConfigureAwait(false);
                    }

                    return responses;
                }
            }

            var ownership = await ValidateOwnershipAsync(first, requireOpen: false, cancellationToken)
                .ConfigureAwait(false);
            if (ownership.Failure is not null)
            {
                for (var i = 0; i < records.Length; i++)
                {
                    responses[i] = ownership.Failure;
                }

                return responses;
            }

            var live = ownership.Partition!;
            OverviewPartition partition;
            try
            {
                partition = await _store.Store.GetPartitionAsync(first.PartitionId).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewStoreException or InvalidOperationException or IOException or OverviewDbPlacementException)
            {
                var failed = Fail((byte)OverviewMembershipLookupStatus.PartitionUnavailable, first, ex.Message);
                for (var i = 0; i < records.Length; i++)
                {
                    responses[i] = failed;
                }

                return responses;
            }

            var drain = await partition.TryCompleteDrainAsync().ConfigureAwait(false);
            await LogDrainEvaluationAsync(partition, first, drain, cancellationToken).ConfigureAwait(false);
            for (var i = 0; i < records.Length; i++)
            {
                responses[i] = LookupOnPartition(records[i], live, partition);
            }

            return responses;
        }

        /// <summary>Looks up one membership on an already validated live partition.</summary>
        private static OverviewMembershipRpcResponse LookupOnPartition(
            OverviewMembershipRpcRequest request,
            OverviewDbPartitionRecord live,
            OverviewPartition partition)
        {
            if (request.Newsgroup.Length == 0 || request.MessageId.Length == 0)
            {
                return Fail((byte)OverviewMembershipLookupStatus.Indeterminate, request, "Membership identity is invalid.");
            }

            var hit = partition.TryGetByMessageId(request.Newsgroup, request.MessageId);
            if (hit is null)
            {
                if (!AllowsSealedDrain(live, request)
                    && live.Generation != request.Generation
                    && request.Generation != 0)
                {
                    return Fail(
                        (byte)OverviewMembershipLookupStatus.GenerationMismatch,
                        request,
                        "Frozen membership generation is stale.");
                }

                return new OverviewMembershipRpcResponse
                {
                    Status = (byte)OverviewMembershipLookupStatus.ConfirmedAbsent,
                    PartitionId = request.PartitionId,
                    Generation = live.Generation,
                };
            }

            var assignment = partition.TryGetMembershipAssignment(request.Newsgroup, request.MessageId);
            if (assignment is null)
            {
                return Fail(
                    (byte)OverviewMembershipLookupStatus.Indeterminate,
                    request,
                    "Durable membership has no recorded producer assignment.");
            }

            return new OverviewMembershipRpcResponse
            {
                Status = (byte)OverviewMembershipLookupStatus.Present,
                PartitionId = request.PartitionId,
                Generation = live.Generation,
                ArticleNumber = hit.Record.ArticleNumber,
                ProducerSeq = assignment.ProducerSeq,
            };
        }

        private async Task<OverviewMembershipRpcResponse> LookupAsync(
            OverviewMembershipRpcRequest request,
            CancellationToken cancellationToken)
        {
            var ownership = await ValidateOwnershipAsync(request, requireOpen: false, cancellationToken)
                .ConfigureAwait(false);
            if (ownership.Failure is not null)
            {
                return ownership.Failure;
            }

            var live = ownership.Partition!;
            OverviewPartition partition;
            try
            {
                partition = await _store.Store.GetPartitionAsync(request.PartitionId).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewStoreException or InvalidOperationException or IOException or OverviewDbPlacementException)
            {
                return Fail((byte)OverviewMembershipLookupStatus.PartitionUnavailable, request, ex.Message);
            }

            var drain = await partition.TryCompleteDrainAsync().ConfigureAwait(false);
            await LogDrainEvaluationAsync(partition, request, drain, cancellationToken).ConfigureAwait(false);
            return LookupOnPartition(request, live, partition);
        }

        private async Task<OverviewMembershipRpcResponse> PublishAsync(
            OverviewMembershipRpcRequest request,
            CancellationToken cancellationToken)
        {
            if (request.ProducerId == 0 || request.ProducerSeq == 0)
            {
                return Fail((byte)OverviewMembershipPublishStatus.InvalidAssignment, request, "Frozen producer identity is invalid.");
            }

            if (request.ArticleNumber == 0)
            {
                return Fail(
                    (byte)OverviewMembershipPublishStatus.InvalidAssignment,
                    request,
                    "OverviewDB does not allocate article numbers. Numbered membership requires a NumberingService article number.");
            }

            if (!NewsDateParser.TryGetCanonicalUtc(request.Date, out var utc, out _))
            {
                return Fail((byte)OverviewMembershipPublishStatus.InvalidAssignment, request, "Overview Date is not a canonical UTC timestamp.");
            }

            var ownership = await ValidateOwnershipAsync(request, requireOpen: false, cancellationToken).ConfigureAwait(false);
            if (ownership.Failure is not null)
            {
                return MapLookupFailureToPublish(ownership.Failure);
            }

            var liveOwner = ownership.Partition!;
            if (liveOwner.Generation != request.Generation && !AllowsSealedDrain(liveOwner, request))
            {
                return Fail(
                    (byte)OverviewMembershipPublishStatus.GenerationMismatch,
                    request,
                    "Frozen membership generation is stale.");
            }

            OverviewPartition partition;
            try
            {
                partition = await _store.Store.GetPartitionAsync(request.PartitionId).ConfigureAwait(false);
                if (!partition.IsPublished && liveOwner.State == OverviewDbPartitionState.Open)
                {
                    await partition.FinaliseAsync().ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is OverviewStoreException or InvalidOperationException or IOException or OverviewDbPlacementException)
            {
                return Fail(ClassifyPublishFailure(ex), request, Describe(ex));
            }

            var existing = partition.TryGetByMessageId(request.Newsgroup, request.MessageId);
            if (existing is not null)
            {
                if (existing.Record.ArticleNumber != request.ArticleNumber)
                {
                    return Fail(
                        (byte)OverviewMembershipPublishStatus.InvalidAssignment,
                        request,
                        "Catalogue membership already stores a different article number for this identity.");
                }

                return await ExistingPublishAsync(
                        request,
                        ownership.Partition!.Generation,
                        existing.Record.ArticleNumber,
                        partition,
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            var occupied = partition.TryGetByArticleNumber(request.Newsgroup, request.ArticleNumber);
            if (occupied is not null && !occupied.Record.MessageId.AsSpan().SequenceEqual(request.MessageId))
            {
                return Fail(
                    (byte)OverviewMembershipPublishStatus.InvalidAssignment,
                    request,
                    "Catalogue article number is already occupied by a different Message-ID.");
            }

            try
            {
                await partition.IngestAsync(
                        new Contracts.IngestionBatch
                        {
                            ProducerId = request.ProducerId,
                            FirstProducerSeq = request.ProducerSeq,
                            Records =
                            [
                                new Contracts.IngestionRecord
                                {
                                    SourceKind = Contracts.SourceKind.Live,
                                    DateMode = Contracts.DateMode.Canonical,
                                    CanonicalUtc = new DateTimeOffset(DateTime.SpecifyKind(utc, DateTimeKind.Utc)).ToUnixTimeSeconds(),
                                    Bytes = request.Bytes,
                                    Lines = request.Lines,
                                    ProducerSeq = request.ProducerSeq,
                                    MessageId = request.MessageId,
                                    Subject = request.Subject,
                                    From = request.From,
                                    References = request.References,
                                    DateRaw = [],
                                    Newsgroups = [request.Newsgroup],
                                    ArticleNumber = request.ArticleNumber,
                                },
                            ],
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewStoreException or InvalidOperationException or IOException or OverviewDbPlacementException)
            {
                return Fail(ClassifyPublishFailure(ex), request, Describe(ex));
            }

            var written = partition.TryGetByMessageId(request.Newsgroup, request.MessageId);
            if (written is null || written.Record.ArticleNumber != request.ArticleNumber)
            {
                return Fail(
                    (byte)OverviewMembershipPublishStatus.Indeterminate,
                    request,
                    "Catalogue commit did not store the NumberingService article number.");
            }

            return await ConfirmLocatorAndPartitionAsync(
                    request,
                    partition,
                    request.ArticleNumber,
                    request.ProducerSeq,
                    OverviewMembershipPublishStatus.Durable,
                    cancellationToken)
                .ConfigureAwait(false);
        }


        /// <summary>
        /// Publishes one contiguous new-membership window, or falls back to per-record publish.
        /// </summary>
        /// <remarks>
        /// A batch ACK is returned only after the partition ingest is durable, every locator reference
        /// is durable, and the partition fence is reconfirmed. Mixed retries keep the existing
        /// per-record path so an already-present membership is not ingested again.
        /// </remarks>
        private async Task<OverviewMembershipRpcResponse[]> PublishBatchAsync(
            OverviewMembershipRpcRequest[] records,
            CancellationToken cancellationToken)
        {
            var responses = new OverviewMembershipRpcResponse[records.Length];
            for (var i = 0; i < records.Length; i++)
            {
                responses[i] = await PublishAsync(records[i], cancellationToken).ConfigureAwait(false);
            }

            return responses;
        }

        /// <summary>Logs a sealed-drain evaluation without article content.</summary>
        private async Task LogDrainEvaluationAsync(
            OverviewPartition partition,
            OverviewMembershipRpcRequest request,
            OverviewDbDrainEvaluation drain,
            CancellationToken cancellationToken)
        {
            if (drain is not (OverviewDbDrainEvaluation.BlockedSequence
                or OverviewDbDrainEvaluation.BlockedGrant
                or OverviewDbDrainEvaluation.BlockedAmbiguous
                or OverviewDbDrainEvaluation.Complete))
            {
                return;
            }

            var live = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken).ConfigureAwait(false);
            var streams = await _catalogue.GetProducerStreamsAsync(request.PartitionId, cancellationToken)
                .ConfigureAwait(false);
            ulong lastAssigned = 0;
            for (var i = 0; i < streams.Length; i++)
            {
                if (streams[i].ProducerId == request.ProducerId)
                {
                    lastAssigned = streams[i].LastAssignedSeq;
                    break;
                }
            }

            var remainingGrant = live.GrantHigh is { } high && live.NextArticleNumber != 0 && live.NextArticleNumber <= high
                ? high - live.NextArticleNumber + 1UL
                : 0UL;
            var failureReason = drain switch
            {
                OverviewDbDrainEvaluation.BlockedSequence => "Eligible pre-seal sequences remain uncommitted.",
                OverviewDbDrainEvaluation.BlockedGrant => "Eligible work remains and the remaining grant cannot number it.",
                OverviewDbDrainEvaluation.BlockedAmbiguous => "Prepare sidecar or missing membership assignment remains unresolved.",
                _ => string.Empty,
            };
            MembershipLogMessages.DrainEvaluated(
                _logger,
                request.PartitionId,
                live.ServerId,
                live.Generation,
                live.Generation,
                live.DrainState.ToString(),
                drain.ToString(),
                request.ProducerSeq,
                lastAssigned,
                partition.GetLastAcceptedProducerSeq(request.ProducerId),
                remainingGrant,
                failureReason);
        }

        private async Task<OverviewMembershipRpcResponse> ExistingPublishAsync(
            OverviewMembershipRpcRequest request,
            ulong generation,
            ulong articleNumber,
            OverviewPartition partition,
            CancellationToken cancellationToken)
        {
            var assignment = partition.TryGetMembershipAssignment(request.Newsgroup, request.MessageId);
            if (assignment is null)
            {
                return Fail(
                    (byte)OverviewMembershipPublishStatus.Indeterminate,
                    request,
                    "Durable membership has no recorded producer assignment.");
            }

            if (assignment.ProducerId != request.ProducerId || assignment.ProducerSeq != request.ProducerSeq)
            {
                return new OverviewMembershipRpcResponse
                {
                    Status = (byte)OverviewMembershipPublishStatus.AssignmentConflict,
                    PartitionId = request.PartitionId,
                    Generation = generation,
                    ArticleNumber = articleNumber,
                    ProducerSeq = assignment.ProducerSeq,
                    FailureReason = "Frozen producer assignment does not match the original membership.",
                };
            }

            return await ConfirmLocatorAndPartitionAsync(
                    request,
                    partition,
                    articleNumber,
                    assignment.ProducerSeq,
                    OverviewMembershipPublishStatus.AlreadyPresent,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>
        /// Writes or repairs the locator reference, then reconfirms the partition fence before ACK.
        /// </summary>
        /// <remarks>
        /// The partition fence is not held during the locator write. A durable partition record is never
        /// rolled back if the locator write fails. A durable locator record is never rolled back if the
        /// later partition-fence confirmation fails.
        /// </remarks>
        private async Task<OverviewMembershipRpcResponse> ConfirmLocatorAndPartitionAsync(
            OverviewMembershipRpcRequest request,
            OverviewPartition partition,
            ulong articleNumber,
            ulong producerSeq,
            OverviewMembershipPublishStatus successStatus,
            CancellationToken cancellationToken)
        {
            OverviewLocatorPublishResult locator;
            try
            {
                locator = await _locator.UpsertConfirmAsync(
                        request.MessageId,
                        request.Newsgroup,
                        request.PartitionId,
                        articleNumber,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return Fail((byte)OverviewMembershipPublishStatus.Indeterminate, request, Describe(ex));
            }

            if (!locator.Durable)
            {
                return Fail(MapLocatorFailure(locator.Status), request, locator.FailureReason ?? locator.Status.ToString());
            }

            var fenceFailure = await ReconfirmPartitionFenceAsync(request, partition, articleNumber, cancellationToken)
                .ConfigureAwait(false);
            if (fenceFailure is not null)
            {
                return fenceFailure;
            }

            return new OverviewMembershipRpcResponse
            {
                Status = (byte)successStatus,
                PartitionId = request.PartitionId,
                Generation = request.Generation,
                ArticleNumber = articleNumber,
                ProducerSeq = producerSeq,
            };
        }

        /// <summary>
        /// Reacquires the partition fence after the locator write and confirms membership identity.
        /// </summary>
        /// <remarks>
        /// The success path acquires the append fence with the frozen generation, which is itself a live
        /// primary ownership and generation check. A failed acquire falls back to a live partition read so
        /// sealed-drain and classified ownership failures remain fail-closed.
        /// </remarks>
        private async Task<OverviewMembershipRpcResponse?> ReconfirmPartitionFenceAsync(
            OverviewMembershipRpcRequest request,
            OverviewPartition partition,
            ulong articleNumber,
            CancellationToken cancellationToken)
        {
            IOverviewDbAppendFence? fence = null;
            try
            {
                var acquireStarted = Stopwatch.GetTimestamp();
                try
                {
                    fence = await _catalogue.AcquireAppendFenceAsync(
                            request.PartitionId,
                            request.Generation,
                            cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OverviewDbPlacementException)
                {
                    OverviewDbPartitionRecord live;
                    try
                    {
                        var readStarted = Stopwatch.GetTimestamp();
                        live = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken)
                            .ConfigureAwait(false);
                        OverviewMembershipBatchTimings.AddFenceRead(readStarted);
                    }
                    catch (OverviewDbPlacementException readFailure)
                    {
                        return Fail((byte)OverviewMembershipPublishStatus.CatalogueUnavailable, request, readFailure.Message);
                    }

                    if (live.ServerId != _catalogue.LocalServerId)
                    {
                        return Fail(
                            (byte)OverviewMembershipPublishStatus.OwnershipMismatch,
                            request,
                            "Partition fence was lost after the locator write.");
                    }

                    if (live.Generation != request.Generation && !AllowsSealedDrain(live, request))
                    {
                        return Fail(
                            (byte)OverviewMembershipPublishStatus.GenerationMismatch,
                            request,
                            "Partition fence was lost after the locator write.");
                    }

                    if (live.DrainState == OverviewDbDrainState.Complete)
                    {
                        var afterDrain = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken)
                            .ConfigureAwait(false);
                        if (afterDrain.ServerId != _catalogue.LocalServerId)
                        {
                            return Fail(
                                (byte)OverviewMembershipPublishStatus.OwnershipMismatch,
                                request,
                                "Partition fence was lost after the locator write.");
                        }
                    }
                    else if (AllowsSealedDrain(live, request) && live.Generation != request.Generation)
                    {
                        fence = await _catalogue.AcquireAppendFenceAsync(
                                request.PartitionId,
                                live.Generation,
                                cancellationToken)
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        return Fail(
                            (byte)OverviewMembershipPublishStatus.Indeterminate,
                            request,
                            "Partition fence was lost after the locator write.");
                    }
                }

                OverviewMembershipBatchTimings.AddFenceAcquire(acquireStarted);
                if (fence is not null)
                {
                    var confirmStarted = Stopwatch.GetTimestamp();
                    await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                    OverviewMembershipBatchTimings.AddFenceConfirm(confirmStarted);
                }
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or IOException)
            {
                return Fail(ClassifyPublishFailure(ex), request, Describe(ex));
            }
            finally
            {
                if (fence is not null)
                {
                    await fence.DisposeAsync().ConfigureAwait(false);
                }
            }

            var hit = partition.TryGetByMessageId(request.Newsgroup, request.MessageId);
            if (hit is null || hit.Record.ArticleNumber != articleNumber)
            {
                return Fail(
                    (byte)OverviewMembershipPublishStatus.Indeterminate,
                    request,
                    "Partition membership could not be reconfirmed after the locator write.");
            }

            return null;
        }

        private static byte MapLocatorFailure(OverviewLocatorRpcStatus status) =>
            status switch
            {
                OverviewLocatorRpcStatus.CatalogueUnavailable => (byte)OverviewMembershipPublishStatus.CatalogueUnavailable,
                OverviewLocatorRpcStatus.OwnershipMismatch => (byte)OverviewMembershipPublishStatus.OwnershipMismatch,
                OverviewLocatorRpcStatus.GenerationMismatch => (byte)OverviewMembershipPublishStatus.GenerationMismatch,
                OverviewLocatorRpcStatus.Conflict => (byte)OverviewMembershipPublishStatus.AssignmentConflict,
                OverviewLocatorRpcStatus.InvalidRequest => (byte)OverviewMembershipPublishStatus.InvalidAssignment,
                OverviewLocatorRpcStatus.ShardUnavailable or OverviewLocatorRpcStatus.ShardNotWritable
                    => (byte)OverviewMembershipPublishStatus.PartitionUnavailable,
                _ => (byte)OverviewMembershipPublishStatus.Indeterminate,
            };

        private async Task<(OverviewDbPartitionRecord? Partition, OverviewMembershipRpcResponse? Failure)> ValidateOwnershipAsync(
            OverviewMembershipRpcRequest request,
            bool requireOpen,
            CancellationToken cancellationToken)
        {
            if (request.PartitionId == 0
                || request.Newsgroup.Length == 0
                || request.MessageId.Length == 0)
            {
                return (null, Fail((byte)OverviewMembershipLookupStatus.Indeterminate, request, "Membership identity is invalid."));
            }

            OverviewDbPartitionRecord partition;
            try
            {
                partition = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException ex)
            {
                return (null, Fail((byte)OverviewMembershipLookupStatus.CatalogueUnavailable, request, ex.Message));
            }

            if (partition.ServerId != _catalogue.LocalServerId
                || (request.ServerId != 0 && request.ServerId != partition.ServerId))
            {
                return (null, Fail(
                    (byte)OverviewMembershipLookupStatus.OwnershipMismatch,
                    request,
                    "Frozen membership owner does not match the live partition owner."));
            }

            if (requireOpen && partition.State != OverviewDbPartitionState.Open)
            {
                return (null, Fail(
                    (byte)OverviewMembershipLookupStatus.PartitionUnavailable,
                    request,
                    "Partition is not open."));
            }

            return (partition, null);
        }

        /// <summary>
        /// Allows a sealed owner to drain a frozen assignment whose generation predates the seal.
        /// </summary>
        /// <remarks>
        /// Seal increments generation. The publisher keeps the frozen generation. Drain is limited to
        /// the recorded owner of the sealed partition. A later owner change remains an ownership mismatch.
        /// </remarks>
        private static bool AllowsSealedDrain(OverviewDbPartitionRecord partition, OverviewMembershipRpcRequest request) =>
            partition.State == OverviewDbPartitionState.Sealed
            && (request.ServerId == 0 || partition.ServerId == request.ServerId)
            && request.Generation != 0
            && request.Generation <= partition.Generation;

        private static OverviewMembershipRpcResponse MapLookupFailureToPublish(OverviewMembershipRpcResponse lookupFailure)
        {
            var status = lookupFailure.Status switch
            {
                (byte)OverviewMembershipLookupStatus.CatalogueUnavailable => (byte)OverviewMembershipPublishStatus.CatalogueUnavailable,
                (byte)OverviewMembershipLookupStatus.PartitionUnavailable => (byte)OverviewMembershipPublishStatus.PartitionUnavailable,
                (byte)OverviewMembershipLookupStatus.OwnershipMismatch => (byte)OverviewMembershipPublishStatus.OwnershipMismatch,
                (byte)OverviewMembershipLookupStatus.GenerationMismatch => (byte)OverviewMembershipPublishStatus.GenerationMismatch,
                _ => (byte)OverviewMembershipPublishStatus.Indeterminate,
            };
            return new OverviewMembershipRpcResponse
            {
                Status = status,
                PartitionId = lookupFailure.PartitionId,
                Generation = lookupFailure.Generation,
                FailureReason = lookupFailure.FailureReason,
            };
        }

        private static byte ClassifyPublishFailure(Exception error)
        {
            var text = Describe(error);
            if (text.Contains("unavailable", StringComparison.OrdinalIgnoreCase)
                || text.Contains("primary", StringComparison.OrdinalIgnoreCase))
            {
                return (byte)OverviewMembershipPublishStatus.CatalogueUnavailable;
            }

            if (text.Contains("exhausted", StringComparison.OrdinalIgnoreCase)
                || text.Contains("grant", StringComparison.OrdinalIgnoreCase))
            {
                return (byte)OverviewMembershipPublishStatus.GrantExhausted;
            }

            if (text.Contains("generation", StringComparison.OrdinalIgnoreCase)
                || text.Contains("stale", StringComparison.OrdinalIgnoreCase))
            {
                return (byte)OverviewMembershipPublishStatus.GenerationMismatch;
            }

            if (text.Contains("drain is complete", StringComparison.OrdinalIgnoreCase))
            {
                return (byte)OverviewMembershipPublishStatus.DrainComplete;
            }

            if (text.Contains("gap", StringComparison.OrdinalIgnoreCase))
            {
                return (byte)OverviewMembershipPublishStatus.InvalidAssignment;
            }

            if (text.Contains("writable tail", StringComparison.OrdinalIgnoreCase)
                || text.Contains("sealed", StringComparison.OrdinalIgnoreCase)
                || text.Contains("not assigned before", StringComparison.OrdinalIgnoreCase))
            {
                return (byte)OverviewMembershipPublishStatus.PartitionSealed;
            }

            return (byte)OverviewMembershipPublishStatus.Indeterminate;
        }

        private static OverviewMembershipRpcResponse Fail(byte status, OverviewMembershipRpcRequest request, string reason) =>
            new()
            {
                Status = status,
                PartitionId = request.PartitionId,
                Generation = request.Generation,
                FailureReason = reason,
            };

        private static string Describe(Exception error) =>
            error.InnerException is null ? error.Message : error.Message + " " + Describe(error.InnerException);
    }
}
