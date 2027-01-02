using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Validates and applies one <c>OVDL</c> UpsertConfirm or LookupMessageId on a locally owned shard.
    /// </summary>
    /// <remarks>
    /// The receiver ignores the sender's ServerId and generation as authority. It recomputes the bucket,
    /// reads live catalogue state, and writes only through the Stage 3 fenced facade.
    /// UpsertConfirm success is returned only after the locator record is durable and the shard fence has been confirmed.
    /// Lookup is read-only: it does not take a write fence, mutate the log, repair data, or mark a shard healthy.
    /// </remarks>
    internal sealed class OverviewLocatorReceiver
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardHost _host;
        private readonly OverviewStoreHolder? _store;
        private readonly OverviewLocatorMovement? _movement;
        private readonly ILogger _logger;

        /// <summary>Creates a receiver over the live catalogue and opened shard host.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="host">Locally opened locator shards.</param>
        /// <param name="logger">Structured outcome logger.</param>
        /// <param name="store">Recovered partition store. Required to serve ExportMemberships.</param>
        /// <param name="movement">Movement coordinator. Required to serve ExportShard and destination staging.</param>
        public OverviewLocatorReceiver(
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            ILogger logger,
            OverviewStoreHolder? store = null,
            OverviewLocatorMovement? movement = null)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _host = host;
            _logger = logger;
            _store = store;
            _movement = movement;
        }

        /// <summary>Handles one decoded movement request.</summary>
        /// <param name="request">Decoded movement request.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A classified movement response.</returns>
        public Task<OverviewLocatorMoveRpcResponse> HandleMoveAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            if (_movement is null)
            {
                return Task.FromResult(new OverviewLocatorMoveRpcResponse
                {
                    Status = (byte)OverviewLocatorRpcStatus.ShardUnavailable,
                    MovementId = request.MovementId,
                    ShardId = request.ShardId,
                    FailureReason = "Locator movement is unavailable.",
                });
            }

            return _movement.HandleMoveAsync(request, cancellationToken);
        }

        /// <summary>Handles one decoded UpsertConfirm request.</summary>
        /// <param name="request">Decoded request. Advisory owner and generation are not authority.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A classified response. Transport completion is never inferred as success.</returns>
        public async Task<OverviewLocatorRpcResponse> HandleAsync(
            OverviewLocatorRpcRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            var started = Environment.TickCount64;
            OverviewLocatorRpcResponse response;
            try
            {
                response = await HandleCoreAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                response = Fail(OverviewLocatorRpcStatus.Indeterminate, request, 0, Describe(ex));
            }

            OverviewLocatorRpcMetrics.Record((OverviewLocatorRpcStatus)response.Status, Environment.TickCount64 - started);
            LocatorLogMessages.RpcCompleted(
                _logger,
                request.ShardId,
                response.Status,
                Environment.TickCount64 - started,
                OverviewLocatorRpcMetrics.SuccessCount,
                OverviewLocatorRpcMetrics.FailureCount);
            return response;
        }

        /// <summary>Handles one decoded LookupMessageId request.</summary>
        /// <param name="request">Decoded request. Advisory owner and generation are not authority.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A classified lookup response. Transport completion is never inferred as absence.</returns>
        public async Task<OverviewLocatorLookupResponse> HandleLookupAsync(
            OverviewLocatorLookupRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            var started = Environment.TickCount64;
            OverviewLocatorLookupResponse response;
            try
            {
                response = await HandleLookupCoreAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                response = LookupFail(OverviewLocatorRpcStatus.Indeterminate, request, 0, Describe(ex));
            }

            OverviewLocatorLookupMetrics.Record((OverviewLocatorRpcStatus)response.Status, response.Memberships.Length, Environment.TickCount64 - started);
            LocatorLogMessages.LookupRpcCompleted(
                _logger,
                request.ShardId,
                response.Status,
                response.Memberships.Length,
                Environment.TickCount64 - started,
                OverviewLocatorLookupMetrics.SuccessCount,
                OverviewLocatorLookupMetrics.FailureCount);
            return response;
        }

        private async Task<OverviewLocatorRpcResponse> HandleCoreAsync(
            OverviewLocatorRpcRequest request,
            CancellationToken cancellationToken)
        {
            var computedBucket = LocatorHash.BucketId(request.MessageId);
            if (request.BucketId != computedBucket)
            {
                return Fail(
                    OverviewLocatorRpcStatus.BucketMismatch,
                    request,
                    0,
                    "Request bucket identity does not match the Message-ID hash.");
            }

            OverviewDbLocatorShardRecord live;
            ulong mapped;
            try
            {
                live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
                mapped = await _catalogue.GetLocatorBucketShardAsync(computedBucket, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException ex)
            {
                return Fail(OverviewLocatorRpcStatus.CatalogueUnavailable, request, 0, ex.Message);
            }

            if (live.ServerId != _catalogue.LocalServerId)
            {
                return Fail(
                    OverviewLocatorRpcStatus.OwnershipMismatch,
                    request,
                    live.Generation,
                    "Locator shard is not locally owned.");
            }

            if (!OverviewDbLocatorShardStateNames.IsWritable(live.State))
            {
                return Fail(
                    OverviewLocatorRpcStatus.ShardNotWritable,
                    request,
                    live.Generation,
                    "Locator shard is not writable.");
            }

            if (mapped != request.ShardId)
            {
                return Fail(
                    OverviewLocatorRpcStatus.BucketMismatch,
                    request,
                    live.Generation,
                    "Locator bucket mapping does not match the requested shard.");
            }

            if (!_host.TryGetShard(request.ShardId, out var facade))
            {
                return Fail(
                    OverviewLocatorRpcStatus.ShardUnavailable,
                    request,
                    live.Generation,
                    "Locator shard is not open on this process.");
            }

            if (facade.Generation != live.Generation)
            {
                return Fail(
                    OverviewLocatorRpcStatus.GenerationMismatch,
                    request,
                    live.Generation,
                    "Opened locator shard generation does not match the live catalogue.");
            }

            try
            {
                var status = await facade.UpsertAsync(
                        request.MessageId,
                        request.Newsgroup,
                        request.PartitionId,
                        request.ArticleNumber,
                        cancellationToken)
                    .ConfigureAwait(false);
                return new OverviewLocatorRpcResponse
                {
                    Status = (byte)(status == LocatorUpsertStatus.AlreadyPresent
                        ? OverviewLocatorRpcStatus.AlreadyPresent
                        : OverviewLocatorRpcStatus.Durable),
                    ShardId = request.ShardId,
                    Generation = live.Generation,
                    PartitionId = request.PartitionId,
                    ArticleNumber = request.ArticleNumber,
                };
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or LocatorShardException)
            {
                return MapWriteFailure(request, live.Generation, ex);
            }
        }

        private async Task<OverviewLocatorLookupResponse> HandleLookupCoreAsync(
            OverviewLocatorLookupRequest request,
            CancellationToken cancellationToken)
        {
            var computedBucket = LocatorHash.BucketId(request.MessageId);
            if (request.BucketId != computedBucket)
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.BucketMismatch,
                    request,
                    0,
                    "Request bucket identity does not match the Message-ID hash.");
            }

            OverviewDbLocatorShardRecord live;
            ulong mapped;
            try
            {
                live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
                mapped = await _catalogue.GetLocatorBucketShardAsync(computedBucket, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException ex)
            {
                return LookupFail(OverviewLocatorRpcStatus.CatalogueUnavailable, request, 0, ex.Message);
            }

            if (live.ServerId != _catalogue.LocalServerId)
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.OwnershipMismatch,
                    request,
                    live.Generation,
                    "Locator shard is not locally owned.");
            }

            if (!OverviewDbLocatorShardStateNames.IsLookupServing(live.State))
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.ShardNotReadable,
                    request,
                    live.Generation,
                    "Locator shard is not readable.");
            }

            if (mapped != request.ShardId)
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.BucketMismatch,
                    request,
                    live.Generation,
                    "Locator bucket mapping does not match the requested shard.");
            }

            if (!_host.TryGetShard(request.ShardId, out var facade))
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.ShardUnavailable,
                    request,
                    live.Generation,
                    "Locator shard is not open on this process.");
            }

            if (facade.Generation != live.Generation)
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.GenerationMismatch,
                    request,
                    live.Generation,
                    "Opened locator shard generation does not match the live catalogue.");
            }

            IReadOnlyList<LocatorMembershipReference> found;
            try
            {
                found = await facade.LookupAsync(request.MessageId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or LocatorShardException)
            {
                return MapLookupFailure(request, live.Generation, ex);
            }

            if (found.Count > OverviewLocatorRpc.MaxLookupMemberships)
            {
                return LookupFail(
                    OverviewLocatorRpcStatus.Indeterminate,
                    request,
                    live.Generation,
                    "Locator lookup exceeded the membership result limit.");
            }

            var memberships = new OverviewLocatorLookupMembership[found.Count];
            for (var i = 0; i < found.Count; i++)
            {
                var reference = found[i];
                if (!reference.MessageId.AsSpan().SequenceEqual(request.MessageId))
                {
                    return LookupFail(
                        OverviewLocatorRpcStatus.Conflict,
                        request,
                        live.Generation,
                        "Locator store returned a membership whose Message-ID does not match the request.");
                }

                memberships[i] = new OverviewLocatorLookupMembership
                {
                    Newsgroup = reference.Newsgroup,
                    PartitionId = reference.PartitionId,
                    ArticleNumber = reference.ArticleNumber,
                };
            }

            if (memberships.Length == 0)
            {
                if (live.State != OverviewDbLocatorShardState.Open)
                {
                    return LookupFail(
                        OverviewLocatorRpcStatus.Indeterminate,
                        request,
                        live.Generation,
                        "Confirmed group-less absence requires an Open locator shard.");
                }

                return new OverviewLocatorLookupResponse
                {
                    Status = (byte)OverviewLocatorRpcStatus.NotFound,
                    ShardId = request.ShardId,
                    Generation = live.Generation,
                    MessageId = request.MessageId.ToArray(),
                };
            }

            return new OverviewLocatorLookupResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.Found,
                ShardId = request.ShardId,
                Generation = live.Generation,
                MessageId = request.MessageId.ToArray(),
                Memberships = memberships,
            };
        }

        private static OverviewLocatorRpcResponse MapWriteFailure(
            OverviewLocatorRpcRequest request,
            ulong generation,
            Exception exception)
        {
            var text = Describe(exception);
            var status = exception is LocatorShardException && text.Contains("conflict", StringComparison.OrdinalIgnoreCase)
                ? OverviewLocatorRpcStatus.Conflict
                : text.Contains("unavailable", StringComparison.OrdinalIgnoreCase)
                    || text.Contains("primary", StringComparison.OrdinalIgnoreCase)
                    ? OverviewLocatorRpcStatus.CatalogueUnavailable
                    : text.Contains("generation", StringComparison.OrdinalIgnoreCase)
                        ? OverviewLocatorRpcStatus.GenerationMismatch
                        : text.Contains("owner", StringComparison.OrdinalIgnoreCase)
                            ? OverviewLocatorRpcStatus.OwnershipMismatch
                            : text.Contains("bucket", StringComparison.OrdinalIgnoreCase)
                                ? OverviewLocatorRpcStatus.BucketMismatch
                                : text.Contains("writable", StringComparison.OrdinalIgnoreCase)
                                    ? OverviewLocatorRpcStatus.ShardNotWritable
                                    : OverviewLocatorRpcStatus.Indeterminate;
            return Fail(status, request, generation, text);
        }

        /// <summary>Handles one decoded ExportMemberships request.</summary>
        /// <param name="request">Decoded request. Advisory owner and generation are not authority.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A classified page of recovered memberships.</returns>
        public async Task<OverviewLocatorExportResponse> HandleExportAsync(
            OverviewLocatorExportRequest request,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(request);
            try
            {
                var live = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken).ConfigureAwait(false);
                if (live.ServerId != _catalogue.LocalServerId)
                {
                    return ExportFail(OverviewLocatorRpcStatus.OwnershipMismatch, request, live.Generation, "Local server is not the recorded partition owner.");
                }

                if (_store is null || !_store.IsAvailable)
                {
                    return ExportFail(OverviewLocatorRpcStatus.PartitionUnavailable, request, live.Generation, "Partition store is unavailable.");
                }

                var partitionDirectory = Path.Combine(_store.Store.DataDirectory, "partitions", $"{request.PartitionId:x16}");
                if (!Directory.Exists(partitionDirectory))
                {
                    if (live.State == OverviewDbPartitionState.Creating)
                    {
                        return new OverviewLocatorExportResponse
                        {
                            Status = (byte)OverviewLocatorRpcStatus.ExportComplete,
                            PartitionId = live.PartitionId,
                            Generation = live.Generation,
                            LastCommittedLogSeq = 0,
                            NextContinuationIndex = request.ContinuationIndex,
                        };
                    }

                    return ExportFail(OverviewLocatorRpcStatus.PartitionUnavailable, request, live.Generation, "Partition storage is missing.");
                }

                var partition = await _store.Store.GetPartitionAsync(request.PartitionId).ConfigureAwait(false);
                var memberships = partition.ListMemberships();
                if (request.ContinuationIndex > (uint)memberships.Length)
                {
                    return ExportFail(OverviewLocatorRpcStatus.InvalidRequest, request, live.Generation, "Export continuation is invalid.");
                }

                var page = new List<OverviewLocatorExportMembership>();
                var index = (int)request.ContinuationIndex;
                while (index < memberships.Length && page.Count < OverviewLocatorRpc.MaxExportMemberships)
                {
                    var membership = memberships[index];
                    page.Add(new OverviewLocatorExportMembership
                    {
                        Newsgroup = membership.Newsgroup,
                        MessageId = membership.MessageId,
                        ArticleNumber = membership.ArticleNumber,
                    });
                    index++;
                    try
                    {
                        _ = OverviewLocatorRpc.EncodeExportResponse(new OverviewLocatorExportResponse
                        {
                            Status = (byte)(index < memberships.Length
                                ? OverviewLocatorRpcStatus.ExportContinue
                                : OverviewLocatorRpcStatus.ExportComplete),
                            PartitionId = live.PartitionId,
                            Generation = live.Generation,
                            LastCommittedLogSeq = partition.LastCommittedLogSeq,
                            NextContinuationIndex = (uint)index,
                            Memberships = [.. page],
                        });
                    }
                    catch (InvalidOperationException)
                    {
                        page.RemoveAt(page.Count - 1);
                        index--;
                        break;
                    }
                }

                if (page.Count == 0 && index < memberships.Length)
                {
                    return ExportFail(OverviewLocatorRpcStatus.Indeterminate, request, live.Generation, "Export membership cannot fit in one frame.");
                }

                var after = await _catalogue.GetPartitionAsync(request.PartitionId, cancellationToken).ConfigureAwait(false);
                if (after.ServerId != live.ServerId || after.Generation != live.Generation)
                {
                    return ExportFail(OverviewLocatorRpcStatus.GenerationMismatch, request, after.Generation, "Partition ownership changed during export.");
                }

                var complete = index >= memberships.Length;
                return new OverviewLocatorExportResponse
                {
                    Status = (byte)(complete ? OverviewLocatorRpcStatus.ExportComplete : OverviewLocatorRpcStatus.ExportContinue),
                    PartitionId = live.PartitionId,
                    Generation = after.Generation,
                    LastCommittedLogSeq = partition.LastCommittedLogSeq,
                    NextContinuationIndex = (uint)index,
                    Memberships = [.. page],
                };
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or OverviewStoreException or IOException or InvalidOperationException)
            {
                var text = Describe(ex);
                if (text.Contains("path", StringComparison.OrdinalIgnoreCase)
                    || text.Contains('\\')
                    || text.Contains('/'))
                {
                    text = "Partition export failed.";
                }

                var status = text.Contains("unavailable", StringComparison.OrdinalIgnoreCase)
                    || text.Contains("primary", StringComparison.OrdinalIgnoreCase)
                    ? OverviewLocatorRpcStatus.CatalogueUnavailable
                    : text.Contains("generation", StringComparison.OrdinalIgnoreCase)
                        ? OverviewLocatorRpcStatus.GenerationMismatch
                        : text.Contains("owner", StringComparison.OrdinalIgnoreCase)
                            ? OverviewLocatorRpcStatus.OwnershipMismatch
                            : OverviewLocatorRpcStatus.PartitionUnavailable;
                return ExportFail(status, request, 0, text);
            }
        }

        private static OverviewLocatorExportResponse ExportFail(
            OverviewLocatorRpcStatus status,
            OverviewLocatorExportRequest request,
            ulong generation,
            string reason) =>
            new()
            {
                Status = (byte)status,
                PartitionId = request.PartitionId,
                Generation = generation,
                FailureReason = reason,
            };

        private static OverviewLocatorLookupResponse MapLookupFailure(
            OverviewLocatorLookupRequest request,
            ulong generation,
            Exception exception)
        {
            var text = Describe(exception);
            var status = exception is LocatorShardException && text.Contains("conflict", StringComparison.OrdinalIgnoreCase)
                ? OverviewLocatorRpcStatus.Conflict
                : text.Contains("unavailable", StringComparison.OrdinalIgnoreCase)
                    || text.Contains("primary", StringComparison.OrdinalIgnoreCase)
                    ? OverviewLocatorRpcStatus.CatalogueUnavailable
                    : text.Contains("generation", StringComparison.OrdinalIgnoreCase)
                        ? OverviewLocatorRpcStatus.GenerationMismatch
                        : text.Contains("owner", StringComparison.OrdinalIgnoreCase)
                            ? OverviewLocatorRpcStatus.OwnershipMismatch
                            : text.Contains("bucket", StringComparison.OrdinalIgnoreCase)
                                ? OverviewLocatorRpcStatus.BucketMismatch
                                : text.Contains("readable", StringComparison.OrdinalIgnoreCase)
                                    || text.Contains("serving", StringComparison.OrdinalIgnoreCase)
                                    ? OverviewLocatorRpcStatus.ShardNotReadable
                                    : OverviewLocatorRpcStatus.Indeterminate;
            return LookupFail(status, request, generation, text);
        }

        private static OverviewLocatorLookupResponse LookupFail(
            OverviewLocatorRpcStatus status,
            OverviewLocatorLookupRequest request,
            ulong generation,
            string reason) =>
            new()
            {
                Status = (byte)status,
                ShardId = request.ShardId,
                Generation = generation,
                MessageId = request.MessageId.ToArray(),
                FailureReason = reason,
            };

        private static OverviewLocatorRpcResponse Fail(
            OverviewLocatorRpcStatus status,
            OverviewLocatorRpcRequest request,
            ulong generation,
            string reason) =>
            new()
            {
                Status = (byte)status,
                ShardId = request.ShardId,
                Generation = generation,
                PartitionId = request.PartitionId,
                ArticleNumber = request.ArticleNumber,
                FailureReason = reason,
            };

        private static string Describe(Exception error) =>
            error.InnerException is null ? error.Message : error.Message + " " + Describe(error.InnerException);
    }
}
