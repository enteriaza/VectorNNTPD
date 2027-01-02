using System.Diagnostics;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Membership;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Resolves the live locator-shard owner from the MySQL primary and writes or confirms one membership reference.
    /// </summary>
    /// <remarks>
    /// Local shards use the Stage 3 fenced facade in-process. Remote shards use <c>OVDL</c> to the advertised endpoint.
    /// Catalogue unreadability fails closed. A last-known endpoint is never reused.
    /// </remarks>
    internal sealed class OverviewLocatorPublisher : IOverviewLocatorPublisher
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardHost _host;
        private readonly OverviewLocatorRpcClient _client;
        private readonly ILogger _logger;

        /// <summary>
        /// Bounds concurrent local shard fences so MySQL named-lock acquisition does not collapse under fan-out.
        /// </summary>
        private const int MaxConcurrentLocalShardWrites = 16;

        /// <summary>Creates a publisher over the live catalogue, local shard host, and RPC client.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="host">Locally opened locator shards.</param>
        /// <param name="client">Remote locator RPC client.</param>
        /// <param name="logger">Structured outcome logger.</param>
        public OverviewLocatorPublisher(
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            OverviewLocatorRpcClient client,
            ILogger logger)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(client);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _host = host;
            _client = client;
            _logger = logger;
        }

        /// <inheritdoc />
        public async Task<OverviewLocatorPublishResult> UpsertConfirmAsync(
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken = default)
        {
            var started = Environment.TickCount64;
            OverviewLocatorPublishResult result;
            try
            {
                result = await UpsertCoreAsync(messageId, newsgroup, partitionId, articleNumber, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                result = Fail(OverviewLocatorRpcStatus.Indeterminate, 0, 0, Describe(ex));
            }

            OverviewLocatorRpcMetrics.Record(result.Status, Environment.TickCount64 - started);
            LocatorLogMessages.RpcCompleted(
                _logger,
                result.ShardId,
                (byte)result.Status,
                Environment.TickCount64 - started,
                OverviewLocatorRpcMetrics.SuccessCount,
                OverviewLocatorRpcMetrics.FailureCount);
            return result;
        }

        /// <inheritdoc />
        public async Task<OverviewLocatorPublishResult[]> UpsertConfirmBatchAsync(
            ReadOnlyMemory<byte>[] messageIds,
            ReadOnlyMemory<byte>[] newsgroups,
            ulong[] partitionIds,
            ulong[] articleNumbers,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(messageIds);
            ArgumentNullException.ThrowIfNull(newsgroups);
            ArgumentNullException.ThrowIfNull(partitionIds);
            ArgumentNullException.ThrowIfNull(articleNumbers);
            if (messageIds.Length != newsgroups.Length
                || messageIds.Length != partitionIds.Length
                || messageIds.Length != articleNumbers.Length)
            {
                throw new ArgumentException("Locator publish batch lengths must match.");
            }

            var results = new OverviewLocatorPublishResult[messageIds.Length];
            var buckets = new ushort[messageIds.Length];
            var mapped = new Dictionary<ushort, ulong>();
            var shards = new Dictionary<ulong, OverviewDbLocatorShardRecord>();
            var servers = new Dictionary<int, OverviewDbServerRecord>();
            var catalogueStarted = Stopwatch.GetTimestamp();
            try
            {
                var distinctBuckets = new List<ushort>();
                var seenBuckets = new HashSet<ushort>();
                for (var i = 0; i < messageIds.Length; i++)
                {
                    if (LocatorRecordCodec.Validate(messageIds[i].Span, newsgroups[i].Span, partitionIds[i], articleNumbers[i])
                        != Contracts.ContractError.None)
                    {
                        results[i] = Fail(OverviewLocatorRpcStatus.InvalidRequest, 0, 0, "Locator membership identity is invalid.");
                        continue;
                    }

                    buckets[i] = LocatorHash.BucketId(messageIds[i].Span);
                    if (seenBuckets.Add(buckets[i]))
                    {
                        distinctBuckets.Add(buckets[i]);
                    }
                }

                if (distinctBuckets.Count > 0)
                {
                    mapped = new Dictionary<ushort, ulong>(
                        await _catalogue.GetLocatorBucketShardsAsync(distinctBuckets, cancellationToken).ConfigureAwait(false));
                }

                var distinctShards = new List<ulong>();
                var seenShards = new HashSet<ulong>();
                for (var i = 0; i < messageIds.Length; i++)
                {
                    if (results[i] is not null)
                    {
                        continue;
                    }

                    var shardId = mapped[buckets[i]];
                    if (seenShards.Add(shardId))
                    {
                        distinctShards.Add(shardId);
                    }
                }

                if (distinctShards.Count > 0)
                {
                    shards = new Dictionary<ulong, OverviewDbLocatorShardRecord>(
                        await _catalogue.GetLocatorShardsAsync(distinctShards, cancellationToken).ConfigureAwait(false));
                }

                for (var i = 0; i < distinctShards.Count; i++)
                {
                    var shard = shards[distinctShards[i]];
                    if (!servers.ContainsKey(shard.ServerId))
                    {
                        servers[shard.ServerId] = await _catalogue.GetServerAsync(shard.ServerId, cancellationToken)
                            .ConfigureAwait(false);
                    }
                }
            }
            catch (OverviewDbPlacementException ex)
            {
                OverviewMembershipBatchTimings.AddLocatorCatalogue(catalogueStarted);
                var failed = Fail(OverviewLocatorRpcStatus.CatalogueUnavailable, 0, 0, ex.Message);
                for (var i = 0; i < results.Length; i++)
                {
                    results[i] ??= failed;
                }

                return results;
            }

            OverviewMembershipBatchTimings.AddLocatorCatalogue(catalogueStarted);
            var writeStarted = Stopwatch.GetTimestamp();
            var tasks = new List<Task>();
            var localByShard = new Dictionary<ulong, List<int>>();
            for (var i = 0; i < messageIds.Length; i++)
            {
                if (results[i] is not null)
                {
                    continue;
                }

                var shardId = mapped[buckets[i]];
                var shard = shards[shardId];
                if (shard.ShardId != shardId)
                {
                    results[i] = Fail(
                        OverviewLocatorRpcStatus.BucketMismatch,
                        shardId,
                        shard.Generation,
                        "Locator bucket mapping does not match the selected shard.");
                    continue;
                }

                if (!OverviewDbLocatorShardStateNames.IsWritable(shard.State))
                {
                    results[i] = Fail(
                        OverviewLocatorRpcStatus.ShardNotWritable,
                        shard.ShardId,
                        shard.Generation,
                        "Locator shard is not writable.");
                    continue;
                }

                if (shard.ServerId == _catalogue.LocalServerId)
                {
                    if (!localByShard.TryGetValue(shardId, out var indexes))
                    {
                        indexes = [];
                        localByShard[shardId] = indexes;
                    }

                    indexes.Add(i);
                    continue;
                }

                var server = servers[shard.ServerId];
                if (string.IsNullOrWhiteSpace(server.LocatorEndpoint))
                {
                    results[i] = Fail(
                        OverviewLocatorRpcStatus.ShardUnavailable,
                        shard.ShardId,
                        shard.Generation,
                        "Advertised locator endpoint is missing.");
                    continue;
                }

                var remoteIndex = i;
                tasks.Add(CompleteRemoteAsync(remoteIndex));
            }

            var localWriteGate = new SemaphoreSlim(MaxConcurrentLocalShardWrites, MaxConcurrentLocalShardWrites);
            foreach (var pair in localByShard)
            {
                tasks.Add(CompleteLocalBatchAsync(pair.Key, pair.Value));
            }

            try
            {
                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
            finally
            {
                localWriteGate.Dispose();
            }

            OverviewMembershipBatchTimings.AddLocatorWrite(writeStarted);
            return results;

            async Task CompleteRemoteAsync(int index)
            {
                var shard = shards[mapped[buckets[index]]];
                results[index] = await UpsertRemoteAsync(
                        shard,
                        servers[shard.ServerId].LocatorEndpoint!,
                        buckets[index],
                        messageIds[index],
                        newsgroups[index],
                        partitionIds[index],
                        articleNumbers[index],
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            async Task CompleteLocalBatchAsync(ulong shardId, List<int> indexes)
            {
                await localWriteGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    await CompleteLocalBatchCoreAsync(shardId, indexes).ConfigureAwait(false);
                }
                finally
                {
                    localWriteGate.Release();
                }
            }

            async Task CompleteLocalBatchCoreAsync(ulong shardId, List<int> indexes)
            {
                var shard = shards[shardId];
                if (!_host.TryGetShard(shard.ShardId, out var facade))
                {
                    var missing = Fail(
                        OverviewLocatorRpcStatus.ShardUnavailable,
                        shard.ShardId,
                        shard.Generation,
                        "Locator shard is not open on this process.");
                    for (var i = 0; i < indexes.Count; i++)
                    {
                        results[indexes[i]] = missing;
                    }

                    return;
                }

                var batchMessageIds = new ReadOnlyMemory<byte>[indexes.Count];
                var batchNewsgroups = new ReadOnlyMemory<byte>[indexes.Count];
                var batchPartitions = new ulong[indexes.Count];
                var batchNumbers = new ulong[indexes.Count];
                for (var i = 0; i < indexes.Count; i++)
                {
                    var index = indexes[i];
                    batchMessageIds[i] = messageIds[index];
                    batchNewsgroups[i] = newsgroups[index];
                    batchPartitions[i] = partitionIds[index];
                    batchNumbers[i] = articleNumbers[index];
                }

                try
                {
                    var statuses = await facade.UpsertBatchAsync(
                            batchMessageIds,
                            batchNewsgroups,
                            batchPartitions,
                            batchNumbers,
                            cancellationToken)
                        .ConfigureAwait(false);
                    for (var i = 0; i < indexes.Count; i++)
                    {
                        results[indexes[i]] = new OverviewLocatorPublishResult
                        {
                            Status = statuses[i] == LocatorUpsertStatus.AlreadyPresent
                                ? OverviewLocatorRpcStatus.AlreadyPresent
                                : OverviewLocatorRpcStatus.Durable,
                            ShardId = shard.ShardId,
                            Generation = facade.Generation,
                        };
                    }
                }
                catch (Exception ex) when (ex is OverviewDbPlacementException or LocatorShardException)
                {
                    var failed = MapLocalFailure(shard, ex);
                    for (var i = 0; i < indexes.Count; i++)
                    {
                        results[indexes[i]] = failed;
                    }
                }
            }
        }

        private async Task<OverviewLocatorPublishResult> UpsertCoreAsync(
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken)
        {
            if (LocatorRecordCodec.Validate(messageId.Span, newsgroup.Span, partitionId, articleNumber)
                != Contracts.ContractError.None)
            {
                return Fail(OverviewLocatorRpcStatus.InvalidRequest, 0, 0, "Locator membership identity is invalid.");
            }

            var bucketId = LocatorHash.BucketId(messageId.Span);
            OverviewDbLocatorShardRecord shard;
            ulong mappedShardId;
            OverviewDbServerRecord server;
            try
            {
                mappedShardId = await _catalogue.GetLocatorBucketShardAsync(bucketId, cancellationToken)
                    .ConfigureAwait(false);
                shard = await _catalogue.GetLocatorShardAsync(mappedShardId, cancellationToken).ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(shard.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException ex)
            {
                return Fail(OverviewLocatorRpcStatus.CatalogueUnavailable, 0, 0, ex.Message);
            }

            if (shard.ShardId != mappedShardId)
            {
                return Fail(
                    OverviewLocatorRpcStatus.BucketMismatch,
                    mappedShardId,
                    shard.Generation,
                    "Locator bucket mapping does not match the selected shard.");
            }

            if (!OverviewDbLocatorShardStateNames.IsWritable(shard.State))
            {
                return Fail(
                    OverviewLocatorRpcStatus.ShardNotWritable,
                    shard.ShardId,
                    shard.Generation,
                    "Locator shard is not writable.");
            }

            if (shard.ServerId == _catalogue.LocalServerId)
            {
                return await UpsertLocalAsync(shard, messageId, newsgroup, partitionId, articleNumber, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (string.IsNullOrWhiteSpace(server.LocatorEndpoint))
            {
                return Fail(
                    OverviewLocatorRpcStatus.ShardUnavailable,
                    shard.ShardId,
                    shard.Generation,
                    "Advertised locator endpoint is missing.");
            }

            return await UpsertRemoteAsync(
                    shard,
                    server.LocatorEndpoint,
                    bucketId,
                    messageId,
                    newsgroup,
                    partitionId,
                    articleNumber,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        private async Task<OverviewLocatorPublishResult> UpsertLocalAsync(
            OverviewDbLocatorShardRecord shard,
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken)
        {
            if (!_host.TryGetShard(shard.ShardId, out var facade))
            {
                return Fail(
                    OverviewLocatorRpcStatus.ShardUnavailable,
                    shard.ShardId,
                    shard.Generation,
                    "Locator shard is not open on this process.");
            }

            try
            {
                var status = await facade.UpsertAsync(messageId, newsgroup, partitionId, articleNumber, cancellationToken)
                    .ConfigureAwait(false);
                return new OverviewLocatorPublishResult
                {
                    Status = status == LocatorUpsertStatus.AlreadyPresent
                        ? OverviewLocatorRpcStatus.AlreadyPresent
                        : OverviewLocatorRpcStatus.Durable,
                    ShardId = shard.ShardId,
                    Generation = facade.Generation,
                };
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or LocatorShardException)
            {
                return MapLocalFailure(shard, ex);
            }
        }

        private async Task<OverviewLocatorPublishResult> UpsertRemoteAsync(
            OverviewDbLocatorShardRecord shard,
            string endpoint,
            ushort bucketId,
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken)
        {
            OverviewDbLocatorShardRecord live;
            OverviewDbServerRecord server;
            try
            {
                live = await _catalogue.GetLocatorShardAsync(shard.ShardId, cancellationToken).ConfigureAwait(false);
                var mapped = await _catalogue.GetLocatorBucketShardAsync(bucketId, cancellationToken).ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(live.ServerId, cancellationToken).ConfigureAwait(false);
                if (mapped != live.ShardId)
                {
                    return Fail(
                        OverviewLocatorRpcStatus.BucketMismatch,
                        live.ShardId,
                        live.Generation,
                        "Locator bucket mapping changed before the remote write.");
                }

                if (!OverviewDbLocatorShardStateNames.IsWritable(live.State))
                {
                    return Fail(
                        OverviewLocatorRpcStatus.ShardNotWritable,
                        live.ShardId,
                        live.Generation,
                        "Locator shard is not writable.");
                }

                if (string.IsNullOrWhiteSpace(server.LocatorEndpoint))
                {
                    return Fail(
                        OverviewLocatorRpcStatus.ShardUnavailable,
                        live.ShardId,
                        live.Generation,
                        "Advertised locator endpoint is missing.");
                }

                endpoint = server.LocatorEndpoint;
            }
            catch (OverviewDbPlacementException ex)
            {
                return Fail(OverviewLocatorRpcStatus.CatalogueUnavailable, shard.ShardId, shard.Generation, ex.Message);
            }

            try
            {
                var response = await _client.CallAsync(
                        endpoint,
                        OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                        {
                            Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                            ShardId = live.ShardId,
                            ServerId = live.ServerId,
                            Generation = live.Generation,
                            BucketId = bucketId,
                            MessageId = messageId.ToArray(),
                            Newsgroup = newsgroup.ToArray(),
                            PartitionId = partitionId,
                            ArticleNumber = articleNumber,
                        }),
                        cancellationToken)
                    .ConfigureAwait(false);
                var status = (OverviewLocatorRpcStatus)response.Status;
                if (status is OverviewLocatorRpcStatus.Durable or OverviewLocatorRpcStatus.AlreadyPresent)
                {
                    if (response.ShardId != live.ShardId
                        || response.PartitionId != partitionId
                        || response.ArticleNumber != articleNumber)
                    {
                        return Fail(
                            OverviewLocatorRpcStatus.Indeterminate,
                            live.ShardId,
                            live.Generation,
                            "Locator RPC success did not confirm the frozen assignment.");
                    }
                }

                return new OverviewLocatorPublishResult
                {
                    Status = status,
                    ShardId = response.ShardId == 0 ? live.ShardId : response.ShardId,
                    Generation = response.Generation,
                    FailureReason = response.FailureReason,
                };
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return Fail(OverviewLocatorRpcStatus.Indeterminate, live.ShardId, live.Generation, Describe(ex));
            }
        }

        private static OverviewLocatorPublishResult MapLocalFailure(OverviewDbLocatorShardRecord shard, Exception exception)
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
                                    : text.Contains("not open", StringComparison.OrdinalIgnoreCase)
                                        || text.Contains("stopping", StringComparison.OrdinalIgnoreCase)
                                        ? OverviewLocatorRpcStatus.ShardUnavailable
                                        : OverviewLocatorRpcStatus.Indeterminate;
            return Fail(status, shard.ShardId, shard.Generation, text);
        }

        private static OverviewLocatorPublishResult Fail(
            OverviewLocatorRpcStatus status,
            ulong shardId,
            ulong generation,
            string reason) =>
            new()
            {
                Status = status,
                ShardId = shardId,
                Generation = generation,
                FailureReason = reason,
            };

        private static string Describe(Exception error) =>
            error.InnerException is null ? error.Message : error.Message + " " + Describe(error.InnerException);
    }
}
