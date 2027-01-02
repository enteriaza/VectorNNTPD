using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Resolves every durable membership for one exact Message-ID from the live locator map and partition catalogue.
    /// </summary>
    /// <remarks>
    /// One Message-ID hashes to one virtual bucket. The live bucket map names the current physical shard.
    /// Catalogue unreadability fails closed. Last-known endpoints are never reused.
    /// Locator references are verified against the live partition owner. A failed verification is never omitted
    /// from a complete Found result.
    /// </remarks>
    internal sealed class OverviewMessageIdLookup : IOverviewMessageIdLookup
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardHost _host;
        private readonly OverviewLocatorRpcClient _locatorClient;
        private readonly OverviewStoreHolder _store;
        private readonly OverviewMembershipRpcClient _membershipClient;
        private readonly OverviewLocatorReceiver _receiver;
        private readonly ILogger _logger;

        /// <summary>Creates the group-less resolver over live catalogue, locator, and partition authorities.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="host">Locally opened locator shards.</param>
        /// <param name="locatorClient">Remote locator RPC client.</param>
        /// <param name="store">Recovered local partition store.</param>
        /// <param name="membershipClient">Remote partition lookup client.</param>
        /// <param name="logger">Structured outcome logger.</param>
        public OverviewMessageIdLookup(
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            OverviewLocatorRpcClient locatorClient,
            OverviewStoreHolder store,
            OverviewMembershipRpcClient membershipClient,
            ILogger logger)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(locatorClient);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(membershipClient);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _host = host;
            _locatorClient = locatorClient;
            _store = store;
            _membershipClient = membershipClient;
            _receiver = new OverviewLocatorReceiver(catalogue, host, logger);
            _logger = logger;
        }

        /// <inheritdoc />
        public async Task<OverviewMessageIdLookupResult> LookupAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken = default)
        {
            var started = Environment.TickCount64;
            OverviewMessageIdLookupResult result;
            try
            {
                result = await LookupCoreAsync(messageId, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                result = OverviewMessageIdLookupResult.Fail(
                    OverviewMessageIdLookupStatus.Indeterminate,
                    ContractRules.IsAcceptableMessageId(messageId.Span) ? messageId.ToArray() : [],
                    Describe(ex));
            }

            OverviewMessageIdLookupMetrics.Record(result.Status, result.Memberships.Length, Environment.TickCount64 - started);
            LocatorLogMessages.GroupLessLookupCompleted(
                _logger,
                result.Status.ToString(),
                result.Memberships.Length,
                Environment.TickCount64 - started,
                OverviewMessageIdLookupMetrics.LookupCount,
                OverviewMessageIdLookupMetrics.FailureCount);
            return result;
        }

        private async Task<OverviewMessageIdLookupResult> LookupCoreAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken)
        {
            if (!ContractRules.IsAcceptableMessageId(messageId.Span))
            {
                return OverviewMessageIdLookupResult.Fail(
                    OverviewMessageIdLookupStatus.InvalidMessageId,
                    [],
                    "Message-ID octets are invalid.");
            }

            var identity = messageId.ToArray();
            var bucketId = LocatorHash.BucketId(identity);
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
                return Fail(OverviewMessageIdLookupStatus.CatalogueUnavailable, identity, ex.Message);
            }

            if (shard.ShardId != mappedShardId)
            {
                return Fail(
                    OverviewMessageIdLookupStatus.BucketMismatch,
                    identity,
                    "Locator bucket mapping does not match the selected shard.");
            }

            if (!OverviewDbLocatorShardStateNames.IsLookupServing(shard.State))
            {
                return Fail(
                    OverviewMessageIdLookupStatus.LocatorUnavailable,
                    identity,
                    "Locator shard is not readable.");
            }

            OverviewLocatorLookupResponse locator;
            if (shard.ServerId == _catalogue.LocalServerId)
            {
                locator = await _receiver.HandleLookupAsync(
                        new OverviewLocatorLookupRequest
                        {
                            Operation = OverviewLocatorRpc.OperationLookupMessageId,
                            ShardId = shard.ShardId,
                            ServerId = shard.ServerId,
                            Generation = shard.Generation,
                            BucketId = bucketId,
                            MessageId = identity,
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                var remote = await LookupRemoteAsync(shard, server, bucketId, identity, cancellationToken)
                    .ConfigureAwait(false);
                if (remote.Failure is not null)
                {
                    return remote.Failure;
                }

                locator = remote.Response!;
            }

            var locatorStatus = MapLocatorStatus((OverviewLocatorRpcStatus)locator.Status);
            if (locatorStatus is not OverviewMessageIdLookupStatus.Found and not OverviewMessageIdLookupStatus.NotFound)
            {
                return Fail(locatorStatus, identity, locator.FailureReason ?? "Locator lookup failed.");
            }

            if (locator.ShardId != shard.ShardId
                || locator.MessageId.Length == 0
                || !locator.MessageId.AsSpan().SequenceEqual(identity))
            {
                return Fail(
                    OverviewMessageIdLookupStatus.Indeterminate,
                    identity,
                    "Locator lookup response did not confirm the exact Message-ID and shard.");
            }

            try
            {
                var remapped = await _catalogue.GetLocatorBucketShardAsync(bucketId, cancellationToken)
                    .ConfigureAwait(false);
                var live = await _catalogue.GetLocatorShardAsync(shard.ShardId, cancellationToken).ConfigureAwait(false);
                if (remapped != shard.ShardId)
                {
                    return Fail(
                        OverviewMessageIdLookupStatus.BucketMismatch,
                        identity,
                        "Locator bucket mapping changed during lookup.");
                }

                if (live.ServerId != shard.ServerId)
                {
                    return Fail(
                        OverviewMessageIdLookupStatus.OwnershipMismatch,
                        identity,
                        "Locator shard owner changed during lookup.");
                }

                if (live.Generation != shard.Generation || live.Generation != locator.Generation)
                {
                    return Fail(
                        OverviewMessageIdLookupStatus.GenerationMismatch,
                        identity,
                        "Locator shard generation changed during lookup.");
                }
            }
            catch (OverviewDbPlacementException ex)
            {
                return Fail(OverviewMessageIdLookupStatus.CatalogueUnavailable, identity, ex.Message);
            }

            if (locatorStatus == OverviewMessageIdLookupStatus.NotFound)
            {
                if (locator.Memberships.Length != 0)
                {
                    return Fail(
                        OverviewMessageIdLookupStatus.Indeterminate,
                        identity,
                        "Locator NotFound response carried memberships.");
                }

                return OverviewMessageIdLookupResult.NotFound(identity);
            }

            var unique = Deduplicate(identity, locator.Memberships, out var conflict);
            if (conflict is not null)
            {
                return conflict;
            }

            var verified = new OverviewMessageIdMembership[unique.Count];
            for (var i = 0; i < unique.Count; i++)
            {
                var membership = unique[i];
                var verification = await VerifyMembershipAsync(identity, membership, cancellationToken)
                    .ConfigureAwait(false);
                if (verification.Failure is not null)
                {
                    return verification.Failure;
                }

                verified[i] = verification.Membership!;
            }

            Array.Sort(verified, CompareMemberships);
            return OverviewMessageIdLookupResult.Found(identity, verified);
        }

        private async Task<(OverviewLocatorLookupResponse? Response, OverviewMessageIdLookupResult? Failure)> LookupRemoteAsync(
            OverviewDbLocatorShardRecord shard,
            OverviewDbServerRecord server,
            ushort bucketId,
            byte[] identity,
            CancellationToken cancellationToken)
        {
            OverviewDbLocatorShardRecord live;
            OverviewDbServerRecord liveServer;
            try
            {
                live = await _catalogue.GetLocatorShardAsync(shard.ShardId, cancellationToken).ConfigureAwait(false);
                var mapped = await _catalogue.GetLocatorBucketShardAsync(bucketId, cancellationToken).ConfigureAwait(false);
                liveServer = await _catalogue.GetServerAsync(live.ServerId, cancellationToken).ConfigureAwait(false);
                if (mapped != live.ShardId)
                {
                    return (null, Fail(
                        OverviewMessageIdLookupStatus.BucketMismatch,
                        identity,
                        "Locator bucket mapping changed before the remote lookup."));
                }

                if (!OverviewDbLocatorShardStateNames.IsLookupServing(live.State))
                {
                    return (null, Fail(
                        OverviewMessageIdLookupStatus.LocatorUnavailable,
                        identity,
                        "Locator shard is not readable."));
                }
            }
            catch (OverviewDbPlacementException ex)
            {
                return (null, Fail(OverviewMessageIdLookupStatus.CatalogueUnavailable, identity, ex.Message));
            }

            if (string.IsNullOrWhiteSpace(liveServer.LocatorEndpoint))
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.LocatorUnavailable,
                    identity,
                    "Advertised locator endpoint is missing."));
            }

            try
            {
                var response = await _locatorClient.CallLookupAsync(
                        liveServer.LocatorEndpoint,
                        OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                        {
                            Operation = OverviewLocatorRpc.OperationLookupMessageId,
                            ShardId = live.ShardId,
                            ServerId = live.ServerId,
                            Generation = live.Generation,
                            BucketId = bucketId,
                            MessageId = identity,
                        }),
                        cancellationToken)
                    .ConfigureAwait(false);
                return (response, null);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                OverviewMessageIdLookupMetrics.RecordLocatorRpcFailure();
                return (null, Fail(OverviewMessageIdLookupStatus.LocatorUnavailable, identity, Describe(ex)));
            }
        }

        private async Task<(OverviewMessageIdMembership? Membership, OverviewMessageIdLookupResult? Failure)> VerifyMembershipAsync(
            byte[] identity,
            OverviewLocatorLookupMembership reference,
            CancellationToken cancellationToken)
        {
            OverviewDbPartitionRecord partition;
            OverviewDbNewsgroupRecord group;
            OverviewDbServerRecord server;
            try
            {
                partition = await _catalogue.GetPartitionAsync(reference.PartitionId, cancellationToken)
                    .ConfigureAwait(false);
                group = await _catalogue.GetNewsgroupAsync(partition.NewsgroupId, cancellationToken)
                    .ConfigureAwait(false);
                server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException ex)
            {
                return (null, Fail(ClassifyCatalogueOrPartition(ex), identity, ex.Message));
            }

            if (!group.Name.AsSpan().SequenceEqual(reference.Newsgroup))
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.Conflict,
                    identity,
                    "Locator newsgroup does not match the live partition catalogue."));
            }

            if (!IsReadablePartition(partition.State))
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.PartitionUnavailable,
                    identity,
                    "Partition is not readable."));
            }

            ulong articleNumber;
            if (partition.ServerId == _catalogue.LocalServerId)
            {
                var local = await VerifyLocalAsync(identity, reference, cancellationToken).ConfigureAwait(false);
                if (local.Failure is not null)
                {
                    return local;
                }

                articleNumber = local.Membership!.ArticleNumber;
            }
            else
            {
                if (string.IsNullOrWhiteSpace(server.Endpoint))
                {
                    return (null, Fail(
                        OverviewMessageIdLookupStatus.PartitionUnavailable,
                        identity,
                        "Partition query endpoint is missing."));
                }

                OverviewMembershipRpcResponse response;
                try
                {
                    response = await _membershipClient.CallAsync(
                            server.Endpoint,
                            OverviewMembershipRpc.EncodeLookup(
                                reference.Newsgroup,
                                identity,
                                reference.PartitionId,
                                partition.ServerId,
                                partition.Generation),
                            cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    return (null, Fail(OverviewMessageIdLookupStatus.PartitionUnavailable, identity, Describe(ex)));
                }

                var mapped = MapPartitionStatus(response.Status);
                if (mapped != OverviewMessageIdLookupStatus.Found)
                {
                    return (null, Fail(mapped, identity, response.FailureReason ?? "Partition membership verification failed."));
                }

                if (response.PartitionId != reference.PartitionId)
                {
                    return (null, Fail(
                        OverviewMessageIdLookupStatus.Indeterminate,
                        identity,
                        "Partition lookup response did not confirm the locator partition."));
                }

                articleNumber = response.ArticleNumber;
            }

            if (articleNumber != reference.ArticleNumber)
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.Conflict,
                    identity,
                    "Partition article number does not match the locator reference."));
            }

            OverviewDbPartitionRecord after;
            OverviewDbServerRecord afterServer;
            try
            {
                after = await _catalogue.GetPartitionAsync(reference.PartitionId, cancellationToken)
                    .ConfigureAwait(false);
                afterServer = await _catalogue.GetServerAsync(after.ServerId, cancellationToken).ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException ex)
            {
                return (null, Fail(OverviewMessageIdLookupStatus.CatalogueUnavailable, identity, ex.Message));
            }

            if (after.ServerId != partition.ServerId)
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.OwnershipMismatch,
                    identity,
                    "Partition owner changed during verification."));
            }

            if (after.Generation != partition.Generation)
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.GenerationMismatch,
                    identity,
                    "Partition generation changed during verification."));
            }

            if (!IsReadablePartition(after.State))
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.PartitionUnavailable,
                    identity,
                    "Partition is not readable."));
            }

            return (new OverviewMessageIdMembership(
                identity,
                reference.Newsgroup,
                reference.PartitionId,
                articleNumber,
                after.ServerId,
                after.Generation,
                afterServer.Endpoint), null);
        }

        private async Task<(OverviewMessageIdMembership? Membership, OverviewMessageIdLookupResult? Failure)> VerifyLocalAsync(
            byte[] identity,
            OverviewLocatorLookupMembership reference,
            CancellationToken cancellationToken)
        {
            _ = cancellationToken;
            if (!_store.IsAvailable)
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.PartitionUnavailable,
                    identity,
                    "Local partition store is not available."));
            }

            OverviewPartition partition;
            try
            {
                partition = await _store.Store.GetPartitionAsync(reference.PartitionId).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewStoreException or InvalidOperationException or IOException or OverviewDbPlacementException)
            {
                return (null, Fail(OverviewMessageIdLookupStatus.PartitionUnavailable, identity, Describe(ex)));
            }

            var hit = partition.TryGetByMessageId(reference.Newsgroup, identity);
            if (hit is null)
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.Indeterminate,
                    identity,
                    "Locator reference was not confirmed by the authoritative partition."));
            }

            if (!hit.Record.MessageId.AsSpan().SequenceEqual(identity)
                || !hit.Record.GroupName.AsSpan().SequenceEqual(reference.Newsgroup))
            {
                return (null, Fail(
                    OverviewMessageIdLookupStatus.Conflict,
                    identity,
                    "Partition membership identity does not match the locator reference."));
            }

            return (new OverviewMessageIdMembership(
                identity,
                reference.Newsgroup,
                reference.PartitionId,
                hit.Record.ArticleNumber,
                _catalogue.LocalServerId,
                0,
                string.Empty), null);
        }

        private List<OverviewLocatorLookupMembership> Deduplicate(
            byte[] identity,
            OverviewLocatorLookupMembership[] memberships,
            out OverviewMessageIdLookupResult? conflict)
        {
            conflict = null;
            var unique = new List<OverviewLocatorLookupMembership>(memberships.Length);
            for (var i = 0; i < memberships.Length; i++)
            {
                var candidate = memberships[i];
                var matched = false;
                for (var j = 0; j < unique.Count; j++)
                {
                    var existing = unique[j];
                    if (!existing.Newsgroup.AsSpan().SequenceEqual(candidate.Newsgroup))
                    {
                        continue;
                    }

                    if (existing.PartitionId != candidate.PartitionId || existing.ArticleNumber != candidate.ArticleNumber)
                    {
                        conflict = Fail(
                            OverviewMessageIdLookupStatus.Conflict,
                            identity,
                            "Locator references for the same membership identity conflict.");
                        return unique;
                    }

                    matched = true;
                    break;
                }

                if (!matched)
                {
                    unique.Add(candidate);
                }
            }

            return unique;
        }

        private static bool IsReadablePartition(OverviewDbPartitionState state) =>
            state is OverviewDbPartitionState.Open
                or OverviewDbPartitionState.Sealed
                or OverviewDbPartitionState.Copying;

        private static OverviewMessageIdLookupStatus MapLocatorStatus(OverviewLocatorRpcStatus status) =>
            status switch
            {
                OverviewLocatorRpcStatus.Found => OverviewMessageIdLookupStatus.Found,
                OverviewLocatorRpcStatus.NotFound => OverviewMessageIdLookupStatus.NotFound,
                OverviewLocatorRpcStatus.CatalogueUnavailable => OverviewMessageIdLookupStatus.CatalogueUnavailable,
                OverviewLocatorRpcStatus.ShardUnavailable or OverviewLocatorRpcStatus.ShardNotReadable
                    => OverviewMessageIdLookupStatus.LocatorUnavailable,
                OverviewLocatorRpcStatus.OwnershipMismatch => OverviewMessageIdLookupStatus.OwnershipMismatch,
                OverviewLocatorRpcStatus.GenerationMismatch => OverviewMessageIdLookupStatus.GenerationMismatch,
                OverviewLocatorRpcStatus.BucketMismatch => OverviewMessageIdLookupStatus.BucketMismatch,
                OverviewLocatorRpcStatus.Conflict => OverviewMessageIdLookupStatus.Conflict,
                OverviewLocatorRpcStatus.InvalidRequest => OverviewMessageIdLookupStatus.InvalidMessageId,
                _ => OverviewMessageIdLookupStatus.Indeterminate,
            };

        private static OverviewMessageIdLookupStatus MapPartitionStatus(byte status) =>
            (OverviewMembershipLookupStatus)status switch
            {
                OverviewMembershipLookupStatus.Present => OverviewMessageIdLookupStatus.Found,
                OverviewMembershipLookupStatus.ConfirmedAbsent => OverviewMessageIdLookupStatus.Indeterminate,
                OverviewMembershipLookupStatus.CatalogueUnavailable => OverviewMessageIdLookupStatus.CatalogueUnavailable,
                OverviewMembershipLookupStatus.PartitionUnavailable => OverviewMessageIdLookupStatus.PartitionUnavailable,
                OverviewMembershipLookupStatus.OwnershipMismatch => OverviewMessageIdLookupStatus.OwnershipMismatch,
                OverviewMembershipLookupStatus.GenerationMismatch => OverviewMessageIdLookupStatus.GenerationMismatch,
                OverviewMembershipLookupStatus.AssignmentConflict => OverviewMessageIdLookupStatus.Conflict,
                _ => OverviewMessageIdLookupStatus.Indeterminate,
            };

        private static OverviewMessageIdLookupStatus ClassifyCatalogueOrPartition(OverviewDbPlacementException exception)
        {
            var text = exception.Message;
            if (text.Contains("not present", StringComparison.OrdinalIgnoreCase))
            {
                return OverviewMessageIdLookupStatus.PartitionUnavailable;
            }

            if (text.Contains("unavailable", StringComparison.OrdinalIgnoreCase)
                || text.Contains("primary", StringComparison.OrdinalIgnoreCase)
                || text.Contains("catalogue", StringComparison.OrdinalIgnoreCase))
            {
                return OverviewMessageIdLookupStatus.CatalogueUnavailable;
            }

            return OverviewMessageIdLookupStatus.PartitionUnavailable;
        }

        private static int CompareMemberships(OverviewMessageIdMembership left, OverviewMessageIdMembership right)
        {
            var group = left.NewsgroupSpan.SequenceCompareTo(right.NewsgroupSpan);
            if (group != 0)
            {
                return group;
            }

            var partition = left.PartitionId.CompareTo(right.PartitionId);
            return partition != 0 ? partition : left.ArticleNumber.CompareTo(right.ArticleNumber);
        }

        private static OverviewMessageIdLookupResult Fail(
            OverviewMessageIdLookupStatus status,
            byte[] messageId,
            string reason) =>
            OverviewMessageIdLookupResult.Fail(status, messageId, reason);

        private static string Describe(Exception error) =>
            error.InnerException is null ? error.Message : error.Message + " " + Describe(error.InnerException);
    }
}
