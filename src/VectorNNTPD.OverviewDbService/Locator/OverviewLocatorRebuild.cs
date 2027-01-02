using System.Collections.Concurrent;
using System.Security.Cryptography;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Fenced per-shard rebuild from the complete authoritative partition inventory.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Schema version 4 has no catalogue snapshot token. Inventory stability is proved by enumerating
    /// every partition and bucket mapping on the original locator-shard fence connection, reconstructing
    /// memberships, then repeating that enumeration and a second membership scan. Any change invalidates
    /// the attempt. An in-memory list observed only at the start is never treated as authority.
    /// </para>
    /// <para>
    /// The partition named lock is never used as a locator fence. After fence loss the attempt fails closed
    /// and is not continued on a reconnected session.
    /// </para>
    /// </remarks>
    internal sealed class OverviewLocatorRebuild : IOverviewLocatorRebuild
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardHost _host;
        private readonly OverviewStoreHolder _store;
        private readonly OverviewLocatorRpcClient _locatorClient;
        private readonly OverviewDbOptions _options;
        private readonly ILogger<OverviewLocatorRebuild> _logger;
        private readonly ConcurrentDictionary<ulong, Attempt> _attempts = new();
        private readonly ConcurrentDictionary<ulong, OverviewLocatorRebuildProgress> _progress = new();

        /// <summary>Creates the rebuild coordinator.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="host">Local locator shard host.</param>
        /// <param name="store">Recovered local partition store.</param>
        /// <param name="locatorClient">Remote partition membership export client.</param>
        /// <param name="options">Host options.</param>
        /// <param name="logger">Rebuild logger.</param>
        public OverviewLocatorRebuild(
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            OverviewStoreHolder store,
            OverviewLocatorRpcClient locatorClient,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewLocatorRebuild> logger)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(locatorClient);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _host = host;
            _store = store;
            _locatorClient = locatorClient;
            _options = options.Value;
            _logger = logger;
        }

        /// <summary>Optional checkpoint observer used by crash-recovery tests.</summary>
        internal ILocatorRebuildObserver? Observer { get; set; }

        /// <inheritdoc />
        public async Task<OverviewLocatorRebuildResult> RebuildAsync(
            ulong shardId,
            CancellationToken cancellationToken = default)
        {
            if (shardId == 0)
            {
                throw new OverviewDbPlacementException("Locator shard identity is invalid. Rebuild fails closed.");
            }

            var attempt = new Attempt();
            if (!_attempts.TryAdd(shardId, attempt))
            {
                throw new OverviewDbPlacementException("A locator shard rebuild is already in progress.");
            }

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, attempt.Cancellation.Token);
            var started = Environment.TickCount64;
            OverviewLocatorRebuildMetrics.RecordAttempt();
            var generation = 0UL;
            var enumerated = 0;
            var verified = 0;
            var reconstructed = 0;
            var duplicates = 0;
            try
            {
                var result = await RunAsync(shardId, linked.Token, attempt).ConfigureAwait(false);
                generation = result.Generation;
                enumerated = result.PartitionsEnumerated;
                verified = result.PartitionsVerified;
                reconstructed = result.ReferencesReconstructed;
                duplicates = result.DuplicateReferences;
                OverviewLocatorRebuildMetrics.RecordOutcome(
                    result.Status,
                    Environment.TickCount64 - started,
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates);
                LocatorLogMessages.RebuildCompleted(
                    _logger,
                    shardId,
                    result.Generation,
                    result.Status.ToString(),
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates,
                    Environment.TickCount64 - started);
                return result;
            }
            catch (OperationCanceledException) when (linked.IsCancellationRequested)
            {
                await FailClosedAsync(shardId, generation).ConfigureAwait(false);
                var cancelled = Result(
                    shardId,
                    OverviewLocatorRebuildStatus.Cancelled,
                    generation,
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates,
                    "Rebuild was cancelled.");
                OverviewLocatorRebuildMetrics.RecordOutcome(
                    cancelled.Status,
                    Environment.TickCount64 - started,
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates);
                LocatorLogMessages.RebuildCompleted(
                    _logger,
                    shardId,
                    generation,
                    cancelled.Status.ToString(),
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates,
                    Environment.TickCount64 - started);
                return cancelled;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var closed = await FailClosedAsync(shardId, generation).ConfigureAwait(false);
                var reason = Sanitize(ex);
                var failed = Result(
                    shardId,
                    closed ? OverviewLocatorRebuildStatus.Failed : OverviewLocatorRebuildStatus.Indeterminate,
                    generation,
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates,
                    reason);
                OverviewLocatorRebuildMetrics.RecordOutcome(
                    failed.Status,
                    Environment.TickCount64 - started,
                    enumerated,
                    verified,
                    reconstructed,
                    duplicates);
                LocatorLogMessages.RebuildFailed(_logger, shardId, generation, reason);
                return failed;
            }
            finally
            {
                _attempts.TryRemove(shardId, out _);
                attempt.Cancellation.Dispose();
            }
        }

        /// <inheritdoc />
        public OverviewLocatorRebuildProgress? TryGetProgress(ulong shardId) =>
            _progress.TryGetValue(shardId, out var progress) ? progress : null;

        /// <inheritdoc />
        public bool TryCancel(ulong shardId)
        {
            if (!_attempts.TryGetValue(shardId, out var attempt))
            {
                return false;
            }

            attempt.Cancellation.Cancel();
            return true;
        }

        private async Task<OverviewLocatorRebuildResult> RunAsync(
            ulong shardId,
            CancellationToken cancellationToken,
            Attempt attempt)
        {
            _ = attempt;
            var live = await _catalogue.GetLocatorShardAsync(shardId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId != _catalogue.LocalServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
            }

            if (live.State is OverviewDbLocatorShardState.Copying or OverviewDbLocatorShardState.Quiescing)
            {
                throw new OverviewDbPlacementException("Locator shard is in a movement state. Rebuild fails closed.");
            }

            await using var fence = await _catalogue.AcquireShardControlFenceAsync(
                    shardId,
                    live.Generation,
                    cancellationToken)
                .ConfigureAwait(false);
            var fenced = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (fenced.ServerId != _catalogue.LocalServerId || fenced.Generation != live.Generation)
            {
                throw new OverviewDbPlacementException("Locator shard ownership changed during rebuild. Rebuild fails closed.");
            }

            if (fenced.State is OverviewDbLocatorShardState.Copying or OverviewDbLocatorShardState.Quiescing)
            {
                throw new OverviewDbPlacementException("Locator shard is in a movement state. Rebuild fails closed.");
            }

            PublishProgress(shardId, fenced.Generation, "Fenced", 0, 0, 0, 0, null);
            await _host.DetachShardAsync(shardId).ConfigureAwait(false);
            if (fenced.State != OverviewDbLocatorShardState.Unavailable
                && fenced.State != OverviewDbLocatorShardState.Rebuilding)
            {
                await fence.TransitionLocatorShardStateAsync(OverviewDbLocatorShardState.Unavailable, cancellationToken)
                    .ConfigureAwait(false);
            }

            await fence.TransitionLocatorShardStateAsync(OverviewDbLocatorShardState.Rebuilding, cancellationToken)
                .ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            await ObserveAsync(LocatorRebuildCheckpoint.BeforeStagingCreated, cancellationToken).ConfigureAwait(false);

            var dataDirectory = ResolveDataDirectory();
            DiscardStaging(dataDirectory, shardId);
            await ObserveAsync(LocatorRebuildCheckpoint.DuringSegmentCreation, cancellationToken).ConfigureAwait(false);

            var inventory = await CaptureInventoryAsync(fence, cancellationToken).ConfigureAwait(false);
            PublishProgress(shardId, fenced.Generation, "Inventory", inventory.Partitions.Length, 0, 0, 0, null);

            var stagingDirectory = StagingDirectory(dataDirectory, shardId);
            Directory.CreateDirectory(stagingDirectory);
            LocatorShardStore? staging = await LocatorShardStore.OpenDirectoryAsync(
                    new LocatorShardOptions
                    {
                        DataDirectory = dataDirectory,
                        ShardId = shardId,
                        MaxSegmentBytes = HostSegmentBytes(),
                    },
                    stagingDirectory)
                .ConfigureAwait(false);
            Reconstruction reconstruction;
            try
            {
                reconstruction = await ReconstructAsync(
                        fence,
                        staging,
                        shardId,
                        inventory,
                        cancellationToken)
                    .ConfigureAwait(false);
                await ObserveAsync(LocatorRebuildCheckpoint.AfterAppendBeforeFlush, cancellationToken)
                    .ConfigureAwait(false);
                await staging.DisposeAsync().ConfigureAwait(false);
                staging = null;
            }
            finally
            {
                if (staging is not null)
                {
                    await staging.DisposeAsync().ConfigureAwait(false);
                }
            }

            await ObserveAsync(LocatorRebuildCheckpoint.AfterFlushBeforeInventoryComplete, cancellationToken)
                .ConfigureAwait(false);
            var verifiedInventory = await CaptureInventoryAsync(fence, cancellationToken).ConfigureAwait(false);
            if (!inventory.Fingerprint.AsSpan().SequenceEqual(verifiedInventory.Fingerprint))
            {
                OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                throw new OverviewDbPlacementException("Authoritative inventory changed during rebuild. Rebuild fails closed.");
            }

            await VerifyAuthoritativeMembershipsAsync(
                    fence,
                    shardId,
                    reconstruction,
                    verifiedInventory,
                    cancellationToken)
                .ConfigureAwait(false);

            await ObserveAsync(LocatorRebuildCheckpoint.AfterInventoryBeforeValidation, cancellationToken)
                .ConfigureAwait(false);
            await ValidateStagingAsync(
                    stagingDirectory,
                    shardId,
                    fenced.Generation,
                    reconstruction,
                    verifiedInventory,
                    cancellationToken)
                .ConfigureAwait(false);
            await ObserveAsync(LocatorRebuildCheckpoint.AfterValidationBeforePublication, cancellationToken)
                .ConfigureAwait(false);

            await PublishStorageAsync(dataDirectory, shardId, stagingDirectory, cancellationToken).ConfigureAwait(false);
            await ObserveAsync(LocatorRebuildCheckpoint.AfterPublicationBeforeOpen, cancellationToken)
                .ConfigureAwait(false);

            await VerifyPublishedStoreAsync(dataDirectory, shardId, reconstruction, cancellationToken)
                .ConfigureAwait(false);
            await _host.AttachOpenedShardAsync(shardId, fenced.Generation, cancellationToken).ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            var finalInventory = await CaptureInventoryAsync(fence, cancellationToken).ConfigureAwait(false);
            if (!verifiedInventory.Fingerprint.AsSpan().SequenceEqual(finalInventory.Fingerprint))
            {
                await _host.DetachShardAsync(shardId).ConfigureAwait(false);
                OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                throw new OverviewDbPlacementException("Authoritative inventory changed before Open. Rebuild fails closed.");
            }

            await VerifyAuthoritativeMembershipsAsync(
                    fence,
                    shardId,
                    reconstruction,
                    finalInventory,
                    cancellationToken)
                .ConfigureAwait(false);

            var beforeOpen = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (beforeOpen.ServerId != _catalogue.LocalServerId
                || beforeOpen.Generation != fenced.Generation
                || beforeOpen.State != OverviewDbLocatorShardState.Rebuilding)
            {
                await _host.DetachShardAsync(shardId).ConfigureAwait(false);
                throw new OverviewDbPlacementException("Locator shard catalogue state is ambiguous. Rebuild fails closed.");
            }

            if (!beforeOpen.StoreInitialized)
            {
                await fence.MarkStoreInitializedAsync(cancellationToken).ConfigureAwait(false);
            }

            await fence.TransitionLocatorShardStateAsync(OverviewDbLocatorShardState.Open, cancellationToken)
                .ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            await ObserveAsync(LocatorRebuildCheckpoint.AfterOpenBeforeSuccess, cancellationToken).ConfigureAwait(false);
            DeletePrevious(dataDirectory, shardId);
            PublishProgress(
                shardId,
                fenced.Generation,
                "Completed",
                reconstruction.PartitionsEnumerated,
                reconstruction.PartitionsVerified,
                reconstruction.References.Count,
                reconstruction.DuplicateReferences,
                OverviewLocatorRebuildStatus.Completed);
            return Result(
                shardId,
                OverviewLocatorRebuildStatus.Completed,
                fenced.Generation,
                reconstruction.PartitionsEnumerated,
                reconstruction.PartitionsVerified,
                reconstruction.References.Count,
                reconstruction.DuplicateReferences,
                string.Empty);
        }

        private async Task<Reconstruction> ReconstructAsync(
            IOverviewDbShardFence fence,
            LocatorShardStore staging,
            ulong shardId,
            InventorySnapshot inventory,
            CancellationToken cancellationToken)
        {
            var reconstruction = new Reconstruction
            {
                PartitionsEnumerated = inventory.Partitions.Length,
            };
            var appended = 0;
            foreach (var listed in inventory.Partitions)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                var live = await fence.GetPartitionAsync(listed.PartitionId, cancellationToken).ConfigureAwait(false);
                if (live.ServerId != listed.ServerId || live.Generation != listed.Generation || live.State != listed.State)
                {
                    throw new OverviewDbPlacementException(
                        "Partition ownership or inventory state changed during rebuild. Rebuild fails closed.");
                }

                var memberships = await ReadPartitionMembershipsAsync(live, cancellationToken).ConfigureAwait(false);
                foreach (var membership in memberships.Memberships)
                {
                    var bucketId = LocatorHash.BucketId(membership.MessageId);
                    var mapped = inventory.Buckets[bucketId];
                    if (mapped != shardId)
                    {
                        var liveMapped = await fence.ReadLiveBucketShardAsync(bucketId, cancellationToken)
                            .ConfigureAwait(false);
                        if (liveMapped != mapped)
                        {
                            throw new OverviewDbPlacementException(
                                "Locator bucket mapping changed during rebuild. Rebuild fails closed.");
                        }

                        continue;
                    }

                    var liveMappedTarget = await fence.ReadLiveBucketShardAsync(bucketId, cancellationToken)
                        .ConfigureAwait(false);
                    if (liveMappedTarget != shardId)
                    {
                        throw new OverviewDbPlacementException(
                            "Locator bucket mapping changed during rebuild. Rebuild fails closed.");
                    }

                    var incoming = new LocatorMembershipReference(
                        membership.MessageId,
                        membership.Newsgroup,
                        live.PartitionId,
                        membership.ArticleNumber);
                    var identity = new MembershipIdentity(incoming.MessageIdBytes, incoming.NewsgroupBytes);
                    if (TryCollapseDuplicate(reconstruction.References, identity, incoming))
                    {
                        reconstruction.DuplicateReferences++;
                        continue;
                    }
                    await staging.UpsertAsync(
                            incoming.MessageId,
                            incoming.Newsgroup,
                            incoming.PartitionId,
                            incoming.ArticleNumber,
                            cancellationToken)
                        .ConfigureAwait(false);
                    appended++;
                    if (appended == 1)
                    {
                        await ObserveAsync(LocatorRebuildCheckpoint.DuringFrameAppend, cancellationToken)
                            .ConfigureAwait(false);
                    }
                }

                var after = await fence.GetPartitionAsync(listed.PartitionId, cancellationToken).ConfigureAwait(false);
                if (after.ServerId != live.ServerId || after.Generation != live.Generation)
                {
                    throw new OverviewDbPlacementException(
                        "Partition ownership changed while memberships were read. Rebuild fails closed.");
                }

                var recheck = await ReadPartitionMembershipsAsync(after, cancellationToken).ConfigureAwait(false);
                if (recheck.LastCommittedLogSeq != memberships.LastCommittedLogSeq
                    || recheck.Memberships.Length != memberships.Memberships.Length)
                {
                    throw new OverviewDbPlacementException(
                        "Partition membership inventory changed during rebuild. Rebuild fails closed.");
                }

                reconstruction.PartitionsVerified++;
                reconstruction.Watermarks[live.PartitionId] = memberships.LastCommittedLogSeq;
                reconstruction.MappedByPartition[live.PartitionId] = CollectMapped(
                    memberships.Memberships,
                    inventory.Buckets,
                    shardId,
                    live.PartitionId);
            }

            return reconstruction;
        }

        /// <summary>
        /// Re-reads every inventoried partition and fails closed if memberships or watermarks changed.
        /// </summary>
        /// <remarks>
        /// Catalogue fingerprints do not include partition log watermarks. A membership committed after a
        /// partition was first scanned would otherwise be omitted. This second scan is the membership-side
        /// half of inventory stability. Matching counts alone is not accepted as proof.
        /// </remarks>
        private async Task VerifyAuthoritativeMembershipsAsync(
            IOverviewDbShardFence fence,
            ulong shardId,
            Reconstruction reconstruction,
            InventorySnapshot inventory,
            CancellationToken cancellationToken)
        {
            if (inventory.Partitions.Length != reconstruction.PartitionsEnumerated)
            {
                OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                throw new OverviewDbPlacementException("Authoritative inventory changed during rebuild. Rebuild fails closed.");
            }

            foreach (var listed in inventory.Partitions)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                var live = await fence.GetPartitionAsync(listed.PartitionId, cancellationToken).ConfigureAwait(false);
                if (live.ServerId != listed.ServerId || live.Generation != listed.Generation || live.State != listed.State)
                {
                    throw new OverviewDbPlacementException(
                        "Partition ownership or inventory state changed during rebuild. Rebuild fails closed.");
                }

                if (!reconstruction.Watermarks.TryGetValue(live.PartitionId, out var expectedWatermark)
                    || !reconstruction.MappedByPartition.TryGetValue(live.PartitionId, out var expectedMapped))
                {
                    OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                    throw new OverviewDbPlacementException(
                        "Authoritative partition was not verified during rebuild. Rebuild fails closed.");
                }

                var memberships = await ReadPartitionMembershipsAsync(live, cancellationToken).ConfigureAwait(false);
                if (memberships.LastCommittedLogSeq != expectedWatermark)
                {
                    throw new OverviewDbPlacementException(
                        "Partition membership inventory changed during rebuild. Rebuild fails closed.");
                }

                var mapped = CollectMapped(memberships.Memberships, inventory.Buckets, shardId, live.PartitionId);
                if (mapped.Count != expectedMapped.Count)
                {
                    OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                    throw new OverviewDbPlacementException(
                        "Rebuilt locator membership set does not match the authoritative partition. Rebuild fails closed.");
                }

                for (var i = 0; i < mapped.Count; i++)
                {
                    var actual = mapped[i];
                    var found = false;
                    for (var j = 0; j < expectedMapped.Count; j++)
                    {
                        if (expectedMapped[j].Equals(actual))
                        {
                            found = true;
                            break;
                        }
                    }

                    if (!found)
                    {
                        OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                        throw new OverviewDbPlacementException(
                            "Rebuilt locator membership set does not match the authoritative partition. Rebuild fails closed.");
                    }
                }
            }
        }

        private static List<LocatorMembershipReference> CollectMapped(
            OverviewPartitionMembership[] memberships,
            ulong[] buckets,
            ulong shardId,
            ulong partitionId)
        {
            var mapped = new List<LocatorMembershipReference>();
            for (var i = 0; i < memberships.Length; i++)
            {
                if (buckets[LocatorHash.BucketId(memberships[i].MessageId)] == shardId)
                {
                    mapped.Add(new LocatorMembershipReference(
                        memberships[i].MessageId,
                        memberships[i].Newsgroup,
                        partitionId,
                        memberships[i].ArticleNumber));
                }
            }

            return mapped;
        }

        /// <summary>
        /// Adds <paramref name="incoming"/> or reports an identical duplicate.
        /// </summary>
        /// <param name="references">Reconstructed membership identities.</param>
        /// <param name="identity">Membership identity.</param>
        /// <param name="incoming">Candidate reference.</param>
        /// <returns><see langword="true"/> when the incoming reference is an identical duplicate.</returns>
        /// <exception cref="OverviewDbPlacementException">
        /// Thrown when the same identity already has a different partition or article number.
        /// </exception>
        internal static bool TryCollapseDuplicate(
            Dictionary<MembershipIdentity, LocatorMembershipReference> references,
            MembershipIdentity identity,
            LocatorMembershipReference incoming)
        {
            if (!references.TryGetValue(identity, out var existing))
            {
                references[identity] = incoming;
                return false;
            }

            if (existing.PartitionId == incoming.PartitionId && existing.ArticleNumber == incoming.ArticleNumber)
            {
                return true;
            }

            OverviewLocatorRebuildMetrics.RecordConflict();
            throw new OverviewDbPlacementException("Locator membership identity conflict. Rebuild fails closed.");
        }

        private async Task<PartitionMembershipSnapshot> ReadPartitionMembershipsAsync(
            OverviewDbPartitionRecord partition,
            CancellationToken cancellationToken)
        {
            if (partition.ServerId == _catalogue.LocalServerId)
            {
                return await ReadLocalPartitionAsync(partition, cancellationToken).ConfigureAwait(false);
            }

            return await ReadRemotePartitionAsync(partition, cancellationToken).ConfigureAwait(false);
        }

        private async Task<PartitionMembershipSnapshot> ReadLocalPartitionAsync(
            OverviewDbPartitionRecord partition,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_store.IsAvailable)
            {
                throw new OverviewDbPlacementException("Local partition store is unavailable. Rebuild fails closed.");
            }

            var directory = Path.Combine(_store.Store.DataDirectory, "partitions", $"{partition.PartitionId:x16}");
            if (!Directory.Exists(directory))
            {
                if (partition.State == OverviewDbPartitionState.Creating)
                {
                    return new PartitionMembershipSnapshot(0, []);
                }

                throw new OverviewDbPlacementException("Authoritative partition storage is missing. Rebuild fails closed.");
            }

            var opened = await _store.Store.GetPartitionAsync(partition.PartitionId).ConfigureAwait(false);
            return new PartitionMembershipSnapshot(opened.LastCommittedLogSeq, opened.ListMemberships());
        }

        private async Task<PartitionMembershipSnapshot> ReadRemotePartitionAsync(
            OverviewDbPartitionRecord partition,
            CancellationToken cancellationToken)
        {
            var server = await _catalogue.GetServerAsync(partition.ServerId, cancellationToken).ConfigureAwait(false);
            if (string.IsNullOrWhiteSpace(server.LocatorEndpoint))
            {
                throw new OverviewDbPlacementException("Partition owner locator endpoint is missing. Rebuild fails closed.");
            }

            var memberships = new List<OverviewPartitionMembership>();
            uint continuation = 0;
            ulong? watermark = null;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var response = await _locatorClient.CallExportAsync(
                        server.LocatorEndpoint,
                        OverviewLocatorRpc.EncodeExport(new OverviewLocatorExportRequest
                        {
                            PartitionId = partition.PartitionId,
                            ServerId = partition.ServerId,
                            Generation = partition.Generation,
                            ContinuationIndex = continuation,
                        }),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (response.Status is not ((byte)OverviewLocatorRpcStatus.ExportComplete
                    or (byte)OverviewLocatorRpcStatus.ExportContinue))
                {
                    throw new OverviewDbPlacementException("Remote partition membership export failed. Rebuild fails closed.");
                }

                if (response.PartitionId != partition.PartitionId || response.Generation != partition.Generation)
                {
                    throw new OverviewDbPlacementException(
                        "Remote partition ownership changed during export. Rebuild fails closed.");
                }

                watermark ??= response.LastCommittedLogSeq;
                if (watermark != response.LastCommittedLogSeq)
                {
                    throw new OverviewDbPlacementException(
                        "Remote partition log watermark changed during export. Rebuild fails closed.");
                }

                foreach (var membership in response.Memberships)
                {
                    memberships.Add(new OverviewPartitionMembership
                    {
                        Newsgroup = membership.Newsgroup,
                        MessageId = membership.MessageId,
                        ArticleNumber = membership.ArticleNumber,
                    });
                }

                if (response.Status == (byte)OverviewLocatorRpcStatus.ExportComplete)
                {
                    return new PartitionMembershipSnapshot(response.LastCommittedLogSeq, [.. memberships]);
                }

                if (response.NextContinuationIndex <= continuation)
                {
                    throw new OverviewDbPlacementException("Remote partition export continuation is invalid. Rebuild fails closed.");
                }

                continuation = response.NextContinuationIndex;
            }
        }

        private async Task ValidateStagingAsync(
            string stagingDirectory,
            ulong shardId,
            ulong generation,
            Reconstruction reconstruction,
            InventorySnapshot inventory,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var store = await LocatorShardStore.OpenDirectoryAsync(
                    new LocatorShardOptions
                    {
                        DataDirectory = ResolveDataDirectory(),
                        ShardId = shardId,
                        MaxSegmentBytes = HostSegmentBytes(),
                    },
                    stagingDirectory)
                .ConfigureAwait(false);
            try
            {
                if (store.MembershipCount != reconstruction.References.Count)
                {
                    OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                    throw new LocatorShardException("Rebuilt locator membership count is inconsistent.");
                }

                foreach (var expected in reconstruction.References.Values)
                {
                    var found = store.Lookup(expected.MessageIdSpan);
                    var match = false;
                    for (var i = 0; i < found.Count; i++)
                    {
                        if (found[i].Equals(expected))
                        {
                            match = true;
                            break;
                        }
                    }

                    if (!match)
                    {
                        OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                        throw new LocatorShardException("Rebuilt locator lookup did not return the reconstructed reference.");
                    }

                    var bucketId = LocatorHash.BucketId(expected.MessageIdSpan);
                    if (inventory.Buckets[bucketId] != shardId)
                    {
                        OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                        throw new LocatorShardException("Rebuilt locator reference does not map to the target shard.");
                    }
                }

                var snapshot = store.SnapshotMemberships();
                if (snapshot.Length != reconstruction.References.Count)
                {
                    OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                    throw new LocatorShardException("Rebuilt locator index is inconsistent.");
                }

                LocatorRebuildCompletionCodec.Write(
                    stagingDirectory,
                    new LocatorRebuildCompletion
                    {
                        ShardId = shardId,
                        Generation = generation,
                        MembershipCount = reconstruction.References.Count,
                        InventoryFingerprint = inventory.Fingerprint,
                    },
                    PlatformDurableStorage.Instance);
            }
            finally
            {
                await store.DisposeAsync().ConfigureAwait(false);
            }
        }

        private async Task VerifyPublishedStoreAsync(
            string dataDirectory,
            ulong shardId,
            Reconstruction reconstruction,
            CancellationToken cancellationToken)
        {
            var live = LocatorShardStore.ShardDirectory(dataDirectory, shardId);
            var store = await LocatorShardStore.OpenDirectoryAsync(
                    new LocatorShardOptions
                    {
                        DataDirectory = dataDirectory,
                        ShardId = shardId,
                        MaxSegmentBytes = HostSegmentBytes(),
                    },
                    live)
                .ConfigureAwait(false);
            try
            {
                foreach (var expected in reconstruction.References.Values)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var found = store.Lookup(expected.MessageIdSpan);
                    var match = false;
                    for (var i = 0; i < found.Count; i++)
                    {
                        if (found[i].Equals(expected))
                        {
                            match = true;
                            break;
                        }
                    }

                    if (!match)
                    {
                        OverviewLocatorRebuildMetrics.RecordVerificationFailure();
                        throw new LocatorShardException("Published locator shard did not return a reconstructed reference.");
                    }
                }
            }
            finally
            {
                await store.DisposeAsync().ConfigureAwait(false);
            }
        }

        private async Task PublishStorageAsync(
            string dataDirectory,
            ulong shardId,
            string stagingDirectory,
            CancellationToken cancellationToken)
        {
            await ObserveAsync(LocatorRebuildCheckpoint.DuringStoragePublication, cancellationToken).ConfigureAwait(false);
            var live = LocatorShardStore.ShardDirectory(dataDirectory, shardId);
            var previous = live + ".previous";
            Directory.CreateDirectory(Path.GetDirectoryName(live)!);
            if (Directory.Exists(previous))
            {
                Directory.Delete(previous, recursive: true);
            }

            if (Directory.Exists(live))
            {
                Directory.Move(live, previous);
            }

            try
            {
                Directory.Move(stagingDirectory, live);
                PlatformDurableStorage.Instance.FlushDirectory(Path.GetDirectoryName(live)!);
            }
            catch
            {
                if (!Directory.Exists(live) && Directory.Exists(previous))
                {
                    Directory.Move(previous, live);
                }

                throw;
            }
        }

        private async Task<InventorySnapshot> CaptureInventoryAsync(
            IOverviewDbShardFence fence,
            CancellationToken cancellationToken)
        {
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            var partitions = await fence.ListPartitionsAsync(cancellationToken).ConfigureAwait(false);
            var buckets = await fence.ListLocatorBucketsAsync(cancellationToken).ConfigureAwait(false);
            var map = new ulong[OverviewDbPlacementLimits.LocatorBucketCount];
            for (var i = 0; i < buckets.Length; i++)
            {
                map[buckets[i].BucketId] = buckets[i].ShardId;
            }

            return new InventorySnapshot(partitions, map, Fingerprint(partitions, buckets));
        }

        private static byte[] Fingerprint(OverviewDbPartitionRecord[] partitions, OverviewDbLocatorBucketRecord[] buckets)
        {
            using var stream = new MemoryStream();
            using (var writer = new BinaryWriter(stream, System.Text.Encoding.UTF8, leaveOpen: true))
            {
                writer.Write(partitions.Length);
                foreach (var partition in partitions)
                {
                    writer.Write(partition.PartitionId);
                    writer.Write(partition.NewsgroupId);
                    writer.Write(partition.ServerId);
                    writer.Write(partition.Generation);
                    writer.Write((int)partition.State);
                    writer.Write((int)partition.DrainState);
                }

                writer.Write(buckets.Length);
                foreach (var bucket in buckets)
                {
                    writer.Write(bucket.BucketId);
                    writer.Write(bucket.ShardId);
                }
            }

            return SHA256.HashData(stream.ToArray());
        }

        private async Task<bool> FailClosedAsync(ulong shardId, ulong generation)
        {
            try
            {
                await _host.DetachShardAsync(shardId).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }

            OverviewDbLocatorShardRecord? live = null;
            try
            {
                live = await _catalogue.GetLocatorShardAsync(shardId).ConfigureAwait(false);
                generation = live.Generation;
            }
            catch (Exception)
            {
                return false;
            }

            if (live.ServerId != _catalogue.LocalServerId)
            {
                return true;
            }

            if (live.State is OverviewDbLocatorShardState.Copying or OverviewDbLocatorShardState.Quiescing)
            {
                return true;
            }

            if (live.State == OverviewDbLocatorShardState.Unavailable
                || live.State == OverviewDbLocatorShardState.Rebuilding)
            {
                try
                {
                    await _catalogue.MarkLocatorShardUnavailableAsync(shardId, generation).ConfigureAwait(false);
                    return true;
                }
                catch (Exception)
                {
                    return live.State != OverviewDbLocatorShardState.Open;
                }
            }

            try
            {
                await _catalogue.MarkLocatorShardUnavailableAsync(shardId, generation).ConfigureAwait(false);
                return true;
            }
            catch (Exception)
            {
                try
                {
                    live = await _catalogue.GetLocatorShardAsync(shardId).ConfigureAwait(false);
                    return live.State != OverviewDbLocatorShardState.Open;
                }
                catch (Exception)
                {
                    return false;
                }
            }
        }

        private async Task ObserveAsync(LocatorRebuildCheckpoint checkpoint, CancellationToken cancellationToken)
        {
            if (Observer is not null)
            {
                await Observer.OnCheckpointAsync(checkpoint, cancellationToken).ConfigureAwait(false);
            }
        }

        private void DiscardStaging(string dataDirectory, ulong shardId)
        {
            var staging = StagingDirectory(dataDirectory, shardId);
            if (Directory.Exists(staging))
            {
                Directory.Delete(staging, recursive: true);
            }
        }

        private static void DeletePrevious(string dataDirectory, ulong shardId)
        {
            var previous = LocatorShardStore.ShardDirectory(dataDirectory, shardId) + ".previous";
            if (Directory.Exists(previous))
            {
                Directory.Delete(previous, recursive: true);
            }
        }

        private string ResolveDataDirectory()
        {
            if (!string.IsNullOrWhiteSpace(_host.DataDirectory))
            {
                return _host.DataDirectory;
            }

            return ApplicationLocalPath.ResolveApplicationLocalPath(_options.DataDirectory, AppContext.BaseDirectory);
        }

        private long HostSegmentBytes() =>
            _host.MaxSegmentBytes > 0 ? _host.MaxSegmentBytes : _options.MaxSegmentBytes;

        private static string StagingDirectory(string dataDirectory, ulong shardId) =>
            Path.Combine(dataDirectory, "locator-rebuild", $"{shardId:x16}");

        private void PublishProgress(
            ulong shardId,
            ulong generation,
            string phase,
            int enumerated,
            int verified,
            int reconstructed,
            int duplicates,
            OverviewLocatorRebuildStatus? status)
        {
            _progress[shardId] = new OverviewLocatorRebuildProgress(
                shardId,
                generation,
                phase,
                enumerated,
                verified,
                reconstructed,
                duplicates,
                status);
        }

        private static OverviewLocatorRebuildResult Result(
            ulong shardId,
            OverviewLocatorRebuildStatus status,
            ulong generation,
            int enumerated,
            int verified,
            int reconstructed,
            int duplicates,
            string reason) =>
            new(shardId, status, generation, enumerated, verified, reconstructed, duplicates, reason);

        private static string Sanitize(Exception exception)
        {
            var text = exception.Message;
            if (text.Contains('\\') || text.Contains('/') || text.Contains("path", StringComparison.OrdinalIgnoreCase))
            {
                return "Locator rebuild failed.";
            }

            return text.Length <= 240 ? text : text[..240];
        }

        private sealed class Attempt
        {
            public CancellationTokenSource Cancellation { get; } = new();
        }

        private sealed record InventorySnapshot(
            OverviewDbPartitionRecord[] Partitions,
            ulong[] Buckets,
            byte[] Fingerprint);

        private sealed record PartitionMembershipSnapshot(
            ulong LastCommittedLogSeq,
            OverviewPartitionMembership[] Memberships);

        private sealed class Reconstruction
        {
            public Dictionary<MembershipIdentity, LocatorMembershipReference> References { get; } = [];

            public Dictionary<ulong, ulong> Watermarks { get; } = [];

            public Dictionary<ulong, List<LocatorMembershipReference>> MappedByPartition { get; } = [];

            public int PartitionsEnumerated { get; set; }

            public int PartitionsVerified { get; set; }

            public int DuplicateReferences { get; set; }
        }
    }
}
