using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Fenced locator-shard movement. Staging copies are never authoritative.
    /// </summary>
    /// <remarks>
    /// The source remains the only writable owner until the catalogue switch commits.
    /// After the switch, recovery may only complete destination activation.
    /// Fence loss fails the current attempt closed and is not continued on a reconnected session.
    /// </remarks>
    internal sealed class OverviewLocatorMovement : IOverviewLocatorMovement, IAsyncDisposable
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardHost _host;
        private readonly OverviewLocatorRpcClient _locatorClient;
        private readonly OverviewDbOptions _options;
        private readonly ILogger<OverviewLocatorMovement> _logger;
        private readonly ILocatorMoveObserver? _observer;
        private readonly ConcurrentDictionary<ulong, Attempt> _attempts = new();
        private readonly ConcurrentDictionary<ulong, OverviewLocatorMoveProgress> _progress = new();
        private readonly ConcurrentDictionary<ulong, LocatorShardStore> _staging = new();
        private int _disposed;

        /// <summary>Creates the movement coordinator.</summary>
        public OverviewLocatorMovement(
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            OverviewLocatorRpcClient locatorClient,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewLocatorMovement> logger,
            ILocatorMoveObserver? observer = null)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(locatorClient);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _host = host;
            _locatorClient = locatorClient;
            _options = options.Value;
            _logger = logger;
            _observer = observer;
        }

        /// <inheritdoc />
        public async Task<OverviewLocatorMoveResult> MoveAsync(
            ulong shardId,
            int destinationServerId,
            CancellationToken cancellationToken = default)
        {
            var started = Environment.TickCount64;
            OverviewLocatorMoveMetrics.RecordAttempt();
            var attempt = new Attempt();
            if (!_attempts.TryAdd(shardId, attempt))
            {
                return Fail(0, shardId, destinationServerId, OverviewLocatorMoveStatus.Failed, OverviewDbLocatorMovementPhase.Failed, 0, "A locator shard movement is already in progress.");
            }

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, attempt.Cancellation.Token);
            OverviewDbLocatorMovementRecord? movement = null;
            try
            {
                var live = await _catalogue.GetLocatorShardAsync(shardId, linked.Token).ConfigureAwait(false);
                var existing = await _catalogue.GetLocatorMovementAsync(shardId, linked.Token).ConfigureAwait(false);
                if (existing is not null
                    && existing.Phase == OverviewDbLocatorMovementPhase.Failed
                    && existing.DestinationServerId == destinationServerId
                    && live.ServerId == _catalogue.LocalServerId
                    && live.Generation == existing.SourceGeneration)
                {
                    movement = existing;
                }
                else if (existing is not null
                    && OverviewDbLocatorMovementPhaseNames.IsUnresolved(existing.Phase)
                    && existing.Phase != OverviewDbLocatorMovementPhase.Failed)
                {
                    if (existing.DestinationServerId != destinationServerId)
                    {
                        throw new OverviewDbPlacementException("A locator shard movement is already in progress.");
                    }

                    movement = existing;
                    if (existing.Phase is OverviewDbLocatorMovementPhase.Switched or OverviewDbLocatorMovementPhase.Activated)
                    {
                        return await ActivateDestinationAsync(existing, started, linked.Token).ConfigureAwait(false);
                    }

                    if (live.ServerId != _catalogue.LocalServerId)
                    {
                        throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
                    }
                }
                else
                {
                    if (live.ServerId != _catalogue.LocalServerId)
                    {
                        throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
                    }

                    if (live.State != OverviewDbLocatorShardState.Open
                        && live.State != OverviewDbLocatorShardState.Copying
                        && live.State != OverviewDbLocatorShardState.Quiescing
                        && live.State != OverviewDbLocatorShardState.Unavailable)
                    {
                        throw new OverviewDbPlacementException("Locator shard is not in a movable state.");
                    }

                    var destination = await _catalogue.GetServerAsync(destinationServerId, linked.Token).ConfigureAwait(false);
                    if (string.IsNullOrWhiteSpace(destination.LocatorEndpoint) || destinationServerId == _catalogue.LocalServerId)
                    {
                        throw new OverviewDbPlacementException("Locator movement destination is not registered or eligible.");
                    }

                    movement = await _catalogue.BeginLocatorMovementAsync(
                            shardId,
                            destinationServerId,
                            live.Generation,
                            linked.Token)
                        .ConfigureAwait(false);
                }

                Publish(movement, "Preparing", 0, null);
                LocatorLogMessages.MovePhase(_logger, shardId, movement.MovementId, "Preparing", destinationServerId, 0);
                await ObserveAsync(LocatorMoveCheckpoint.AfterPrepareBeforeStaging, linked.Token).ConfigureAwait(false);
                var destEndpoint = await DestinationEndpointAsync(movement.DestinationServerId, linked.Token).ConfigureAwait(false);
                await CallDestAsync(
                        destEndpoint,
                        ControlRequest(OverviewLocatorRpc.OperationMovePrepare, movement, live.Generation),
                        linked.Token)
                    .ConfigureAwait(false);

                if (movement.Phase is OverviewDbLocatorMovementPhase.Preparing
                    or OverviewDbLocatorMovementPhase.Copying
                    or OverviewDbLocatorMovementPhase.Failed)
                {
                    var copied = await CopyShardAsync(movement, destEndpoint, catchUp: false, linked.Token).ConfigureAwait(false);
                    OverviewLocatorMoveMetrics.RecordCopy(copied.Records, copied.Bytes);
                    await _catalogue.UpdateLocatorMovementAsync(
                            movement.MovementId,
                            OverviewDbLocatorMovementPhase.Copying,
                            copied.SourceLogSeq,
                            copied.DestinationLogSeq,
                            copied.Records,
                            linked.Token)
                        .ConfigureAwait(false);
                    Publish(movement, "Copying", copied.Records, null);
                    await ObserveAsync(LocatorMoveCheckpoint.AfterCopyBeforeQuiesce, linked.Token).ConfigureAwait(false);
                    await QuiesceSourceAsync(movement, linked.Token).ConfigureAwait(false);
                }

                live = await _catalogue.GetLocatorShardAsync(shardId, linked.Token).ConfigureAwait(false);
                movement = await RequireMovementAsync(shardId, movement.MovementId, linked.Token).ConfigureAwait(false);
                if (movement.Phase is OverviewDbLocatorMovementPhase.Quiescing
                    or OverviewDbLocatorMovementPhase.Drained
                    or OverviewDbLocatorMovementPhase.Copying
                    or OverviewDbLocatorMovementPhase.Failed)
                {
                    await ObserveAsync(LocatorMoveCheckpoint.AfterDrainBeforeCatchUp, linked.Token).ConfigureAwait(false);
                    var caught = await CopyShardAsync(movement, destEndpoint, catchUp: true, linked.Token).ConfigureAwait(false);
                    OverviewLocatorMoveMetrics.RecordCatchUp(caught.Records);
                    var source = await SnapshotSourceAsync(shardId, linked.Token).ConfigureAwait(false);
                    var verified = await CallDestAsync(
                            destEndpoint,
                            ControlRequest(OverviewLocatorRpc.OperationMoveVerify, movement, live.Generation),
                            linked.Token)
                        .ConfigureAwait(false);
                    var sourceFingerprint = LocatorMoveVerifier.Fingerprint(source.Memberships);
                    if (verified.RecordCount != source.Memberships.Length
                        || !verified.Fingerprint.AsSpan().SequenceEqual(sourceFingerprint))
                    {
                        OverviewLocatorMoveMetrics.RecordVerificationFailure();
                        throw new OverviewDbPlacementException("Destination staging verification failed. Movement fails closed.");
                    }

                    var destMemberships = await ExportRemoteStagingAsync(movement, destEndpoint, live.Generation, linked.Token)
                        .ConfigureAwait(false);
                    try
                    {
                        LocatorMoveVerifier.VerifyExact(source.Memberships, destMemberships);
                    }
                    catch (OverviewDbPlacementException)
                    {
                        OverviewLocatorMoveMetrics.RecordVerificationFailure();
                        throw;
                    }
                    await _catalogue.UpdateLocatorMovementAsync(
                            movement.MovementId,
                            OverviewDbLocatorMovementPhase.CaughtUp,
                            source.LastCommittedLogSeq,
                            verified.LastCommittedLogSeq,
                            source.Memberships.Length,
                            linked.Token)
                        .ConfigureAwait(false);
                    Publish(movement, "CaughtUp", source.Memberships.Length, null);
                }

                await ObserveAsync(LocatorMoveCheckpoint.AfterVerifyBeforeSwitch, linked.Token).ConfigureAwait(false);
                try
                {
                    await _catalogue.SwitchLocatorMovementAsync(movement.MovementId, linked.Token).ConfigureAwait(false);
                    OverviewLocatorMoveMetrics.RecordSwitch(true);
                }
                catch (Exception)
                {
                    OverviewLocatorMoveMetrics.RecordSwitch(false);
                    var resolved = await _catalogue.GetLocatorShardAsync(shardId, CancellationToken.None).ConfigureAwait(false);
                    var current = await _catalogue.GetLocatorMovementAsync(shardId, CancellationToken.None).ConfigureAwait(false);
                    if (current is null
                        || current.MovementId != movement.MovementId
                        || resolved.ServerId != movement.DestinationServerId)
                    {
                        throw;
                    }
                }

                await ObserveAsync(LocatorMoveCheckpoint.AfterSwitchBeforeActivate, linked.Token).ConfigureAwait(false);
                await _host.DetachShardAsync(shardId).ConfigureAwait(false);
                return await ActivateDestinationAsync(movement, started, linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (attempt.Cancellation.IsCancellationRequested)
            {
                return await CancelBeforeSwitchAsync(shardId, destinationServerId, movement, started).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var phase = movement?.Phase ?? OverviewDbLocatorMovementPhase.Failed;
                var status = OverviewLocatorMoveStatus.Failed;
                if (movement is not null)
                {
                    try
                    {
                        var current = await _catalogue.GetLocatorMovementAsync(shardId, CancellationToken.None)
                            .ConfigureAwait(false);
                        var live = await _catalogue.GetLocatorShardAsync(shardId, CancellationToken.None)
                            .ConfigureAwait(false);
                        if (current is not null
                            && current.MovementId == movement.MovementId
                            && current.Phase is not OverviewDbLocatorMovementPhase.Switched
                            and not OverviewDbLocatorMovementPhase.Activated
                            and not OverviewDbLocatorMovementPhase.Completed
                            && live.ServerId == movement.SourceServerId)
                        {
                            await _catalogue.UpdateLocatorMovementAsync(
                                    movement.MovementId,
                                    OverviewDbLocatorMovementPhase.Failed,
                                    current.SourceLogSeq,
                                    current.DestinationLogSeq,
                                    current.RecordCount,
                                    CancellationToken.None)
                                .ConfigureAwait(false);
                            phase = OverviewDbLocatorMovementPhase.Failed;
                        }
                        else if (current is not null)
                        {
                            phase = current.Phase;
                            if (current.Phase is OverviewDbLocatorMovementPhase.Switched
                                or OverviewDbLocatorMovementPhase.Activated
                                || live.ServerId != movement.SourceServerId)
                            {
                                status = OverviewLocatorMoveStatus.Indeterminate;
                            }
                        }
                        else
                        {
                            status = OverviewLocatorMoveStatus.Indeterminate;
                        }
                    }
                    catch (Exception)
                    {
                        status = OverviewLocatorMoveStatus.Indeterminate;
                    }
                }
                else
                {
                    try
                    {
                        _ = await _catalogue.GetLocatorShardAsync(shardId, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        status = OverviewLocatorMoveStatus.Indeterminate;
                    }
                }

                if (ex.Message.Contains("indeterminate", StringComparison.OrdinalIgnoreCase))
                {
                    status = OverviewLocatorMoveStatus.Indeterminate;
                }

                LocatorLogMessages.MoveFailed(_logger, shardId, movement?.MovementId ?? 0, "Locator movement failed.");
                var result = Fail(
                    movement?.MovementId ?? 0,
                    shardId,
                    destinationServerId,
                    status,
                    phase,
                    movement?.RecordCount ?? 0,
                    ClassifyFailure(ex));
                OverviewLocatorMoveMetrics.RecordOutcome(result.Status, Environment.TickCount64 - started);
                _ = ex;
                return result;
            }
            finally
            {
                _attempts.TryRemove(shardId, out _);
                attempt.Dispose();
            }
        }

        /// <inheritdoc />
        public OverviewLocatorMoveProgress? TryGetProgress(ulong shardId) =>
            _progress.TryGetValue(shardId, out var progress) ? progress : null;

        /// <inheritdoc />
        public bool TryCancel(ulong shardId)
        {
            if (!_attempts.TryGetValue(shardId, out var attempt))
            {
                return false;
            }

            var progress = TryGetProgress(shardId);
            if (progress is not null
                && progress.Phase is "Switched" or "Activated" or "Completed")
            {
                return false;
            }

            attempt.Cancellation.Cancel();
            return true;
        }

        /// <inheritdoc />
        public async Task RecoverAsync(CancellationToken cancellationToken = default)
        {
            OverviewLocatorMoveMetrics.RecordRecovery();
            var shards = await _catalogue.ListLocatorShardsAsync(cancellationToken).ConfigureAwait(false);
            foreach (var shard in shards)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var movement = await _catalogue.GetLocatorMovementAsync(shard.ShardId, cancellationToken).ConfigureAwait(false);
                if (movement is null || !OverviewDbLocatorMovementPhaseNames.IsUnresolved(movement.Phase)
                    || movement.Phase == OverviewDbLocatorMovementPhase.Failed)
                {
                    continue;
                }

                if (movement.Phase is OverviewDbLocatorMovementPhase.Switched or OverviewDbLocatorMovementPhase.Activated
                    && shard.ServerId == _catalogue.LocalServerId)
                {
                    await ActivateDestinationAsync(movement, Environment.TickCount64, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                if (movement.Phase is OverviewDbLocatorMovementPhase.Switched
                        or OverviewDbLocatorMovementPhase.Activated
                        or OverviewDbLocatorMovementPhase.Completed
                    && movement.SourceServerId == _catalogue.LocalServerId
                    && shard.ServerId != _catalogue.LocalServerId)
                {
                    await _host.DetachShardAsync(shard.ShardId).ConfigureAwait(false);
                }

                if (shard.ServerId == _catalogue.LocalServerId
                    && movement.SourceServerId == _catalogue.LocalServerId)
                {
                    await MoveAsync(shard.ShardId, movement.DestinationServerId, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        /// <summary>Handles one destination or source movement RPC.</summary>
        public async Task<OverviewLocatorMoveRpcResponse> HandleMoveAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            try
            {
                return request.Operation switch
                {
                    OverviewLocatorRpc.OperationExportShard => await HandleExportShardAsync(request, cancellationToken)
                        .ConfigureAwait(false),
                    OverviewLocatorRpc.OperationMovePrepare => await HandlePrepareAsync(request, cancellationToken)
                        .ConfigureAwait(false),
                    OverviewLocatorRpc.OperationMoveApply => await HandleApplyAsync(request, cancellationToken)
                        .ConfigureAwait(false),
                    OverviewLocatorRpc.OperationMoveVerify => await HandleVerifyAsync(request, cancellationToken)
                        .ConfigureAwait(false),
                    OverviewLocatorRpc.OperationMoveActivate => await HandleActivateAsync(request, cancellationToken)
                        .ConfigureAwait(false),
                    _ => MoveFail(request, OverviewLocatorRpcStatus.InvalidRequest, "Locator RPC operation is invalid."),
                };
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _ = ex;
                return MoveFail(request, OverviewLocatorRpcStatus.Indeterminate, "Locator movement RPC failed.");
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            foreach (var store in _staging.Values)
            {
                await store.DisposeAsync().ConfigureAwait(false);
            }

            _staging.Clear();
        }

        private async Task<OverviewLocatorMoveResult> ActivateDestinationAsync(
            OverviewDbLocatorMovementRecord movement,
            long started,
            CancellationToken cancellationToken)
        {
            var live = await _catalogue.GetLocatorShardAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId != movement.DestinationServerId)
            {
                throw new OverviewDbPlacementException("Locator ownership switch outcome is indeterminate. Movement fails closed.");
            }

            if (_catalogue.LocalServerId == movement.DestinationServerId)
            {
                var activate = await HandleActivateAsync(
                        ControlRequest(OverviewLocatorRpc.OperationMoveActivate, movement, live.Generation),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (activate.Status != (byte)OverviewLocatorRpcStatus.MoveCompleted)
                {
                    throw new OverviewDbPlacementException("Destination activation failed. The shard remains unavailable.");
                }
            }
            else
            {
                var endpoint = await DestinationEndpointAsync(movement.DestinationServerId, cancellationToken)
                    .ConfigureAwait(false);
                var activate = await CallDestAsync(
                        endpoint,
                        ControlRequest(OverviewLocatorRpc.OperationMoveActivate, movement, live.Generation),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (activate.Status != (byte)OverviewLocatorRpcStatus.MoveCompleted)
                {
                    throw new OverviewDbPlacementException("Destination activation failed. The shard remains unavailable.");
                }
            }

            await ObserveAsync(LocatorMoveCheckpoint.AfterActivateBeforeComplete, cancellationToken).ConfigureAwait(false);
            live = await _catalogue.GetLocatorShardAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            if (_catalogue.LocalServerId == movement.DestinationServerId)
            {
                var complete = await HandleActivateAsync(
                        ControlRequest(OverviewLocatorRpc.OperationMoveActivate, movement, live.Generation),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (complete.Status != (byte)OverviewLocatorRpcStatus.MoveCompleted)
                {
                    throw new OverviewDbPlacementException("Destination activation failed. The shard remains unavailable.");
                }
            }
            else
            {
                var endpoint = await DestinationEndpointAsync(movement.DestinationServerId, cancellationToken)
                    .ConfigureAwait(false);
                var complete = await CallDestAsync(
                        endpoint,
                        ControlRequest(OverviewLocatorRpc.OperationMoveActivate, movement, live.Generation),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (complete.Status != (byte)OverviewLocatorRpcStatus.MoveCompleted)
                {
                    throw new OverviewDbPlacementException("Destination activation failed. The shard remains unavailable.");
                }
            }
            var completed = await _catalogue.GetLocatorMovementAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            var result = new OverviewLocatorMoveResult(
                movement.MovementId,
                movement.ShardId,
                movement.DestinationServerId,
                OverviewLocatorMoveStatus.Completed,
                completed?.Phase ?? OverviewDbLocatorMovementPhase.Completed,
                completed?.RecordCount ?? movement.RecordCount,
                string.Empty);
            Publish(movement, "Completed", result.RecordsCopied, result.Status);
            OverviewLocatorMoveMetrics.RecordOutcome(result.Status, Environment.TickCount64 - started);
            LocatorLogMessages.MoveFinished(_logger, movement.ShardId, movement.MovementId, "Completed", Environment.TickCount64 - started);
            return result;
        }

        private async Task QuiesceSourceAsync(OverviewDbLocatorMovementRecord movement, CancellationToken cancellationToken)
        {
            if (_host.TryGetShard(movement.ShardId, out var shard))
            {
                await shard.QuiesceWritesAsync().ConfigureAwait(false);
            }

            await _catalogue.UpdateLocatorMovementAsync(
                    movement.MovementId,
                    OverviewDbLocatorMovementPhase.Quiescing,
                    0,
                    0,
                    0,
                    cancellationToken)
                .ConfigureAwait(false);
            await ObserveAsync(LocatorMoveCheckpoint.DuringSourceDrain, cancellationToken).ConfigureAwait(false);
            if (_host.TryGetShard(movement.ShardId, out shard))
            {
                await shard.QuiesceWritesAsync().ConfigureAwait(false);
            }

            await _catalogue.UpdateLocatorMovementAsync(
                    movement.MovementId,
                    OverviewDbLocatorMovementPhase.Drained,
                    0,
                    0,
                    0,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        private async Task<(int Records, int Bytes, ulong SourceLogSeq, ulong DestinationLogSeq)> CopyShardAsync(
            OverviewDbLocatorMovementRecord movement,
            string destEndpoint,
            bool catchUp,
            CancellationToken cancellationToken)
        {
            await ObserveAsync(
                    catchUp ? LocatorMoveCheckpoint.DuringCatchUp : LocatorMoveCheckpoint.DuringInitialCopy,
                    cancellationToken)
                .ConfigureAwait(false);
            var snapshot = await SnapshotSourceAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            var continuation = 0;
            var bytes = 0;
            while (continuation < snapshot.Memberships.Length || (continuation == 0 && snapshot.Memberships.Length == 0))
            {
                cancellationToken.ThrowIfCancellationRequested();
                var page = snapshot.Memberships.Skip(continuation).Take(OverviewLocatorRpc.MaxExportMemberships).ToArray();
                var apply = new OverviewLocatorMoveRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationMoveApply,
                    MovementId = movement.MovementId,
                    ShardId = movement.ShardId,
                    ServerId = _catalogue.LocalServerId,
                    Generation = movement.SourceGeneration,
                    ContinuationIndex = (uint)continuation,
                    Memberships = [.. page.Select(ToMoveMembership)],
                };
                var response = await CallDestAsync(destEndpoint, apply, cancellationToken).ConfigureAwait(false);
                if (response.Status is not ((byte)OverviewLocatorRpcStatus.Durable)
                    and not ((byte)OverviewLocatorRpcStatus.AlreadyPresent)
                    and not ((byte)OverviewLocatorRpcStatus.MoveCompleted))
                {
                    throw new OverviewDbPlacementException("Destination staging apply failed. Movement fails closed.");
                }

                foreach (var membership in page)
                {
                    bytes += membership.MessageIdBytes.Length + membership.NewsgroupBytes.Length;
                }

                continuation += page.Length;
                if (snapshot.Memberships.Length == 0)
                {
                    break;
                }
            }

            var verify = await CallDestAsync(
                    destEndpoint,
                    ControlRequest(OverviewLocatorRpc.OperationMoveVerify, movement, movement.SourceGeneration),
                    cancellationToken)
                .ConfigureAwait(false);
            return (snapshot.Memberships.Length, bytes, snapshot.LastCommittedLogSeq, verify.LastCommittedLogSeq);
        }

        private async Task<(LocatorMembershipReference[] Memberships, ulong LastCommittedLogSeq)> SnapshotSourceAsync(
            ulong shardId,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_host.TryGetShard(shardId, out var shard))
            {
                return (shard.SnapshotMemberships(), shard.LastCommittedLogSeq);
            }

            var dataDirectory = ResolveDataDirectory();
            var store = await LocatorShardStore.OpenAsync(new LocatorShardOptions
            {
                DataDirectory = dataDirectory,
                ShardId = shardId,
                MaxSegmentBytes = HostSegmentBytes(),
            }).ConfigureAwait(false);
            try
            {
                return (store.SnapshotMemberships(), store.LastCommittedLogSeq);
            }
            finally
            {
                await store.DisposeAsync().ConfigureAwait(false);
            }
        }

        private async Task<OverviewLocatorMoveRpcResponse> HandleExportShardAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            var live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
            var movement = await RequireMovementAsync(request.ShardId, request.MovementId, cancellationToken)
                .ConfigureAwait(false);
            LocatorMembershipReference[] memberships;
            ulong logSeq;
            ulong generation = live.Generation;
            if (movement.DestinationServerId == _catalogue.LocalServerId && _staging.TryGetValue(request.ShardId, out var staging))
            {
                memberships = staging.SnapshotMemberships();
                logSeq = staging.LastCommittedLogSeq;
            }
            else if (live.ServerId == _catalogue.LocalServerId && movement.SourceServerId == _catalogue.LocalServerId)
            {
                var snapshot = await SnapshotSourceAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
                memberships = snapshot.Memberships;
                logSeq = snapshot.LastCommittedLogSeq;
            }
            else
            {
                return MoveFail(request, OverviewLocatorRpcStatus.OwnershipMismatch, "Local server is not the recorded locator shard owner.");
            }

            var snapshotMemberships = memberships;
            var snapshotLogSeq = logSeq;
            if (request.ContinuationIndex > (uint)snapshotMemberships.Length)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.InvalidRequest, "Export continuation is invalid.");
            }

            var page = snapshotMemberships.Skip((int)request.ContinuationIndex).Take(OverviewLocatorRpc.MaxExportMemberships)
                .Select(ToMoveMembership)
                .ToArray();
            var next = request.ContinuationIndex + (uint)page.Length;
            return new OverviewLocatorMoveRpcResponse
            {
                Status = (byte)(next >= snapshotMemberships.Length
                    ? OverviewLocatorRpcStatus.ExportComplete
                    : OverviewLocatorRpcStatus.ExportContinue),
                MovementId = request.MovementId,
                ShardId = request.ShardId,
                Generation = generation,
                LastCommittedLogSeq = snapshotLogSeq,
                NextContinuationIndex = next,
                RecordCount = snapshotMemberships.Length,
                Memberships = page,
            };
        }

        private async Task<OverviewLocatorMoveRpcResponse> HandlePrepareAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            var movement = await RequireMovementAsync(request.ShardId, request.MovementId, cancellationToken)
                .ConfigureAwait(false);
            if (movement.DestinationServerId != _catalogue.LocalServerId)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.OwnershipMismatch, "Local server is not the recorded movement destination.");
            }

            var live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId == _catalogue.LocalServerId && live.State == OverviewDbLocatorShardState.Open)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.InvalidRequest, "Destination already owns an authoritative copy.");
            }

            await EnsureStagingAsync(request.ShardId).ConfigureAwait(false);
            return Completed(request, live.Generation, 0, 0, []);
        }

        private async Task<OverviewLocatorMoveRpcResponse> HandleApplyAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            var movement = await RequireMovementAsync(request.ShardId, request.MovementId, cancellationToken)
                .ConfigureAwait(false);
            if (movement.DestinationServerId != _catalogue.LocalServerId)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.OwnershipMismatch, "Local server is not the recorded movement destination.");
            }

            var live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId == _catalogue.LocalServerId)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.ShardNotWritable, "Destination is not authoritative before the switch.");
            }

            var staging = await EnsureStagingAsync(request.ShardId).ConfigureAwait(false);
            foreach (var membership in request.Memberships)
            {
                var status = await staging.UpsertAsync(
                        membership.MessageId,
                        membership.Newsgroup,
                        membership.PartitionId,
                        membership.ArticleNumber,
                        cancellationToken)
                    .ConfigureAwait(false);
                if (status is not LocatorUpsertStatus.Inserted and not LocatorUpsertStatus.AlreadyPresent)
                {
                    return MoveFail(request, OverviewLocatorRpcStatus.Conflict, "Destination staging rejected a membership.");
                }
            }

            return Completed(request, live.Generation, staging.LastCommittedLogSeq, staging.SnapshotMemberships().Length, []);
        }

        private async Task<OverviewLocatorMoveRpcResponse> HandleVerifyAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            var movement = await RequireMovementAsync(request.ShardId, request.MovementId, cancellationToken)
                .ConfigureAwait(false);
            if (movement.DestinationServerId != _catalogue.LocalServerId
                && movement.SourceServerId != _catalogue.LocalServerId)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.OwnershipMismatch, "Local server is not part of this movement.");
            }

            LocatorMembershipReference[] memberships;
            ulong logSeq;
            if (_staging.TryGetValue(request.ShardId, out var staging))
            {
                memberships = staging.SnapshotMemberships();
                logSeq = staging.LastCommittedLogSeq;
            }
            else
            {
                var snapshot = await SnapshotSourceAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
                memberships = snapshot.Memberships;
                logSeq = snapshot.LastCommittedLogSeq;
            }

            var live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
            return Completed(request, live.Generation, logSeq, memberships.Length, LocatorMoveVerifier.Fingerprint(memberships));
        }

        private async Task<OverviewLocatorMoveRpcResponse> HandleActivateAsync(
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            var live = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
            var movement = await RequireMovementAsync(request.ShardId, request.MovementId, cancellationToken)
                .ConfigureAwait(false);
            if (live.ServerId != _catalogue.LocalServerId || movement.DestinationServerId != _catalogue.LocalServerId)
            {
                return MoveFail(request, OverviewLocatorRpcStatus.OwnershipMismatch, "Local server is not the recorded locator shard owner.");
            }

            if (live.State == OverviewDbLocatorShardState.Open && _host.TryGetShard(request.ShardId, out _))
            {
                if (movement.Phase != OverviewDbLocatorMovementPhase.Completed)
                {
                    await _catalogue.CompleteLocatorMovementAsync(request.MovementId, cancellationToken).ConfigureAwait(false);
                }

                return Completed(request, live.Generation, 0, movement.RecordCount, []);
            }

            if (movement.Phase == OverviewDbLocatorMovementPhase.Activated && _host.TryGetShard(request.ShardId, out _))
            {
                await _catalogue.CompleteLocatorMovementAsync(request.MovementId, cancellationToken).ConfigureAwait(false);
                return Completed(request, live.Generation, 0, movement.RecordCount, []);
            }

            var dataDirectory = ResolveDataDirectory();
            var stagingDirectory = StagingDirectory(dataDirectory, request.ShardId);
            if (_staging.TryRemove(request.ShardId, out var staging))
            {
                await staging.DisposeAsync().ConfigureAwait(false);
            }

            if (!Directory.Exists(stagingDirectory) && !Directory.Exists(LocatorShardStore.ShardDirectory(dataDirectory, request.ShardId)))
            {
                return MoveFail(request, OverviewLocatorRpcStatus.ShardUnavailable, "Destination staging is missing.");
            }

            if (Directory.Exists(stagingDirectory))
            {
                PublishStaging(dataDirectory, request.ShardId, stagingDirectory);
            }

            await using (var fence = await _catalogue.AcquireShardControlFenceAsync(request.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false))
            {
                var confirmed = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
                if (confirmed.ServerId != _catalogue.LocalServerId || confirmed.Generation != live.Generation)
                {
                    return MoveFail(request, OverviewLocatorRpcStatus.GenerationMismatch, "Locator shard owner or generation changed.");
                }
            }

            if (!_host.TryGetShard(request.ShardId, out _))
            {
                await _host.AttachOpenedShardAsync(request.ShardId, live.Generation, cancellationToken).ConfigureAwait(false);
            }

            await _catalogue.MarkLocatorShardStoreInitializedAsync(request.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false);
            await _catalogue.UpdateLocatorMovementAsync(
                    request.MovementId,
                    OverviewDbLocatorMovementPhase.Activated,
                    movement.SourceLogSeq,
                    movement.DestinationLogSeq,
                    movement.RecordCount,
                    cancellationToken)
                .ConfigureAwait(false);
            var opened = await _catalogue.GetLocatorShardAsync(request.ShardId, cancellationToken).ConfigureAwait(false);
            return Completed(request, opened.Generation, 0, movement.RecordCount, []);
        }

        private async Task<LocatorShardStore> EnsureStagingAsync(ulong shardId)
        {
            if (_staging.TryGetValue(shardId, out var existing))
            {
                return existing;
            }

            var directory = StagingDirectory(ResolveDataDirectory(), shardId);
            Directory.CreateDirectory(directory);
            var store = await LocatorShardStore.OpenDirectoryAsync(
                    new LocatorShardOptions
                    {
                        DataDirectory = ResolveDataDirectory(),
                        ShardId = shardId,
                        MaxSegmentBytes = HostSegmentBytes(),
                    },
                    directory)
                .ConfigureAwait(false);
            if (!_staging.TryAdd(shardId, store))
            {
                await store.DisposeAsync().ConfigureAwait(false);
                return _staging[shardId];
            }

            return store;
        }

        private static void PublishStaging(string dataDirectory, ulong shardId, string stagingDirectory)
        {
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

            Directory.Move(stagingDirectory, live);
        }

        private async Task<OverviewLocatorMoveResult> CancelBeforeSwitchAsync(
            ulong shardId,
            int destinationServerId,
            OverviewDbLocatorMovementRecord? movement,
            long started)
        {
            if (movement is null)
            {
                return Fail(0, shardId, destinationServerId, OverviewLocatorMoveStatus.Cancelled, OverviewDbLocatorMovementPhase.Cancelled, 0, "Locator movement was cancelled.");
            }

            var live = await _catalogue.GetLocatorShardAsync(shardId, CancellationToken.None).ConfigureAwait(false);
            var current = await _catalogue.GetLocatorMovementAsync(shardId, CancellationToken.None).ConfigureAwait(false);
            if (current is not null
                && current.Phase is OverviewDbLocatorMovementPhase.Switched
                    or OverviewDbLocatorMovementPhase.Activated
                    or OverviewDbLocatorMovementPhase.Completed)
            {
                return Fail(movement.MovementId, shardId, destinationServerId, OverviewLocatorMoveStatus.Failed, current.Phase, current.RecordCount, "Locator movement ownership has already switched. Cancellation is refused.");
            }

            if (live.ServerId == _catalogue.LocalServerId)
            {
                await _catalogue.CancelLocatorMovementAsync(movement.MovementId, CancellationToken.None).ConfigureAwait(false);
                if (_host.TryGetShard(shardId, out var shard))
                {
                    shard.ResumeWrites();
                }
            }

            var result = Fail(movement.MovementId, shardId, destinationServerId, OverviewLocatorMoveStatus.Cancelled, OverviewDbLocatorMovementPhase.Cancelled, movement.RecordCount, "Locator movement was cancelled.");
            OverviewLocatorMoveMetrics.RecordOutcome(result.Status, Environment.TickCount64 - started);
            return result;
        }

        private async Task<LocatorMembershipReference[]> ExportRemoteStagingAsync(
            OverviewDbLocatorMovementRecord movement,
            string destEndpoint,
            ulong generation,
            CancellationToken cancellationToken)
        {
            var memberships = new List<LocatorMembershipReference>();
            uint continuation = 0;
            while (true)
            {
                var response = await CallDestAsync(
                        destEndpoint,
                        new OverviewLocatorMoveRpcRequest
                        {
                            Operation = OverviewLocatorRpc.OperationExportShard,
                            MovementId = movement.MovementId,
                            ShardId = movement.ShardId,
                            ServerId = movement.DestinationServerId,
                            Generation = generation,
                            ContinuationIndex = continuation,
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
                foreach (var membership in response.Memberships)
                {
                    memberships.Add(new LocatorMembershipReference(
                        membership.MessageId,
                        membership.Newsgroup,
                        membership.PartitionId,
                        membership.ArticleNumber));
                }

                continuation = response.NextContinuationIndex;
                if (response.Status == (byte)OverviewLocatorRpcStatus.ExportComplete)
                {
                    return [.. memberships];
                }

                if (response.Status != (byte)OverviewLocatorRpcStatus.ExportContinue)
                {
                    throw new OverviewDbPlacementException("Destination staging export failed. Movement fails closed.");
                }
            }
        }

        private async Task<OverviewLocatorMoveRpcResponse> CallDestAsync(
            string endpoint,
            OverviewLocatorMoveRpcRequest request,
            CancellationToken cancellationToken)
        {
            var response = await _locatorClient.CallMoveAsync(
                    endpoint,
                    OverviewLocatorRpc.EncodeMoveRequest(request),
                    cancellationToken)
                .ConfigureAwait(false);
            if (response.Status is (byte)OverviewLocatorRpcStatus.MoveCompleted
                or (byte)OverviewLocatorRpcStatus.Durable
                or (byte)OverviewLocatorRpcStatus.AlreadyPresent
                or (byte)OverviewLocatorRpcStatus.ExportComplete
                or (byte)OverviewLocatorRpcStatus.ExportContinue)
            {
                return response;
            }

            throw new OverviewDbPlacementException("Destination movement RPC failed. Movement fails closed.");
        }

        private async Task<string> DestinationEndpointAsync(int destinationServerId, CancellationToken cancellationToken)
        {
            var server = await _catalogue.GetServerAsync(destinationServerId, cancellationToken).ConfigureAwait(false);
            if (string.IsNullOrWhiteSpace(server.LocatorEndpoint))
            {
                throw new OverviewDbPlacementException("Locator movement destination is not registered or eligible.");
            }

            return server.LocatorEndpoint;
        }

        private async Task<OverviewDbLocatorMovementRecord> RequireMovementAsync(
            ulong shardId,
            ulong movementId,
            CancellationToken cancellationToken)
        {
            var movement = await _catalogue.GetLocatorMovementAsync(shardId, cancellationToken).ConfigureAwait(false);
            if (movement is null || movement.MovementId != movementId)
            {
                throw new OverviewDbPlacementException("Locator movement identity is stale.");
            }

            return movement;
        }

        private Task ObserveAsync(LocatorMoveCheckpoint checkpoint, CancellationToken cancellationToken) =>
            _observer is null ? Task.CompletedTask : _observer.OnCheckpointAsync(checkpoint, cancellationToken);

        private void Publish(OverviewDbLocatorMovementRecord movement, string phase, int records, OverviewLocatorMoveStatus? status) =>
            _progress[movement.ShardId] = new OverviewLocatorMoveProgress(
                movement.MovementId,
                movement.ShardId,
                movement.DestinationServerId,
                phase,
                records,
                status);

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
            Path.Combine(dataDirectory, "locator-move", $"{shardId:x16}");

        private static OverviewLocatorMoveRpcRequest ControlRequest(
            byte operation,
            OverviewDbLocatorMovementRecord movement,
            ulong generation) =>
            new()
            {
                Operation = operation,
                MovementId = movement.MovementId,
                ShardId = movement.ShardId,
                ServerId = movement.DestinationServerId,
                Generation = generation,
            };

        private static OverviewLocatorMoveMembership ToMoveMembership(LocatorMembershipReference membership) =>
            new()
            {
                Newsgroup = membership.Newsgroup,
                MessageId = membership.MessageId,
                PartitionId = membership.PartitionId,
                ArticleNumber = membership.ArticleNumber,
            };

        private static OverviewLocatorMoveRpcResponse Completed(
            OverviewLocatorMoveRpcRequest request,
            ulong generation,
            ulong logSeq,
            int recordCount,
            byte[] fingerprint) =>
            new()
            {
                Status = (byte)OverviewLocatorRpcStatus.MoveCompleted,
                MovementId = request.MovementId,
                ShardId = request.ShardId,
                Generation = generation,
                LastCommittedLogSeq = logSeq,
                RecordCount = recordCount,
                Fingerprint = fingerprint,
            };

        private static OverviewLocatorMoveRpcResponse MoveFail(
            OverviewLocatorMoveRpcRequest request,
            OverviewLocatorRpcStatus status,
            string reason) =>
            new()
            {
                Status = (byte)status,
                MovementId = request.MovementId,
                ShardId = request.ShardId,
                FailureReason = reason,
            };

        private static string ClassifyFailure(Exception exception)
        {
            var message = exception.Message;
            if (string.IsNullOrWhiteSpace(message)
                || message.Contains('\\', StringComparison.Ordinal)
                || message.Contains('/', StringComparison.Ordinal))
            {
                return "Locator movement failed.";
            }

            return message.Length > 240 ? message[..240] : message;
        }

        private static OverviewLocatorMoveResult Fail(
            ulong movementId,
            ulong shardId,
            int destinationServerId,
            OverviewLocatorMoveStatus status,
            OverviewDbLocatorMovementPhase phase,
            int records,
            string reason) =>
            new(movementId, shardId, destinationServerId, status, phase, records, reason);

        private sealed class Attempt : IDisposable
        {
            public CancellationTokenSource Cancellation { get; } = new();

            public void Dispose() => Cancellation.Dispose();
        }
    }
}
