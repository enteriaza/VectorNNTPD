using System.Net.Sockets;
using Microsoft.Extensions.Logging;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Publishes one replacement Open tail after the previous tail is sealed and drain-complete.
    /// </summary>
    /// <remarks>
    /// The owner host re-verifies local drain state when it can open the predecessor, proves the
    /// recorded endpoint accepts TCP, opens the Creating partition under <c>writer.ovlk</c>, then
    /// commits the initial grant and Open tail. A retry returns the same replacement identity.
    /// When the production owner already holds the predecessor writer lock, catalogue drain
    /// completion remains the durable eligibility record and the replacement is still opened locally
    /// before Open is published.
    /// </remarks>
    internal sealed class OverviewDbReplacementTailPublisher
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly OverviewStore _store;
        private readonly ILogger? _logger;

        /// <summary>Creates a publisher over the live catalogue and local store.</summary>
        /// <param name="catalogue">MySQL-primary placement authority.</param>
        /// <param name="store">Local partition store owned by this process.</param>
        /// <param name="logger">Optional structured logger. Connection strings and article bodies are never logged.</param>
        public OverviewDbReplacementTailPublisher(
            IOverviewDbPlacementCatalogue catalogue,
            OverviewStore store,
            ILogger? logger = null)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(store);
            _catalogue = catalogue;
            _store = store;
            _logger = logger;
        }

        /// <summary>
        /// Publishes or returns the unique replacement tail for <paramref name="previousPartitionId"/>.
        /// </summary>
        /// <param name="newsgroupId">Logical newsgroup.</param>
        /// <param name="previousPartitionId">Sealed predecessor.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The Open replacement partition.</returns>
        /// <exception cref="OverviewDbPlacementException">
        /// Thrown when drain is incomplete, the owner is unready, or the catalogue transition fails closed.
        /// </exception>
        public async Task<OverviewDbPartitionRecord> PublishAsync(
            ulong newsgroupId,
            ulong previousPartitionId,
            CancellationToken cancellationToken = default)
        {
            var previous = await _catalogue.GetPartitionAsync(previousPartitionId, cancellationToken).ConfigureAwait(false);
            if (previous.NewsgroupId != newsgroupId)
            {
                throw new OverviewDbPlacementException("Replacement publication requires the current sealed tail.");
            }

            var existing = await _catalogue.TryGetReplacementTailAsync(previousPartitionId, cancellationToken)
                .ConfigureAwait(false);
            if (existing is { State: OverviewDbPartitionState.Open })
            {
                var group = await _catalogue.GetNewsgroupAsync(newsgroupId, cancellationToken).ConfigureAwait(false);
                if (group.TailPartitionId != existing.PartitionId)
                {
                    throw new OverviewDbPlacementException("Published replacement is not the current writable tail.");
                }

                await EnsureOwnerReadyAsync(existing.ServerId, cancellationToken).ConfigureAwait(false);
                await TryOpenPublishedReplacementAsync(existing.PartitionId).ConfigureAwait(false);
                return existing;
            }

            await VerifyPreviousDrainAsync(previous, cancellationToken).ConfigureAwait(false);
            await EnsureOwnerReadyAsync(_catalogue.LocalServerId, cancellationToken).ConfigureAwait(false);
            var creating = await _catalogue.BeginReplacementTailAsync(
                    newsgroupId,
                    previousPartitionId,
                    _catalogue.LocalServerId,
                    cancellationToken)
                .ConfigureAwait(false);
            if (creating.State == OverviewDbPartitionState.Open)
            {
                await TryOpenPublishedReplacementAsync(creating.PartitionId).ConfigureAwait(false);
                return creating;
            }

            await _store.GetPartitionAsync(creating.PartitionId).ConfigureAwait(false);
            var opened = await _catalogue.CompleteReplacementTailAsync(previousPartitionId, cancellationToken)
                .ConfigureAwait(false);
            if (opened.State != OverviewDbPartitionState.Open || opened.GrantId is null)
            {
                throw new OverviewDbPlacementException("Replacement tail was not published as a writable Open partition.");
            }

            if (_logger is not null)
            {
                PlacementLogMessages.ReplacementPublished(
                    _logger,
                    newsgroupId,
                    previousPartitionId,
                    opened.PartitionId,
                    opened.ServerId,
                    opened.Generation,
                    opened.GrantLow ?? 0UL,
                    opened.GrantHigh ?? 0UL);
            }

            return opened;
        }

        private async Task VerifyPreviousDrainAsync(
            OverviewDbPartitionRecord previous,
            CancellationToken cancellationToken)
        {
            if (previous.State != OverviewDbPartitionState.Sealed
                || previous.DrainState != OverviewDbDrainState.Complete)
            {
                throw new OverviewDbPlacementException(
                    "A replacement tail cannot be published until the previous tail is sealed and drain is complete.");
            }

            if (previous.ServerId != _catalogue.LocalServerId)
            {
                return;
            }

            OverviewPartition partition;
            try
            {
                partition = await _store.GetPartitionAsync(previous.PartitionId).ConfigureAwait(false);
            }
            catch (OverviewStoreException ex) when (IsExclusiveWriterFailure(ex))
            {
                return;
            }

            var evaluation = await partition.TryCompleteDrainAsync().ConfigureAwait(false);
            if (evaluation != OverviewDbDrainEvaluation.Complete || partition.HasAmbiguousDurableState())
            {
                throw new OverviewDbPlacementException(
                    "Previous tail drain is not durably complete. Replacement publication fails closed.");
            }

            var streams = await _catalogue.GetProducerStreamsAsync(previous.PartitionId, cancellationToken)
                .ConfigureAwait(false);
            for (var i = 0; i < streams.Length; i++)
            {
                if (partition.GetLastAcceptedProducerSeq(streams[i].ProducerId) < streams[i].LastAssignedSeq)
                {
                    throw new OverviewDbPlacementException(
                        "Previous tail committed sequence is behind the catalogue high-water. Replacement publication fails closed.");
                }
            }
        }

        private async Task TryOpenPublishedReplacementAsync(ulong partitionId)
        {
            try
            {
                await _store.GetPartitionAsync(partitionId).ConfigureAwait(false);
            }
            catch (OverviewStoreException ex) when (IsExclusiveWriterFailure(ex))
            {
            }
        }

        private async Task EnsureOwnerReadyAsync(int serverId, CancellationToken cancellationToken)
        {
            var server = await _catalogue.GetServerAsync(serverId, cancellationToken).ConfigureAwait(false);
            if (!OverviewMembershipEndpoint.TryParse(server.Endpoint, out var host, out var port))
            {
                throw new OverviewDbPlacementException("Replacement owner endpoint is not a valid host:port membership endpoint.");
            }

            try
            {
                using var client = new TcpClient();
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(5));
                await client.ConnectAsync(host, port, timeout.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                throw new OverviewDbPlacementException(
                    "Replacement owner endpoint is not reachable. The replacement is not published as a usable Open tail.",
                    ex);
            }
        }

        private static bool IsExclusiveWriterFailure(OverviewStoreException exception) =>
            exception.Message.Contains("Exclusive partition writer ownership", StringComparison.Ordinal);
    }
}
