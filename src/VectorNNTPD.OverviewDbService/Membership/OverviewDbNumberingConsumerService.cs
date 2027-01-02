using VectorNNTPD.Common.Articles.DateParser;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Membership
{
    /// <summary>
    /// Consumes NumberingService NMOB memberships and commits them to the local catalogue.
    /// </summary>
    /// <remarks>
    /// Article numbers come only from NMOB. Duplicate identity with the same number is idempotent.
    /// A conflicting number or Message-ID fails closed and is not acknowledged.
    /// Consumer ACK follows durable catalogue commit and locator confirmation.
    /// </remarks>
    internal sealed class OverviewDbNumberingConsumerService : IApplicationService, IAsyncDisposable
    {
        private readonly IRabbitMqService _rabbitMq;
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly OverviewStoreHolder _store;
        private readonly IOverviewLocatorPublisher _locator;
        private readonly ILogger<OverviewDbNumberingConsumerService> _logger;
        private readonly SemaphoreSlim _settle = new(1, 1);
        private IRabbitMqManualAckChannel? _nmobChannel;
        private IRabbitMqManualAckChannel? _snapshotChannel;
        private IRabbitMqPublishChannel? _publisher;
        private string? _nmobTag;
        private string? _snapshotTag;
        private ulong _callbackSequence;
        private int _started;

        /// <summary>Creates the numbering consumer.</summary>
        public OverviewDbNumberingConsumerService(
            IRabbitMqService rabbitMq,
            IOverviewDbPlacementCatalogue catalogue,
            OverviewStoreHolder store,
            IOverviewLocatorPublisher locator,
            ILogger<OverviewDbNumberingConsumerService> logger)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(locator);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _catalogue = catalogue;
            _store = store;
            _locator = locator;
            _logger = logger;
            _ = _logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewDbNumberingConsumer";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            if (!_store.IsAvailable)
            {
                throw new InvalidOperationException("OverviewDB store must recover before numbering memberships are consumed.");
            }

            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ is not ready for OverviewDB numbering consume.");
            }

            await DeclareTopologyAsync(handle, cancellationToken).ConfigureAwait(false);
            _publisher = await handle.Connection.CreatePublishChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _nmobChannel = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _snapshotChannel = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _nmobTag = await _nmobChannel.BasicConsumeAsync(NumberingTopology.OverviewDbInputQueue, 32, OnNmobAsync, cancellationToken).ConfigureAwait(false);
            _snapshotTag = await _snapshotChannel.BasicConsumeAsync(NumberingTopology.SnapshotQueue, 32, OnSnapshotAsync, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_nmobChannel is not null && _nmobTag is not null)
            {
                try
                {
                    await _nmobChannel.BasicCancelAsync(_nmobTag, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    _ = ex;
                }
            }

            if (_snapshotChannel is not null && _snapshotTag is not null)
            {
                try
                {
                    await _snapshotChannel.BasicCancelAsync(_snapshotTag, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    _ = ex;
                }
            }

            if (_publisher is not null)
            {
                await _publisher.DisposeAsync().ConfigureAwait(false);
                _publisher = null;
            }

            if (_nmobChannel is not null)
            {
                await _nmobChannel.DisposeAsync().ConfigureAwait(false);
                _nmobChannel = null;
            }

            if (_snapshotChannel is not null)
            {
                await _snapshotChannel.DisposeAsync().ConfigureAwait(false);
                _snapshotChannel = null;
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _settle.Dispose();
        }

        private static async Task DeclareTopologyAsync(RabbitMqConnectionHandle handle, CancellationToken cancellationToken)
        {
            await using var topology = await handle.Connection.CreateTopologyChannelAsync(cancellationToken).ConfigureAwait(false);
            await topology.ExchangeDeclareAsync(NumberingTopology.Exchange, "direct", true, false, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.OverviewDbInputQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.OverviewDbInputQueue, NumberingTopology.Exchange, NumberingTopology.OverviewDbInputQueue, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.CallbackQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.CallbackQueue, NumberingTopology.Exchange, NumberingTopology.CallbackQueue, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.SnapshotQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.SnapshotQueue, NumberingTopology.Exchange, NumberingTopology.SnapshotQueue, null, cancellationToken).ConfigureAwait(false);
        }

        private async Task OnNmobAsync(RabbitMqManualAckDelivery delivery)
        {
            var channel = _nmobChannel;
            if (channel is null)
            {
                return;
            }

            try
            {
                if (!NmobCodec.TryDecode(delivery.Body, 2_097_152, out var batch, out _) || batch is null)
                {
                    await SettleAsync(channel, delivery.DeliveryTag, ack: false, requeue: false).ConfigureAwait(false);
                    return;
                }

                var callbacks = new List<NmcbFrame>(batch.Records.Count);
                for (var i = 0; i < batch.Records.Count; i++)
                {
                    callbacks.Add(await CommitOneAsync(batch.Records[i], CancellationToken.None).ConfigureAwait(false));
                }

                await PublishCallbacksAsync(callbacks).ConfigureAwait(false);
                await SettleAsync(channel, delivery.DeliveryTag, ack: true, requeue: false).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                MembershipLogMessages.NumberingConsumeFailed(_logger, ex);
                await SettleAsync(channel, delivery.DeliveryTag, ack: false, requeue: true).ConfigureAwait(false);
            }
        }

        private async Task OnSnapshotAsync(RabbitMqManualAckDelivery delivery)
        {
            var channel = _snapshotChannel;
            if (channel is null)
            {
                return;
            }

            try
            {
                if (!NmsrCodec.TryDecode(delivery.Body, 4096, out var request, out _) || request is null)
                {
                    await SettleAsync(channel, delivery.DeliveryTag, ack: false, requeue: false).ConfigureAwait(false);
                    return;
                }

                var frame = await BuildSnapshotAsync(request).ConfigureAwait(false);
                await PublishCallbacksAsync([frame]).ConfigureAwait(false);
                await SettleAsync(channel, delivery.DeliveryTag, ack: true, requeue: false).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                MembershipLogMessages.NumberingConsumeFailed(_logger, ex);
                await SettleAsync(channel, delivery.DeliveryTag, ack: false, requeue: true).ConfigureAwait(false);
            }
        }

        private async Task<NmcbFrame> CommitOneAsync(NmobRecord record, CancellationToken cancellationToken)
        {
            var overview = OverviewArticleV1Codec.Decode(record.OverviewPayload.Span);
            Span<byte> messageIdHash = stackalloc byte[NumberingLimits.HashLength];
            NumberingIdentity.HashMessageId(overview.MessageId, messageIdHash);
            if (!messageIdHash.SequenceEqual(record.MessageIdHash) || !overview.MessageId.AsSpan().SequenceEqual(overview.MessageId))
            {
                throw new InvalidOperationException("NMOB Message-ID hash does not match the overview payload.");
            }

            if (!overview.ArticleId.AsSpan().SequenceEqual(record.MessageIdHash))
            {
                throw new InvalidOperationException("NMOB Message-ID hash does not match OverviewArticleV1 identity.");
            }

            Span<byte> groupHash = stackalloc byte[NumberingLimits.HashLength];
            NumberingIdentity.HashGroup(record.GroupOctets, groupHash);
            if (!groupHash.SequenceEqual(record.GroupHash))
            {
                throw new InvalidOperationException("NMOB group hash does not match the membership newsgroup.");
            }

            if (!NewsDateParser.TryGetCanonicalUtc(overview.Date, out var utc, out _))
            {
                throw new InvalidOperationException("NMOB overview Date is not a canonical UTC timestamp.");
            }

            var group = await _catalogue.GetNewsgroupByNameAsync(record.GroupOctets, cancellationToken).ConfigureAwait(false);
            if (group.TailPartitionId is not ulong partitionId)
            {
                throw new InvalidOperationException("Newsgroup has no writable tail partition.");
            }

            var live = await _catalogue.GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId != _catalogue.LocalServerId)
            {
                throw new InvalidOperationException("Local server is not the recorded partition owner.");
            }

            var partition = await _store.Store.GetPartitionAsync(partitionId).ConfigureAwait(false);
            if (!partition.IsPublished)
            {
                await partition.FinaliseAsync().ConfigureAwait(false);
            }

            var existing = partition.TryGetByMessageId(record.GroupOctets, overview.MessageId);
            var duplicate = existing is not null;
            if (existing is not null && existing.Record.ArticleNumber != record.ArticleNumber)
            {
                throw new InvalidOperationException("Catalogue membership already stores a different article number for this identity.");
            }

            var occupied = partition.TryGetByArticleNumber(record.GroupOctets, record.ArticleNumber);
            if (occupied is not null && !occupied.Record.MessageId.AsSpan().SequenceEqual(overview.MessageId))
            {
                throw new InvalidOperationException("Catalogue article number is already occupied by a different Message-ID.");
            }

            if (!duplicate)
            {
                var producerSeq = partition.GetNextProducerSeq(overview.ProducerId);
                await partition.IngestAsync(
                        new IngestionBatch
                        {
                            ProducerId = overview.ProducerId,
                            FirstProducerSeq = producerSeq,
                            Records =
                            [
                                new IngestionRecord
                                {
                                    SourceKind = SourceKind.Live,
                                    DateMode = DateMode.Canonical,
                                    CanonicalUtc = new DateTimeOffset(DateTime.SpecifyKind(utc, DateTimeKind.Utc)).ToUnixTimeSeconds(),
                                    Bytes = overview.Bytes,
                                    Lines = overview.Lines,
                                    ProducerSeq = producerSeq,
                                    MessageId = overview.MessageId,
                                    Subject = overview.Subject,
                                    From = overview.From,
                                    References = overview.References,
                                    DateRaw = [],
                                    Newsgroups = [record.GroupOctets],
                                    ArticleNumber = record.ArticleNumber,
                                },
                            ],
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            var written = partition.TryGetByMessageId(record.GroupOctets, overview.MessageId);
            if (written is null || written.Record.ArticleNumber != record.ArticleNumber)
            {
                throw new InvalidOperationException("Catalogue commit did not store the NumberingService article number.");
            }

            var locator = await _locator.UpsertConfirmAsync(
                    overview.MessageId,
                    record.GroupOctets,
                    partitionId,
                    record.ArticleNumber,
                    cancellationToken)
                .ConfigureAwait(false);
            if (!locator.Durable)
            {
                throw new InvalidOperationException(locator.FailureReason ?? "Locator confirmation failed.");
            }

            return new NmcbFrame
            {
                EventKind = duplicate ? NmcbEventKind.DuplicateIdentity : NmcbEventKind.Committed,
                Flags = 1,
                AvailabilityVersion = 1,
                OwnerGeneration = record.OwnerGeneration,
                AllocationGeneration = record.AllocationGeneration,
                ArticleNumber = record.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = record.AllocationGeneration,
                AvailableHigh = record.ArticleNumber,
                GroupHash = record.GroupHash,
                MessageIdHash = record.MessageIdHash,
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = record.MessageIdHash,
                GroupOctets = record.GroupOctets,
                MessageIdOctets = overview.MessageId,
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = overview.MessageId,
            };
        }

        private async Task<NmcbFrame> BuildSnapshotAsync(NmsrFrame request)
        {
            var group = await _catalogue.GetNewsgroupByNameAsync(request.GroupOctets, CancellationToken.None).ConfigureAwait(false);
            ulong availableHigh = 0;
            byte[] messageId = [];
            byte[] messageIdHash = NmcbCodec.EmptyHash();
            if (group.TailPartitionId is ulong partitionId)
            {
                var partition = await _store.Store.GetPartitionAsync(partitionId).ConfigureAwait(false);
                if (request.Kind == NmsrRequestKind.CurrentState)
                {
                    var hit = partition.TryGetByArticleNumber(request.GroupOctets, request.ArticleNumber);
                    if (hit is not null)
                    {
                        messageId = hit.Record.MessageId;
                        NumberingIdentity.HashMessageId(messageId, messageIdHash = new byte[NumberingLimits.HashLength]);
                        availableHigh = request.ArticleNumber;
                    }
                }
                else
                {
                    var memberships = partition.ListMemberships();
                    for (var i = 0; i < memberships.Length; i++)
                    {
                        if (memberships[i].Newsgroup.AsSpan().SequenceEqual(request.GroupOctets)
                            && memberships[i].ArticleNumber > availableHigh)
                        {
                            availableHigh = memberships[i].ArticleNumber;
                        }
                    }
                }
            }

            return new NmcbFrame
            {
                EventKind = request.Kind == NmsrRequestKind.GroupSnapshot ? NmcbEventKind.GroupSnapshot : NmcbEventKind.CurrentState,
                Flags = availableHigh == 0 ? (byte)0 : (byte)1,
                AvailabilityVersion = 1,
                OwnerGeneration = 0,
                AllocationGeneration = 0,
                ArticleNumber = request.Kind == NmsrRequestKind.GroupSnapshot ? 0UL : request.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = 0,
                AvailableHigh = availableHigh,
                GroupHash = request.GroupHash,
                MessageIdHash = request.Kind == NmsrRequestKind.GroupSnapshot ? NmcbCodec.EmptyHash() : messageIdHash,
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = messageIdHash,
                GroupOctets = request.GroupOctets,
                MessageIdOctets = request.Kind == NmsrRequestKind.GroupSnapshot ? [] : messageId,
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = messageId,
            };
        }

        private async Task PublishCallbacksAsync(List<NmcbFrame> callbacks)
        {
            if (_publisher is null || callbacks.Count == 0)
            {
                return;
            }

            var body = NmcbCodec.Encode(Interlocked.Increment(ref _callbackSequence), callbacks);
            await _publisher.PublishConfirmedAsync(
                    new RabbitMqConfirmedPublication(
                        NumberingTopology.Exchange,
                        NumberingTopology.CallbackQueue,
                        Guid.NewGuid().ToString("N"),
                        AppId: null,
                        CorrelationId: null,
                        ContentType: "application/octet-stream",
                        RequestIdHeader: null,
                        ExpirationMilliseconds: string.Empty,
                        Persistent: true,
                        Mandatory: true,
                        body),
                    CancellationToken.None)
                .ConfigureAwait(false);
        }

        private async Task SettleAsync(IRabbitMqManualAckChannel channel, ulong deliveryTag, bool ack, bool requeue)
        {
            await _settle.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                if (ack)
                {
                    await channel.BasicAckAsync(deliveryTag, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await channel.BasicNackAsync(deliveryTag, requeue, CancellationToken.None).ConfigureAwait(false);
                }
            }
            finally
            {
                _settle.Release();
            }
        }
    }
}
