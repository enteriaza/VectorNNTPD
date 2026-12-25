using System.Collections.Concurrent;
using System.Text;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Redis;

namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>
    /// Durable producer handoff from the OverviewDB publisher journal to NumberingService.
    /// </summary>
    /// <remarks>
    /// Journal acceptance remains the durable work owner. NMIB confirmation is not numbering success.
    /// NMRB records the authoritative article number. Journal settlement still waits for OverviewDB
    /// catalogue confirmation of that same number. Missing, expired, malformed, or unhealthy heartbeat
    /// fails closed and leaves journal work pending.
    /// </remarks>
    internal sealed class NumberingMembershipHandoff : IAsyncDisposable
    {
        private const int Window = 64;
        private readonly OverviewPublisherJournal _journal;
        private readonly IOverviewDbMembershipSink _sink;
        private readonly OverviewMembershipPublication _freeze;
        private readonly IRedisService _redis;
        private readonly IRabbitMqService _rabbitMq;
        private readonly ConcurrentDictionary<ulong, TaskCompletionSource<NmrbRecord>> _results = new();
        private readonly string _replyKey = "numbering.reply." + Guid.NewGuid().ToString("N");
        private IRabbitMqPublishChannel? _publisher;
        private IRabbitMqManualAckChannel? _consumer;
        private string? _consumerTag;
        private long _generation;
        private ulong _batchSequence;

        /// <summary>Creates a handoff over one journal, Redis heartbeat, RabbitMQ connection, and OverviewDB lookup sink.</summary>
        /// <param name="journal">Durable publisher journal.</param>
        /// <param name="sink">OverviewDB lookup sink used only to confirm catalogue commit.</param>
        /// <param name="redis">Redis client used to read <c>nntpd:numbering:hb</c>.</param>
        /// <param name="rabbitMq">Process RabbitMQ connection owner.</param>
        public NumberingMembershipHandoff(
            OverviewPublisherJournal journal,
            IOverviewDbMembershipSink sink,
            IRedisService redis,
            IRabbitMqService rabbitMq)
        {
            ArgumentNullException.ThrowIfNull(journal);
            ArgumentNullException.ThrowIfNull(sink);
            ArgumentNullException.ThrowIfNull(redis);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            _journal = journal;
            _sink = sink;
            _freeze = new OverviewMembershipPublication(journal, sink);
            _redis = redis;
            _rabbitMq = rabbitMq;
        }

        /// <summary>
        /// Publishes every unfinished membership of pending journal articles through NumberingService.
        /// </summary>
        /// <param name="cancellationToken">Cancels remaining work. Pending journal entries stay pending.</param>
        /// <returns>A task that completes when every pending logical article has been attempted.</returns>
        public async Task PublishPendingAsync(CancellationToken cancellationToken = default)
        {
            await _freeze.FreezePendingAsync(cancellationToken).ConfigureAwait(false);
            if (!await HeartbeatAcceptsWorkAsync(cancellationToken).ConfigureAwait(false))
            {
                return;
            }

            await EnsureChannelsAsync(cancellationToken).ConfigureAwait(false);
            var pending = _journal.GetPending();
            for (var offset = 0; offset < pending.Length; offset += Window)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var count = Math.Min(Window, pending.Length - offset);
                await PublishWindowAsync(pending, offset, count, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (_consumerTag is not null && _consumer is not null)
            {
                try
                {
                    await _consumer.BasicCancelAsync(_consumerTag, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _ = ex;
                }
            }

            await DisposeChannelsAsync().ConfigureAwait(false);
        }

        private async Task PublishWindowAsync(
            OverviewJournalEntry[] pending,
            int offset,
            int count,
            CancellationToken cancellationToken)
        {
            var needNumbering = new List<OverviewJournalEntry>(count);
            for (var i = 0; i < count; i++)
            {
                var head = pending[offset + i];
                if (_journal.GetLogical(head.ProducerSeq) is null)
                {
                    continue;
                }

                var memberships = _journal.GetMemberships(head.ProducerSeq);
                if (memberships.Length == 0)
                {
                    continue;
                }

                if (Array.Exists(memberships, static membership => membership.ArticleNumber == 0 && !membership.IsComplete))
                {
                    needNumbering.Add(head);
                }
            }

            Dictionary<ulong, NmrbRecord>? results = null;
            if (needNumbering.Count > 0)
            {
                results = await PublishNmibAndWaitAsync(needNumbering, cancellationToken).ConfigureAwait(false);
                if (results is null)
                {
                    return;
                }

                _journal.BeginDeferredFlush();
                try
                {
                    foreach (var pair in results)
                    {
                        if (pair.Value.Status == NmrbStatus.Rejected)
                        {
                            continue;
                        }

                        foreach (var membership in pair.Value.Memberships)
                        {
                            _journal.RecordMembershipAllocated(pair.Key, membership.GroupOctets, membership.ArticleNumber);
                        }
                    }

                    _journal.FlushDeferred();
                }
                finally
                {
                    _journal.EndDeferredFlush();
                }
            }

            for (var i = 0; i < count; i++)
            {
                await ConfirmCatalogueAsync(pending[offset + i], cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task ConfirmCatalogueAsync(OverviewJournalEntry head, CancellationToken cancellationToken)
        {
            var decoded = OverviewArticleV1Codec.Decode(head.Payload);
            var memberships = _journal.GetMemberships(head.ProducerSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                if (membership.IsComplete)
                {
                    continue;
                }

                if (membership.ArticleNumber == 0 || membership.PartitionId == 0)
                {
                    return;
                }

                var lookup = await _sink.TryGetMembershipAsync(
                        membership.Newsgroup,
                        decoded.MessageId,
                        membership.PartitionId,
                        membership.Generation,
                        cancellationToken)
                    .ConfigureAwait(false);
                if (lookup.Status != OverviewMembershipLookupStatus.Present
                    || lookup.Membership is null
                    || lookup.Membership.ArticleNumber != membership.ArticleNumber)
                {
                    return;
                }

                // Catalogue identity is (newsgroup, Message-ID) plus the NumberingService article number.
                // OverviewDB NMOB ingest assigns a partition-local producer sequence that is not the
                // Transit journal sequence. Settlement keeps the frozen journal assignment.
                _journal.RecordMembershipCommitted(
                    head.ProducerSeq,
                    membership.Newsgroup,
                    membership.ArticleNumber,
                    membership.ProducerSeq);
            }

            if (Array.TrueForAll(_journal.GetMemberships(head.ProducerSeq), static membership => membership.IsComplete))
            {
                _journal.MarkLogicalCompleted(head.ProducerSeq);
            }
        }

        private async Task<Dictionary<ulong, NmrbRecord>?> PublishNmibAndWaitAsync(
            List<OverviewJournalEntry> heads,
            CancellationToken cancellationToken)
        {
            var records = new NmibRecord[heads.Count];
            var waits = new Task<NmrbRecord>[heads.Count];
            for (var i = 0; i < heads.Count; i++)
            {
                var head = heads[i];
                var completion = new TaskCompletionSource<NmrbRecord>(TaskCreationOptions.RunContinuationsAsynchronously);
                _results[head.ProducerSeq] = completion;
                waits[i] = completion.Task;
                records[i] = new NmibRecord
                {
                    ProducerId = head.ProducerId,
                    ProducerSeq = head.ProducerSeq,
                    ReplyKey = Encoding.ASCII.GetBytes(_replyKey),
                    OverviewPayload = head.Payload,
                };
            }

            try
            {
                var body = NmibCodec.Encode(Interlocked.Increment(ref _batchSequence), records);
                await _publisher!.PublishConfirmedAsync(
                        new RabbitMqConfirmedPublication(
                            NumberingTopology.Exchange,
                            NumberingTopology.InputQueue,
                            Guid.NewGuid().ToString("N"),
                            AppId: null,
                            CorrelationId: null,
                            ContentType: "application/octet-stream",
                            RequestIdHeader: null,
                            ExpirationMilliseconds: string.Empty,
                            Persistent: true,
                            Mandatory: true,
                            body),
                        cancellationToken)
                    .ConfigureAwait(false);

                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromSeconds(10));
                var completed = await Task.WhenAll(waits).WaitAsync(timeout.Token).ConfigureAwait(false);
                var map = new Dictionary<ulong, NmrbRecord>(completed.Length);
                for (var i = 0; i < completed.Length; i++)
                {
                    map[completed[i].ProducerSeq] = completed[i];
                }

                return map;
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                return null;
            }
            finally
            {
                for (var i = 0; i < heads.Count; i++)
                {
                    _results.TryRemove(heads[i].ProducerSeq, out _);
                }
            }
        }

        private async Task<bool> HeartbeatAcceptsWorkAsync(CancellationToken cancellationToken)
        {
            if (_redis.IsUnavailable || !_redis.TryBeginOperation(out var probe))
            {
                return false;
            }

            try
            {
                var payload = await _redis.GetAsync(NumberingHeartbeatCodec.Key, cancellationToken).ConfigureAwait(false);
                _redis.CompleteOperation(probe, succeeded: true);
                if (payload is null || !NumberingHeartbeatCodec.TryDecode(payload, out var heartbeat))
                {
                    return false;
                }

                return heartbeat.Readiness == NumberingHeartbeatReadiness.Healthy && heartbeat.AcceptingBatches;
            }
            catch (OperationCanceledException)
            {
                _redis.AbandonOperation(probe);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _redis.CompleteOperation(probe, succeeded: false, ex);
                return false;
            }
        }

        private async Task EnsureChannelsAsync(CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ is not ready for numbering handoff.");
            }

            if (_publisher is { IsOpen: true } && _consumer is { IsOpen: true } && _generation == handle.Generation)
            {
                return;
            }

            await DisposeChannelsAsync().ConfigureAwait(false);
            await using (var topology = await handle.Connection.CreateTopologyChannelAsync(cancellationToken).ConfigureAwait(false))
            {
                await topology.ExchangeDeclareAsync(NumberingTopology.Exchange, "direct", true, false, null, cancellationToken).ConfigureAwait(false);
                await topology.QueueDeclareAsync(NumberingTopology.InputQueue, true, false, false, NumberingTopology.InputQueueArguments, cancellationToken).ConfigureAwait(false);
                await topology.QueueBindAsync(NumberingTopology.InputQueue, NumberingTopology.Exchange, NumberingTopology.InputQueue, null, cancellationToken).ConfigureAwait(false);
                await topology.QueueDeclareAsync(_replyKey, durable: false, exclusive: true, autoDelete: true, arguments: null, cancellationToken).ConfigureAwait(false);
                await topology.QueueBindAsync(_replyKey, NumberingTopology.Exchange, _replyKey, null, cancellationToken).ConfigureAwait(false);
            }

            _publisher = await handle.Connection.CreatePublishChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _consumer = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _consumerTag = await _consumer.BasicConsumeAsync(_replyKey, 32, OnResultAsync, cancellationToken).ConfigureAwait(false);
            _generation = handle.Generation;
        }

        private async Task OnResultAsync(RabbitMqManualAckDelivery delivery)
        {
            try
            {
                if (NmrbCodec.TryDecode(delivery.Body, 2_097_152, out var batch, out _) && batch is not null)
                {
                    foreach (var record in batch.Records)
                    {
                        if (_results.TryGetValue(record.ProducerSeq, out var completion))
                        {
                            completion.TrySetResult(record);
                        }
                    }
                }

                if (_consumer is not null)
                {
                    await _consumer.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                if (_consumer is not null)
                {
                    await _consumer.BasicNackAsync(delivery.DeliveryTag, requeue: true, CancellationToken.None).ConfigureAwait(false);
                }
            }
        }

        private async Task DisposeChannelsAsync()
        {
            if (_consumer is not null)
            {
                await _consumer.DisposeAsync().ConfigureAwait(false);
                _consumer = null;
                _consumerTag = null;
            }

            if (_publisher is not null)
            {
                await _publisher.DisposeAsync().ConfigureAwait(false);
                _publisher = null;
            }
        }
    }
}
