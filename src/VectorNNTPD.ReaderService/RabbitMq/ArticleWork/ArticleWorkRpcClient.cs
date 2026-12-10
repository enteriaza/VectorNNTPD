using System.Text;
using Microsoft.Extensions.Logging;
using VectorNNTPD.Common.Articles.Validation;

namespace VectorNNTPD.ReaderService.RabbitMq.ArticleWork
{
    /// <summary>
    /// Sequential Backfill Scheduler: one ArticleWork publish per attempt, weighted by
    /// active consumer count, excluding already-attempted backbones.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Never fans out concurrently. Definitive <c>ArticleNotFound</c> (provider <c>430</c>)
    /// from BackFiller is ACKed there and ends the logical lookup — NNTPD does not publish
    /// to another backbone. <c>InvalidArticle</c> / <c>InvalidRequest</c> remain
    /// attempt-terminal for the selected backbone and may advance to another eligible
    /// backbone. In-flight attempts cannot be cancelled on the broker.
    /// </para>
    /// <para>
    /// There is no local lookup deadline. Each attempt waits until a definitive wire outcome
    /// arrives or the caller's token is cancelled; the caller owns the time budget
    /// (<see cref="ArticleWorkRetrievalDeadline"/> for ARTICLE retrieval). Cancellation
    /// propagates as <see cref="OperationCanceledException"/>, never as a not-found result, so
    /// the caller can tell deadline expiry from customer disconnect or shutdown. The attempt's
    /// correlations are unregistered on every exit, so a reply that arrives later is ignored.
    /// </para>
    /// </remarks>
    internal sealed class ArticleWorkRpcClient : IArticleWorkRpcClient
    {
        private readonly IArticleWorkRpcPublisher _publisher;
        private readonly ArticleWorkRpcResponseRouter _router;
        private readonly IBackfillConsumerAvailability _availability;
        private readonly IBackboneSelector _selector;
        private readonly TimeProvider _timeProvider;
        private readonly ILogger _logger;
        private readonly Func<long> _currentGeneration;

        /// <summary>Initializes a new orchestrator.</summary>
        internal ArticleWorkRpcClient(
            IArticleWorkRpcPublisher publisher,
            ArticleWorkRpcResponseRouter router,
            IBackfillConsumerAvailability availability,
            IBackboneSelector selector,
            TimeProvider timeProvider,
            ILogger logger,
            Func<long>? currentGeneration = null)
        {
            ArgumentNullException.ThrowIfNull(publisher);
            ArgumentNullException.ThrowIfNull(router);
            ArgumentNullException.ThrowIfNull(availability);
            ArgumentNullException.ThrowIfNull(selector);
            ArgumentNullException.ThrowIfNull(timeProvider);
            ArgumentNullException.ThrowIfNull(logger);
            _publisher = publisher;
            _router = router;
            _availability = availability;
            _selector = selector;
            _timeProvider = timeProvider;
            _logger = logger;
            _currentGeneration = currentGeneration ?? (() => 0);
        }

        /// <inheritdoc />
        public async Task<ArticleWorkRpcResult> LookupByMessageIdAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken)
        {
            var started = _timeProvider.GetUtcNow();
            var decoded = DecodeMessageId(messageId);
            var requestId = Guid.NewGuid();
            var attempted = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            var attempt = 0;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var selected = SelectNext(attempted);
                if (selected is null)
                {
                    var exhausted = ArticleWorkRpcResult.NotFound(
                        requestId,
                        decoded,
                        attempted.Count == 0
                            ? "No BackFiller ArticleWork consumers are active"
                            : "All eligible BackFiller backbones returned not-found");
                    LogCompleted(exhausted, started);
                    return exhausted;
                }

                attempted.Add(selected.Value.Backbone);
                attempt++;
                ArticleWorkRpcLogMessages.SchedulerAttempt(
                    _logger,
                    requestId,
                    decoded,
                    selected.Value.Backbone,
                    selected.Value.ConsumerCount,
                    attempt);

                var operation = new ArticleWorkLookupOperation(requestId, decoded);
                ArticleWorkRpcResult attemptResult;
                try
                {
                    await PublishAsync(operation, selected.Value, cancellationToken).ConfigureAwait(false);
                    cancellationToken.ThrowIfCancellationRequested();

                    // Waits for a definitive wire outcome or the caller's budget; never a local timeout.
                    attemptResult = await operation.Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    // Late replies for this attempt are ignored once its correlations are unregistered.
                    _router.UnregisterAll(operation);
                }

                if (ArticleWorkAggregatePolicy.IsLookupSuccess(attemptResult.Outcome))
                {
                    LogCompleted(attemptResult, started);
                    return attemptResult;
                }

                if (!ArticleWorkAggregatePolicy.ShouldTryNextBackbone(attemptResult.Outcome))
                {
                    // Includes definitive ArticleNotFound (430): lookup ends here.
                    LogCompleted(attemptResult, started);
                    return attemptResult;
                }

                // InvalidArticle / InvalidRequest for this backbone — try another eligible.
            }
        }

        private BackfillEligibleBackbone? SelectNext(HashSet<string> attempted)
        {
            var eligible = _availability.GetEligibleBackbones();
            if (eligible.Count == 0)
            {
                return null;
            }

            List<BackfillEligibleBackbone>? filtered = null;
            for (var i = 0; i < eligible.Count; i++)
            {
                var candidate = eligible[i];
                if (candidate.ConsumerCount < 1 || attempted.Contains(candidate.Backbone))
                {
                    continue;
                }

                filtered ??= new List<BackfillEligibleBackbone>(eligible.Count);
                filtered.Add(candidate);
            }

            if (filtered is null || filtered.Count == 0)
            {
                return null;
            }

            return _selector.Select(filtered);
        }

        private async Task PublishAsync(
            ArticleWorkLookupOperation operation,
            BackfillEligibleBackbone destination,
            CancellationToken cancellationToken)
        {
            var correlationId = Guid.NewGuid().ToString("D");
            var request = new ArticleWorkRequest(
                ArticleWorkWireProtocol.CurrentVersion,
                operation.RequestId,
                operation.MessageId,
                destination.Backbone);
            var body = ArticleWorkWireProtocol.SerializeRequestV1(request);
            var generation = _currentGeneration();
            if (!_router.TryRegister(correlationId, operation, destination.Exchange, generation))
            {
                return;
            }

            try
            {
                await _publisher
                    .PublishAsync(
                        destination.Exchange,
                        destination.RoutingKey,
                        operation.RequestId,
                        correlationId,
                        body,
                        cancellationToken)
                    .ConfigureAwait(false);

                ArticleWorkRpcLogMessages.Published(
                    _logger,
                    operation.RequestId,
                    correlationId,
                    operation.MessageId,
                    destination.Exchange,
                    generation);
            }
            catch (OperationCanceledException)
            {
                _router.Unregister(correlationId);
                throw;
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex)
            {
                _router.Unregister(correlationId);
                ArticleWorkRpcLogMessages.PublishFailed(
                    _logger,
                    ex,
                    operation.RequestId,
                    correlationId,
                    operation.MessageId,
                    destination.Exchange,
                    generation);
                throw;
            }
        }

        private void LogCompleted(ArticleWorkRpcResult result, DateTimeOffset started)
        {
            var elapsedMs = (long)Math.Max(0, (_timeProvider.GetUtcNow() - started).TotalMilliseconds);
            ArticleWorkRpcLogMessages.Completed(
                _logger,
                result.RequestId,
                result.MessageId,
                result.Outcome.ToString(),
                result.SourceExchange,
                elapsedMs);
        }

        /// <summary>
        /// Converts command-line Message-ID bytes to the JSON string at the RPC application boundary.
        /// NNTP Message-IDs are ASCII; this is not a protocol-data-plane default representation.
        /// </summary>
        internal static string DecodeMessageId(ReadOnlyMemory<byte> messageId)
        {
            if (messageId.IsEmpty || !NntpMessageIdValidation.IsValidMessageId(messageId.Span))
            {
                throw new ArgumentException("Article-work RPC requires a well-formed Message-ID.", nameof(messageId));
            }

            return Encoding.ASCII.GetString(messageId.Span);
        }
    }
}
