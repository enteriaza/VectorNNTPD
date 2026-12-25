using System.Buffers;
using System.Diagnostics;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.TransitService.ArticleIngestion.OverviewDb;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.TransitService.Diagnostics;
using VectorNNTPD.TransitService.Newsgroups;
using VectorNNTPD.TransitService.Storage;

namespace VectorNNTPD.TransitService.ArticleIngestion
{
    /// <summary>
    /// Background application service that drains CanonicalV1 queued articles through
    /// a dynamically sized <see cref="IngestionWorkerPool"/> and hands OverviewDB
    /// payloads to an independent publisher stage.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Article workers canonicalise and durably journal OverviewArticleV1, then schedule
    /// publication from that journal. News log and Path survey still run after the
    /// OverviewDB journal append is accepted. The article body is then discarded.
    /// Workers do <b>not</b> await remote OverviewDB membership durability.
    /// Durable journal acceptance is not OverviewDB ingestion; membership publication
    /// remains owned by <see cref="OverviewDbPublisherPool"/>.
    /// </para>
    /// <para>
    /// OverviewDB publication uses one ordered stream so producer sequences cannot
    /// overtake each other. RabbitMQ confirmation is not OverviewDB membership durability.
    /// </para>
    /// </remarks>
    public sealed class IncomingSpoolWriterService : IApplicationService
    {
        private static readonly TimeSpan RejectedPressureRetryDelay = TimeSpan.FromSeconds(5);

        /// <summary>
        /// Gets whether StorageServer placement runs after Path survey.
        /// </summary>
        /// <remarks>
        /// Temporarily <see langword="false"/>. Placement methods stay on this type so the
        /// bypass is reversed by returning <see langword="true"/>.
        /// </remarks>
        private static bool ArticlePlacementEnabled => false;

        private readonly IArticleIngestionQueue _queue;
        private readonly INewsLogWriter _newsLog;
        private readonly IPathSurveyWriter _pathSurvey;
        private readonly INewsgroupCatalogue? _catalogue;
        private readonly IOverviewDbHandoffPublisher _overviewHandoff;
        private IOverviewDbMembershipSink? _overviewMembershipSink;
        private readonly IRedisService? _redis;
        private readonly IRabbitMqService? _rabbitMq;
        private NumberingMembershipHandoff? _numberingHandoff;
        private readonly IOptions<NntpdOptions> _options;
        private readonly ILogger<IncomingSpoolWriterService> _logger;
        private readonly IFeedDiagnostics _feedDiagnostics;
        private readonly IngestionPipelineMetrics? _pipeline;
        private readonly TimeProvider _time;
        private readonly Func<IngestionPressureSnapshot>? _samplePressure;
        private readonly IArticlePlacementClient? _placement;
        private readonly IStorageServerRegistry? _placementRegistry;
        private readonly CancellationTokenSource _articleRunCts = new();
        private readonly CancellationTokenSource _overviewRunCts = new();
        private Task? _execution;
        private int _started;
        private IngestionWorkerPool? _pool;
        private OverviewDbWorkQueue? _overviewWorkQueue;
        private OverviewDbPublisherPool? _overviewPublisherPool;
        private OverviewPublisherJournal? _overviewJournal;
        private Task? _overviewPublisherExecution;

        /// <summary>Initializes a new instance of the <see cref="IncomingSpoolWriterService"/> class.</summary>
        public IncomingSpoolWriterService(
            IArticleIngestionQueue queue,
            IOptions<NntpdOptions> options,
            ILogger<IncomingSpoolWriterService> logger,
            IFeedDiagnostics? feedDiagnostics = null,
            INewsLogWriter? newsLog = null,
            INewsgroupCatalogue? catalogue = null,
            TimeProvider? timeProvider = null,
            IOverviewDbHandoffPublisher? overviewHandoff = null,
            IngestionPipelineMetrics? pipelineMetrics = null,
            IPathSurveyWriter? pathSurvey = null,
            Func<IngestionPressureSnapshot>? samplePressure = null,
            IArticlePlacementClient? placement = null,
            IStorageServerRegistry? placementRegistry = null,
            IRedisService? redis = null,
            IRabbitMqService? rabbitMq = null)
        {
            ArgumentNullException.ThrowIfNull(queue);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _queue = queue;
            _options = options;
            _logger = logger;
            _feedDiagnostics = feedDiagnostics ?? NullFeedDiagnostics.Instance;
            _newsLog = newsLog ?? NullNewsLogWriter.Instance;
            _pathSurvey = pathSurvey ?? NullPathSurveyWriter.Instance;
            _catalogue = catalogue;
            _time = timeProvider ?? TimeProvider.System;
            _overviewHandoff = overviewHandoff ?? NullOverviewDbHandoffPublisher.Instance;
            _pipeline = pipelineMetrics;
            _samplePressure = samplePressure;
            _placement = placement;
            _placementRegistry = placementRegistry;
            _redis = redis;
            _rabbitMq = rabbitMq;
            PressureRetryDelay = (delay, cancellationToken) => Task.Delay(delay, _time, cancellationToken);
        }

        /// <inheritdoc />
        public string Name => "IncomingSpoolWriter";

        /// <inheritdoc />
        public Task? Execution => _execution;

        /// <summary>Gets the active article worker pool (tests).</summary>
        internal IngestionWorkerPool? Pool => _pool;

        /// <summary>
        /// Wait between a <see cref="ArticlePlacementKind.RejectedPressure"/> result and the one retry.
        /// Production waits five seconds on <see cref="TimeProvider"/>.
        /// </summary>
        internal Func<TimeSpan, CancellationToken, Task> PressureRetryDelay { get; set; }

        /// <summary>Gets the OverviewDB work queue (tests).</summary>
        internal IOverviewDbWorkQueue? OverviewWorkQueue => _overviewWorkQueue;

        /// <summary>Gets the OverviewDB publisher pool (tests).</summary>
        internal OverviewDbPublisherPool? OverviewPublisherPool => _overviewPublisherPool;

        /// <summary>Gets the durable OverviewDB publisher journal (tests).</summary>
        internal OverviewPublisherJournal? OverviewJournal => _overviewJournal;

        /// <summary>
        /// Membership sink used for production OverviewDB publication.
        /// Tests may replace this before <see cref="StartAsync"/>.
        /// </summary>
        internal IOverviewDbMembershipSink? OverviewMembershipSink
        {
            get => _overviewMembershipSink;
            set => _overviewMembershipSink = value;
        }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            var ingestion = _options.Value.ArticleIngestion ?? new ArticleIngestionOptions();
            SpoolLogMessages.WriterStarted(
                _logger,
                _queue.MemoryLimitBytes,
                _queue.MaxArticleBytes);

            var journalDirectory = ApplicationLocalPath.ResolveApplicationLocalPath(
                _options.Value.OverviewDbJournalDirectory,
                AppContext.BaseDirectory);
            _overviewJournal = OverviewPublisherJournal.Open(journalDirectory);
            _overviewWorkQueue = new OverviewDbWorkQueue(ingestion.OverviewDbWorkQueueMemoryLimit);
            foreach (var pending in _overviewJournal.GetPending())
            {
                // Fail closed on a recovered payload that cannot be decoded.
                _ = OverviewArticleV1Codec.Decode(pending.Payload);
            }

            if (_overviewMembershipSink is null)
            {
                throw new InvalidOperationException("OverviewDB membership sink is required for production publication.");
            }

            if (_redis is not null && _rabbitMq is not null)
            {
                _numberingHandoff = new NumberingMembershipHandoff(
                    _overviewJournal,
                    _overviewMembershipSink,
                    _redis,
                    _rabbitMq);
            }

            _overviewPublisherPool = new OverviewDbPublisherPool(
                _overviewWorkQueue,
                _overviewHandoff,
                ingestion,
                _logger,
                _overviewMembershipSink,
                _pipeline,
                _time,
                _overviewJournal,
                _numberingHandoff);
            _overviewPublisherExecution = Task.Run(
                () => _overviewPublisherPool.RunAsync(_overviewRunCts.Token),
                CancellationToken.None);

            _pool = new IngestionWorkerPool(
                _queue,
                ProcessArticleAsync,
                ingestion,
                _logger,
                _pipeline,
                _samplePressure,
                _time);
            _execution = Task.Run(() => _pool.RunAsync(_articleRunCts.Token), CancellationToken.None);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            // 1) Stop admitting article ingress and drain article workers (they may still
            //    enqueue OverviewDB work while draining). Publisher pool keeps running.
            _queue.Complete();
            await _articleRunCts.CancelAsync().ConfigureAwait(false);

            var execution = _execution;
            if (execution is not null)
            {
                try
                {
                    await execution.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    SpoolLogMessages.StopCanceledWithBufferedArticles(_logger, _queue.Count);
                }
                // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    SpoolLogMessages.WriterStoppedWithError(_logger, ex);
                }
            }

            // 2) Complete OverviewDB work queue and drain publisher workers for a bounded period.
            //    Outstanding OverviewDB confirms may be abandoned after the configured timeout.
            _overviewWorkQueue?.Complete();
            await _overviewRunCts.CancelAsync().ConfigureAwait(false);
            var overviewExecution = _overviewPublisherExecution;
            if (overviewExecution is not null)
            {
                var shutdownSeconds = Math.Max(
                    1,
                    (_options.Value.ArticleIngestion ?? new ArticleIngestionOptions())
                        .OverviewDbPublisherShutdownSeconds);
                using var overviewDrainCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                overviewDrainCts.CancelAfter(TimeSpan.FromSeconds(shutdownSeconds));
                try
                {
                    await overviewExecution.WaitAsync(overviewDrainCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException ex)
                {
                    _ = ex; // observed; intentionally ignored at this boundary
                }
                // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    SpoolLogMessages.WriterStoppedWithError(_logger, ex);
                }
            }

            _overviewHandoff.AbandonOutstanding();
            if (_numberingHandoff is not null)
            {
                await _numberingHandoff.DisposeAsync().ConfigureAwait(false);
                _numberingHandoff = null;
            }

            _overviewJournal?.Dispose();
            _overviewJournal = null;

            try
            {
                _newsLog.Flush();
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                SpoolLogMessages.NewsLogFlushFailed(_logger, ex);
            }

            try
            {
                _pathSurvey.Flush();
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                SpoolLogMessages.PathSurveyFlushFailed(_logger, ex);
            }

            SpoolLogMessages.WriterStopped(_logger);
        }

        private async Task ProcessArticleAsync(
            InboundArticle article,
            long itemStart,
            CancellationToken cancellationToken)
        {
            var overviewAccepted = false;
            _feedDiagnostics.BeginSpoolWork();
            try
            {
                await EnqueueOverviewWorkAsync(article, itemStart, cancellationToken).ConfigureAwait(false);
                overviewAccepted = true;
                var newsStart = System.Diagnostics.Stopwatch.GetTimestamp();
                WriteNewsLog(article);
                _pipeline?.RecordNews(newsStart);
                WritePathSurvey(article);
                if (ArticlePlacementEnabled)
                {
                    if (article.Producer == InboundArticleProducer.BackFiller)
                    {
                        await StoreBackFillerAsync(article, cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await PlaceAfterPersistAsync(article, cancellationToken).ConfigureAwait(false);
                    }
                }
                else
                {
                    DiscardAcceptedArticle(article);
                }
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                if (!overviewAccepted)
                {
                    OverviewDbHandoffLogMessages.PublishFailed(
                        _logger,
                        ex,
                        article.MessageId,
                        article.Payload.Length);
                    if (ex is not OverviewCanonicalisationException)
                    {
                        await RequeueAsync(article).ConfigureAwait(false);
                    }
                }
                else
                {
                    SpoolLogMessages.FinishFailed(
                        _logger,
                        ex,
                        article.MessageId,
                        article.Payload.Length);
                }
            }
            finally
            {
                _feedDiagnostics.EndSpoolWork(article.Payload.Length, persisted: false);
            }
        }

        /// <summary>
        /// One NNTP TAKETHIS of a BackFiller article to one active StorageServer.
        /// </summary>
        /// <remarks>
        /// The target is the active registry entry with a dialable NNTP TLS listener port and the lowest
        /// <see cref="StorageServerFleetEntry.ServerId"/>, then ordinal FQDN. Advertised free
        /// space is ignored. This method does not call
        /// <see cref="StorageServerPlacementSelector"/> or <see cref="PlaceAfterPersistAsync"/>.
        /// Accepted and Duplicate are terminal success.
        /// <see cref="ArticlePlacementKind.RejectedPressure"/> is logged and retried once,
        /// after five seconds, against the same server and the same article. Every other
        /// <see cref="ArticlePlacementKind"/> is logged once and not retried. NNTPD does not
        /// place a second copy.
        /// </remarks>
        private async Task StoreBackFillerAsync(InboundArticle article, CancellationToken cancellationToken)
        {
            if (_placement is null || _placementRegistry is null)
            {
                return;
            }

            var started = Stopwatch.GetTimestamp();
            var artId = article.Record.ArtId.ToLowerHexString();
            try
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    ArticlePlacementLogMessages.Cancelled(_logger, artId, 0, 0, string.Empty, Elapsed(started), Attempt: 1);
                    return;
                }

                if (!TrySelectBackFillerTarget(_placementRegistry.GetActive(_time.GetUtcNow()), out var target)
                    || target.ListenerPort is not int port)
                {
                    ArticlePlacementLogMessages.NoActiveServer(_logger, artId, Elapsed(started), Attempt: 1);
                    return;
                }

                await PlaceOnSelectedTargetAsync(article.Record, target, port, artId, started, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                ArticlePlacementLogMessages.Cancelled(_logger, artId, 0, 0, string.Empty, Elapsed(started), Attempt: 1);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                ArticlePlacementLogMessages.TransportFailed(
                    _logger,
                    artId,
                    0,
                    0,
                    string.Empty,
                    ex.GetType().Name,
                    Elapsed(started),
                    Attempt: 1);
            }
        }

        /// <summary>
        /// Chooses one dialable active StorageServer for <see cref="StoreBackFillerAsync"/>.
        /// </summary>
        /// <remarks>
        /// Lowest <see cref="StorageServerFleetEntry.ServerId"/>, then ordinal FQDN.
        /// Entries without a listener port from 1 through 65535 are skipped. Free space
        /// and placement persistence are not used.
        /// </remarks>
        private static bool TrySelectBackFillerTarget(
            IReadOnlyList<StorageServerFleetEntry> active,
            out StorageServerFleetEntry selected)
        {
            ArgumentNullException.ThrowIfNull(active);
            selected = default;
            var found = false;
            foreach (var entry in active)
            {
                if (entry.ListenerPort is not (>= 1 and <= 65535))
                {
                    continue;
                }

                if (!found
                    || entry.ServerId < selected.ServerId
                    || (entry.ServerId == selected.ServerId
                        && string.CompareOrdinal(entry.Fqdn, selected.Fqdn) < 0))
                {
                    selected = entry;
                    found = true;
                }
            }

            return found;
        }

        /// <summary>
        /// One STORE after persist. Accepted and Duplicate complete placement.
        /// <see cref="ArticlePlacementKind.RejectedPressure"/> is retried once against the same
        /// target and article. Failures stay in this method so they cannot requeue OverviewDB
        /// work or undo persistence. NNTPD does not select or store a second copy.
        /// </summary>
        private async Task PlaceAfterPersistAsync(InboundArticle article, CancellationToken cancellationToken)
        {
            if (article.Producer is not (
                InboundArticleProducer.TakeThis
                or InboundArticleProducer.IHave
                or InboundArticleProducer.Post))
            {
                return;
            }

            if (_placement is null || _placementRegistry is null)
            {
                return;
            }

            var started = Stopwatch.GetTimestamp();
            var artId = article.Record.ArtId.ToLowerHexString();
            try
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    ArticlePlacementLogMessages.Cancelled(_logger, artId, 0, 0, string.Empty, Elapsed(started), Attempt: 1);
                    return;
                }

                var active = _placementRegistry.GetActive(_time.GetUtcNow());
                if (!StorageServerPlacementSelector.TrySelect(active, out var target) || target.ListenerPort is not int port)
                {
                    ArticlePlacementLogMessages.NoActiveServer(_logger, artId, Elapsed(started), Attempt: 1);
                    return;
                }

                await PlaceOnSelectedTargetAsync(article.Record, target, port, artId, started, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                ArticlePlacementLogMessages.Cancelled(_logger, artId, 0, 0, string.Empty, Elapsed(started), Attempt: 1);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                ArticlePlacementLogMessages.TransportFailed(
                    _logger,
                    artId,
                    0,
                    0,
                    string.Empty,
                    ex.GetType().Name,
                    Elapsed(started),
                    Attempt: 1);
            }
        }

        /// <summary>
        /// Stores <paramref name="record"/> on <paramref name="target"/>.
        /// <see cref="ArticlePlacementKind.RejectedPressure"/> is logged as attempt 1 and
        /// retried once, after <see cref="RejectedPressureRetryDelay"/>, with the same record
        /// and target. The second result is settled by <see cref="LogPlacementResult"/>.
        /// </summary>
        private async Task PlaceOnSelectedTargetAsync(
            ArticleRecord record,
            StorageServerFleetEntry target,
            int port,
            string artId,
            long started,
            CancellationToken cancellationToken)
        {
            var result = await _placement!.PlaceAsync(record, target, cancellationToken).ConfigureAwait(false);
            if (result.Kind != ArticlePlacementKind.RejectedPressure)
            {
                LogPlacementResult(result, artId, target, port, Elapsed(started), attempt: 1);
                return;
            }

            LogPlacementResult(result, artId, target, port, Elapsed(started), attempt: 1);
            await PressureRetryDelay(RejectedPressureRetryDelay, cancellationToken).ConfigureAwait(false);
            var retryStarted = Stopwatch.GetTimestamp();
            result = await _placement.PlaceAsync(record, target, cancellationToken).ConfigureAwait(false);
            LogPlacementResult(result, artId, target, port, Elapsed(retryStarted), attempt: 2);
        }

        /// <summary>Logs one placement result. The attempt number is the STORE call that produced it.</summary>
        private void LogPlacementResult(
            ArticlePlacementResult result,
            string artId,
            StorageServerFleetEntry target,
            int port,
            long elapsedMs,
            int attempt)
        {
            switch (result.Kind)
            {
                case ArticlePlacementKind.Accepted:
                    ArticlePlacementLogMessages.Accepted(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.Duplicate:
                    ArticlePlacementLogMessages.Duplicate(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.Conflict:
                    ArticlePlacementLogMessages.Conflict(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.RejectedCapacity:
                    ArticlePlacementLogMessages.RejectedCapacity(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.RejectedPressure:
                    ArticlePlacementLogMessages.RejectedPressure(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.RejectedInvalid:
                    ArticlePlacementLogMessages.RejectedInvalid(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.Cancelled:
                    ArticlePlacementLogMessages.Cancelled(_logger, artId, target.ServerId, port, target.Fqdn, elapsedMs, attempt);
                    break;
                case ArticlePlacementKind.AcknowledgementNotObserved:
                    ArticlePlacementLogMessages.AcknowledgementNotObserved(
                        _logger,
                        artId,
                        target.ServerId,
                        port,
                        target.Fqdn,
                        elapsedMs,
                        attempt);
                    break;
                default:
                    ArticlePlacementLogMessages.TransportFailed(
                        _logger,
                        artId,
                        target.ServerId,
                        port,
                        target.Fqdn,
                        result.Failure ?? result.Kind.ToString(),
                        elapsedMs,
                        attempt);
                    break;
            }
        }

        private static long Elapsed(long started) =>
            (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds;

        /// <summary>
        /// Writes the post-queue INN <c>news</c> event. Failures are logged and
        /// swallowed so the already-accepted article still reaches Path survey.
        /// </summary>
        private void WriteNewsLog(InboundArticle article)
        {
            try
            {
                var transit = _options.Value.Transit ?? new TransitOptions();
                if (!IngressNewsDisposition.TryCreateEvent(
                        article,
                        transit,
                        _catalogue,
                        _time.GetLocalNow(),
                        out var evt))
                {
                    return;
                }

                _newsLog.Write(in evt);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                SpoolLogMessages.NewsLogFailed(_logger, ex, article.MessageId);
            }
        }

        /// <summary>
        /// Writes the canonical Path-survey observation. Failures are logged and
        /// swallowed so the worker still discards the article and continues.
        /// </summary>
        private void WritePathSurvey(InboundArticle article)
        {
            try
            {
                _pathSurvey.Write(article.Record.Path);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                SpoolLogMessages.PathSurveyFailed(_logger, ex, article.MessageId);
            }
        }

        /// <summary>
        /// Drops <paramref name="article"/> after Path survey. The body is not copied,
        /// written, or passed to StorageServer selection or NNTP TAKETHIS placement.
        /// </summary>
        private static void DiscardAcceptedArticle(InboundArticle article)
        {
            ArgumentNullException.ThrowIfNull(article);
        }

        /// <summary>
        /// Canonicalises, assigns a producer sequence, and durably journals the exact
        /// protobuf payload before scheduling publication. Does not call RabbitMQ.
        /// </summary>
        private async Task EnqueueOverviewWorkAsync(
            InboundArticle article,
            long itemStart,
            CancellationToken cancellationToken)
        {
            var workQueue = _overviewWorkQueue
                ?? throw new InvalidOperationException("OverviewDB work queue is not started.");
            var journal = _overviewJournal
                ?? throw new InvalidOperationException("OverviewDB publisher journal is not started.");

            var encodeStart = System.Diagnostics.Stopwatch.GetTimestamp();
            var entry = journal.Append(article.Record);
            _pipeline?.RecordEncode(encodeStart);
            _pipeline?.RecordToPublishStart(itemStart);

            var item = new OverviewDbWorkItem(entry.Payload, article.MessageId, entry.ProducerSeq);
            try
            {
                var result = await workQueue.EnqueueAsync(item, cancellationToken).ConfigureAwait(false);
                if (result != ArticleEnqueueResult.Accepted)
                {
                    // Durable journal acceptance already succeeded. Publication is recovered from the journal.
                    OverviewDbHandoffLogMessages.RequeueUnavailable(_logger, article.MessageId);
                }
            }
            catch (OperationCanceledException)
            {
                // Durable journal acceptance already succeeded. Cancellation must not allocate a new sequence.
            }
        }

        private async Task RequeueAsync(InboundArticle article)
        {
            var result = await _queue.EnqueueAsync(article, CancellationToken.None).ConfigureAwait(false);
            if (result == ArticleEnqueueResult.Accepted)
            {
                OverviewDbHandoffLogMessages.Requeued(_logger, article.MessageId);
                return;
            }

            OverviewDbHandoffLogMessages.RequeueUnavailable(_logger, article.MessageId);
        }
    }
}
