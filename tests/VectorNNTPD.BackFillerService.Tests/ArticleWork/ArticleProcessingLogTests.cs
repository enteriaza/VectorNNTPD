using System.Diagnostics;
using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using Serilog.Extensions.Logging;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// Regression coverage for <see cref="ProviderArticleWorkHandler"/> completion logging: one structured information event per handled item,
    /// without article body or transport detail on the information path.
    /// </summary>
    public sealed class ArticleProcessingLogTests
    {
        /// <summary>
        /// Expected <see cref="Microsoft.Extensions.Logging.EventId"/> for the single article-processed completion log line.
        /// </summary>
        private const int ArticleProcessedEventId = 5321;

        /// <summary>
        /// Successful retention emits exactly one information event with RequestId, message id, backbone, outcome <c>Found</c>, and elapsed time from NNTP command start.
        /// </summary>
        [Fact]
        public async Task Found_logs_one_information_event_with_identity_outcome_and_elapsed()
        {
            var started = Stopwatch.GetTimestamp() - (long)Math.Round(1.25 * Stopwatch.Frequency);
            var requestId = Guid.Parse("11111111-2222-3333-4444-555555555555");
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), started));

            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.Success, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Found");
            var seconds = ElapsedSeconds(entry.Message);
            Assert.InRange(seconds, 1.25, 5.0);
            Assert.DoesNotContain("body", entry.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Terminal <c>ArticleProcessed</c> is withheld while retention admission is held, then emits Found with the original RequestId.
        /// </summary>
        [Fact]
        public async Task Retention_admission_success_emits_terminal_Found_only_after_admission()
        {
            var requestId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var inner = CreateRetention();
            var gated = new GatedRetentionAuthority(inner, entered, release);
            var handler = CreateHandler(
                logger,
                gated,
                new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), Stopwatch.GetTimestamp()));

            // RetainCanonical is synchronous; run the handler off the test thread so the gate cannot deadlock.
            var handling = Task.Run(
                () => handler.HandleAsync(
                    Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                    CancellationToken.None).AsTask());

            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.DoesNotContain(
                logger.Entries,
                static e => e.Level == LogLevel.Information && e.EventId.Id == ArticleProcessedEventId);

            release.SetResult();
            var result = await handling.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(ArticleWorkOutcome.Success, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Found");
            Assert.Equal(string.Empty, StructuredString(entry, "Reason"));
        }

        /// <summary>
        /// Retention rejection emits terminal Failed with the retention kind, not Found, and preserves RequestId.
        /// </summary>
        [Fact]
        public async Task Retention_admission_reject_emits_Failed_not_Found()
        {
            var requestId = Guid.Parse("bbbbbbbb-cccc-dddd-eeee-ffffffffffff");
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            retention.BeginShutdown();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), Stopwatch.GetTimestamp()));

            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.RetentionRejected, result.Outcome);
            Assert.Equal(nameof(ArticleRetentionKind.ShuttingDown), result.Error);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Failed");
            Assert.Equal(nameof(ArticleRetentionKind.ShuttingDown), StructuredString(entry, "Reason"));
            Assert.DoesNotContain("outcome=Found", entry.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Pre-cancelled token emits one Failed terminal event with RequestId and Cancelled outcome (no Found).
        /// </summary>
        [Fact]
        public async Task Cancellation_before_retrieval_emits_one_Failed_terminal_event()
        {
            var requestId = Guid.Parse("cccccccc-dddd-eeee-ffff-000000000001");
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), Stopwatch.GetTimestamp()));

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                cts.Token);

            Assert.Equal(ArticleWorkOutcome.Cancelled, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Failed");
            Assert.DoesNotContain("outcome=Found", entry.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Cancellation during retrieval emits one Failed terminal event; no Found and no duplicate 5321.
        /// </summary>
        [Fact]
        public async Task Cancellation_during_retrieval_emits_one_Failed_terminal_event()
        {
            var requestId = Guid.Parse("dddddddd-eeee-ffff-0000-111111111111");
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            using var cts = new CancellationTokenSource();
            var handler = CreateHandler(
                logger,
                retention,
                new CancellingRetriever(cts));

            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                cts.Token);

            Assert.Equal(ArticleWorkOutcome.Cancelled, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Failed");
            Assert.Equal(1, logger.Entries.Count(static e => e.EventId.Id == ArticleProcessedEventId));
        }

        /// <summary>
        /// Handler does not publish RPC replies; retention success still logs Found independently of publication.
        /// </summary>
        [Fact]
        public async Task Handler_terminal_Found_is_independent_of_response_publication()
        {
            // Publication lives in ArticleWorkDeliveryPipeline / ArticleWorkResponsePublisher (separate EventIds).
            // Equivalent lifecycle boundary: terminal Found after retention with RequestId, exactly once.
            var requestId = Guid.Parse("eeeeeeee-ffff-0000-1111-222222222222");
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), Stopwatch.GetTimestamp()));

            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.Success, result.Outcome);
            AssertCompletion(
                AssertSingleCompletion(logger),
                requestId,
                ArticleWorkTestDeliveries.CanonicalMessageId,
                "Giganews",
                "Found");
        }

        /// <summary>
        /// Provider not-found maps to outcome <c>NotFound</c> in one information completion event; no duplicate information logs.
        /// </summary>
        [Fact]
        public async Task NotFound_logs_one_information_event()
        {
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(
                    payload: null,
                    ArticleRetrievalResult.Failed(ArticleRetrievalKind.ArticleNotFound, 430, "no such article", sessionReusable: true),
                    commandStartedTimestamp: Stopwatch.GetTimestamp()));

            var requestId = Guid.Parse("12121212-3434-5656-7878-909090909090");
            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Eweka", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.ArticleNotFound, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Eweka", "NotFound");
        }

        /// <summary>
        /// Parse/validation failure logs outcome <c>ValidationFailed</c> with the machine reason (not raw wire text) in one information event.
        /// </summary>
        [Fact]
        public async Task ValidationFailure_logs_one_information_event_with_the_parser_reason()
        {
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(
                    ArticleWorkTestArticles.InvalidMessageId(),
                    ArticleRetrievalResult.Retrieved(220, "follows"),
                    Stopwatch.GetTimestamp()));

            var requestId = Guid.Parse("21212121-4343-6565-8787-090909090909");
            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.InvalidArticle, result.Outcome);
            Assert.Equal("InvalidMessageId", result.Error);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "ValidationFailed");
            Assert.Equal("InvalidMessageId", StructuredString(entry, "Reason"));
            Assert.DoesNotContain("malformed-id", entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("outcome=Found", entry.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Provider transport failure logs outcome <c>Failed</c> with the retrieval diagnostic reason and connection id.
        /// </summary>
        [Fact]
        public async Task TransportFailure_logs_one_information_event_with_failed()
        {
            var connectionId = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(
                    payload: null,
                    ArticleRetrievalResult.Failed(ArticleRetrievalKind.ProviderFailure, 400, "connection reset", sessionReusable: false),
                    Stopwatch.GetTimestamp(),
                    connectionId));

            var requestId = Guid.Parse("31313131-5353-7575-9797-191919191919");
            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.ProviderFailure, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Failed");
            Assert.Equal("connection reset", StructuredString(entry, "Reason"));
            Assert.Equal("400", StructuredString(entry, "StatusCode"));
            Assert.Equal(connectionId.ToString("D"), StructuredString(entry, "ConnectionId"));
            Assert.DoesNotContain("ValidationFailed", entry.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Blank request identities render as <c>(none)</c> placeholders; elapsed still appears when command timing is absent.
        /// </summary>
        [Fact]
        public async Task Unresolved_identity_uses_the_existing_none_placeholder()
        {
            var logger = new CollectingLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var handler = CreateHandler(
                logger,
                retention,
                new ScriptedRetriever(
                    payload: null,
                    ArticleRetrievalResult.Failed(ArticleRetrievalKind.ProviderFailure, null, "down", sessionReusable: false),
                    commandStartedTimestamp: 0));

            var requestId = Guid.Parse("41414141-6161-8181-a1a1-b1b1b1b1b1b1");
            var result = await handler.HandleAsync(Item(" ", "", requestId), CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.ProviderFailure, result.Outcome);
            var entry = AssertSingleCompletion(logger);
            AssertCompletion(entry, requestId, "(none)", "(none)", "Failed");
            // The logger message may render a short "s" or the full word "seconds" for the elapsed suffix.
            Assert.Matches(@"elapsed=0\.000 (?:s|seconds)", entry.Message);
        }

        /// <summary>
        /// Live NNTP retrieval keeps TX/RX debug wire logs on the registry logger while completion stays on the handler logger as a single information event without body text.
        /// </summary>
        [Fact]
        public async Task Live_article_keeps_debug_wire_logging_and_emits_one_completion_event()
        {
            var wire = new CollectingLogger<NntpProviderRegistry>();
            var completion = new CollectingLogger<ProviderArticleWorkHandler>();
            var factory = new ScriptedNntpTransportFactory();
            var server = new ScriptedNntpServer();
            server.Respond(_ => ArticleWorkTestArticles.ArticleResponse(ArticleWorkTestArticles.Valid()));
            factory.Enqueue(server);
            await using var registry = new NntpProviderRegistry(
                new StaticBackFillerProviderCatalog(
                [
                    new BackFillerProviderDefinition("Giganews", "127.0.0.1", 119, false, null, null, 0, 1),
                ]),
                factory,
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                },
                TimeSpan.FromSeconds(2),
                wire);
            await using var retention = CreateRetention();
            var handler = new ProviderArticleWorkHandler(
                new NntpArticleRetriever(registry),
                retention,
                new NntpArticleParser("backfiller.test"),
                sharedConfiguration: null,
                serverId: 0,
                completion);

            var requestId = Guid.Parse("51515151-7171-9191-b1b1-c1c1c1c1c1c1");
            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", requestId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.Success, result.Outcome);
            var entry = AssertSingleCompletion(completion);
            AssertCompletion(entry, requestId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Found");
            Assert.Contains(
                wire.Entries,
                static candidate => candidate.Level == LogLevel.Debug
                    && candidate.Message.Contains("TX: ARTICLE <12345@example.invalid>", StringComparison.Ordinal));
            Assert.Contains(
                wire.Entries,
                static candidate => candidate.Level == LogLevel.Debug
                    && candidate.Message.Contains("RX: ARTICLE payload complete", StringComparison.Ordinal));
            Assert.DoesNotContain(
                wire.Entries,
                static candidate => candidate.Message.Contains("Article processed", StringComparison.Ordinal));
            Assert.DoesNotContain(
                wire.Entries,
                static candidate => candidate.Message.Contains("NNTP provider retrieval failed", StringComparison.Ordinal));
            Assert.DoesNotContain("body", entry.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// A non-invariant culture still renders elapsed seconds with a dot and three fractional digits, and the structured value stays a number.
        /// </summary>
        [Fact]
        public async Task Elapsed_stays_invariant_three_decimal_seconds_for_success_and_failure()
        {
            var originalCulture = CultureInfo.CurrentCulture;
            var originalUiCulture = CultureInfo.CurrentUICulture;
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");
            CultureInfo.CurrentUICulture = CultureInfo.CurrentCulture;
            try
            {
                var foundLogger = new CollectingLogger<ProviderArticleWorkHandler>();
                await using var retention = CreateRetention();
                var started = Stopwatch.GetTimestamp() - (long)Math.Round(1.25 * Stopwatch.Frequency);
                var found = CreateHandler(
                    foundLogger,
                    retention,
                    new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), started));
                var foundId = Guid.Parse("61616161-8181-a1a1-c1c1-d1d1d1d1d1d1");
                var foundResult = await found.HandleAsync(
                    Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", foundId),
                    CancellationToken.None);
                Assert.Equal(ArticleWorkOutcome.Success, foundResult.Outcome);
                var foundEntry = AssertSingleCompletion(foundLogger);
                AssertCompletion(foundEntry, foundId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Found");

                var failedLogger = new CollectingLogger<ProviderArticleWorkHandler>();
                var failed = CreateHandler(
                    failedLogger,
                    retention,
                    new ScriptedRetriever(
                        payload: null,
                        ArticleRetrievalResult.Failed(ArticleRetrievalKind.ProviderFailure, null, "down", sessionReusable: false),
                        commandStartedTimestamp: 0));
                var failedId = Guid.Parse("71717171-9191-b1b1-d1d1-e1e1e1e1e1e1");
                var failedResult = await failed.HandleAsync(
                    Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", failedId),
                    CancellationToken.None);
                Assert.Equal(ArticleWorkOutcome.ProviderFailure, failedResult.Outcome);
                var failedEntry = AssertSingleCompletion(failedLogger);
                AssertCompletion(failedEntry, failedId, ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", "Failed");
                Assert.Equal(0d, ElapsedValue(failedEntry));
                Assert.Contains("elapsed=0.000 ", failedEntry.Message, StringComparison.Ordinal);
            }
            finally
            {
                CultureInfo.CurrentCulture = originalCulture;
                CultureInfo.CurrentUICulture = originalUiCulture;
            }
        }

        /// <summary>
        /// Serilog renders the Information completion event with the same three-decimal elapsed text and a numeric Elapsed property.
        /// </summary>
        [Fact]
        public async Task Serilog_renders_information_completion_with_numeric_elapsed_seconds()
        {
            var sink = new ListSink();
            using var serilog = new LoggerConfiguration().MinimumLevel.Verbose().WriteTo.Sink(sink).CreateLogger();
            using var factory = new SerilogLoggerFactory(serilog, dispose: false);
            var logger = factory.CreateLogger<ProviderArticleWorkHandler>();
            await using var retention = CreateRetention();
            var started = Stopwatch.GetTimestamp() - (long)Math.Round(1.5 * Stopwatch.Frequency);
            var handler = new ProviderArticleWorkHandler(
                new ScriptedRetriever(
                    payload: null,
                    ArticleRetrievalResult.Failed(ArticleRetrievalKind.ArticleNotFound, 430, "no such article", sessionReusable: true),
                    started),
                retention,
                new NntpArticleParser("backfiller.test"),
                sharedConfiguration: null,
                serverId: 0,
                logger);

            var notFoundId = Guid.Parse("81818181-a1a1-c1c1-e1e1-f1f1f1f1f1f1");
            var result = await handler.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Eweka", notFoundId),
                CancellationToken.None);

            Assert.Equal(ArticleWorkOutcome.ArticleNotFound, result.Outcome);
            var entry = Assert.Single(sink.Events);
            Assert.Equal(LogEventLevel.Information, entry.Level);
            var rendered = entry.RenderMessage(CultureInfo.InvariantCulture);
            Assert.Contains("Article processed", rendered, StringComparison.Ordinal);
            Assert.Contains("NotFound", rendered, StringComparison.Ordinal);
            Assert.Contains($"requestId=\"{notFoundId:D}\"", rendered, StringComparison.Ordinal);
            Assert.Matches(ElapsedPattern(), rendered);
            Assert.True(entry.Properties.TryGetValue("RequestId", out var requestIdProperty));
            Assert.Equal(notFoundId.ToString("D"), Assert.IsType<string>(Assert.IsType<ScalarValue>(requestIdProperty).Value));
            Assert.True(entry.Properties.TryGetValue("Elapsed", out var elapsedProperty));
            var scalar = Assert.IsType<ScalarValue>(elapsedProperty);
            Assert.InRange(Assert.IsType<double>(scalar.Value), 1.5d, 5d);

            sink.Events.Clear();
            var foundId = Guid.Parse("91919191-b1b1-d1d1-f1f1-020202020202");
            var found = new ProviderArticleWorkHandler(
                new ScriptedRetriever(ArticleWorkTestArticles.Valid(), ArticleRetrievalResult.Retrieved(220, "follows"), started),
                retention,
                new NntpArticleParser("backfiller.test"),
                sharedConfiguration: null,
                serverId: 0,
                logger);
            var foundResult = await found.HandleAsync(
                Item(ArticleWorkTestDeliveries.CanonicalMessageId, "Giganews", foundId),
                CancellationToken.None);
            Assert.Equal(ArticleWorkOutcome.Success, foundResult.Outcome);
            var foundEntry = Assert.Single(sink.Events);
            Assert.Equal(LogEventLevel.Information, foundEntry.Level);
            var foundRendered = foundEntry.RenderMessage(CultureInfo.InvariantCulture);
            Assert.Contains("outcome=\"Found\"", foundRendered, StringComparison.Ordinal);
            Assert.Contains($"requestId=\"{foundId:D}\"", foundRendered, StringComparison.Ordinal);
            Assert.Matches(ElapsedPattern(), foundRendered);
            Assert.True(foundEntry.Properties.TryGetValue("Elapsed", out var foundElapsed));
            Assert.InRange(Assert.IsType<double>(Assert.IsType<ScalarValue>(foundElapsed).Value), 1.5d, 5d);
        }

        /// <summary>
        /// Builds a handler with a fixed local parser identity and the supplied retriever/retention for logging assertions.
        /// </summary>
        /// <param name="logger">Collects completion logs from the handler under test.</param>
        /// <param name="retention">Authority used when a retrieved article is retained.</param>
        /// <param name="retriever">Scripted or live retrieval seam.</param>
        /// <returns>A configured <see cref="ProviderArticleWorkHandler"/>.</returns>
        private static ProviderArticleWorkHandler CreateHandler(
            CollectingLogger<ProviderArticleWorkHandler> logger,
            IArticleRetentionAuthority retention,
            INntpArticleRetriever retriever)
        {
            return new ProviderArticleWorkHandler(
                retriever,
                retention,
                new NntpArticleParser("backfiller.test"),
                sharedConfiguration: null,
                serverId: 0,
                logger);
        }

        /// <summary>
        /// Creates a small in-memory retention authority with production-like listener metadata for handler tests.
        /// </summary>
        /// <returns>An <see cref="ArticleRetentionAuthority"/> disposed by callers.</returns>
        private static ArticleRetentionAuthority CreateRetention() =>
            new(
                new BackFillerArticleRetentionRuntimeOptions(1024 * 1024, TimeSpan.FromHours(1), TimeSpan.FromMinutes(1), 256, TimeSpan.FromHours(1)),
                "backfiller.test",
                563,
                TimeProvider.System,
                NullLogger<ArticleRetentionAuthority>.Instance);

        /// <summary>
        /// Minimal work item with a fake settlement lease; not used to assert RabbitMQ settlement in these tests.
        /// </summary>
        /// <param name="messageId">Requested NNTP message-id.</param>
        /// <param name="backbone">Provider backbone name carried on the request.</param>
        /// <param name="requestId">Logical Article Work RequestId. Defaults to a new Guid when omitted.</param>
        /// <returns>An <see cref="ArticleWorkItem"/> for handler invocation.</returns>
        private static ArticleWorkItem Item(string messageId, string backbone, Guid? requestId = null)
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            return new ArticleWorkItem(
                new ArticleWorkRequest(1, requestId ?? Guid.NewGuid(), messageId, backbone),
                "corr",
                "reply",
                new ArticleWorkSettlementLease(channel, 1, 1));
        }

        /// <summary>
        /// Asserts exactly one information log uses <see cref="ArticleProcessedEventId"/> and no other information events were emitted.
        /// </summary>
        /// <param name="logger">Logger populated by the handler under test.</param>
        /// <returns>The sole completion log entry.</returns>
        private static CollectedLog AssertSingleCompletion(CollectingLogger<ProviderArticleWorkHandler> logger)
        {
            var information = logger.Entries.Where(static entry => entry.Level == LogLevel.Information).ToArray();
            var entry = Assert.Single(information);
            Assert.Equal(ArticleProcessedEventId, entry.EventId.Id);
            Assert.DoesNotContain(
                logger.Entries,
                static candidate => candidate.Level == LogLevel.Information && candidate.EventId.Id != ArticleProcessedEventId);
            return entry;
        }

        /// <summary>
        /// Asserts structured completion properties for RequestId, identity, outcome label, and elapsed suffix pattern.
        /// </summary>
        /// <param name="entry">Collected completion log line.</param>
        /// <param name="requestId">Expected work-item RequestId.</param>
        /// <param name="messageId">Expected message-id token in the message.</param>
        /// <param name="backbone">Expected backbone token in the message.</param>
        /// <param name="outcome">Expected outcome label (for example <c>Found</c> or <c>NotFound</c>).</param>
        private static void AssertCompletion(
            CollectedLog entry,
            Guid requestId,
            string messageId,
            string backbone,
            string outcome)
        {
            Assert.Equal(requestId.ToString("D"), StructuredString(entry, "RequestId"));
            Assert.Equal(messageId, StructuredString(entry, "MessageId"));
            Assert.Equal(backbone, StructuredString(entry, "Backbone"));
            Assert.Equal(outcome, StructuredString(entry, "Outcome"));
            Assert.Contains($"requestId={requestId:D}", entry.Message, StringComparison.Ordinal);
            Assert.Contains($"messageId={messageId}", entry.Message, StringComparison.Ordinal);
            Assert.Contains($"backbone={backbone}", entry.Message, StringComparison.Ordinal);
            Assert.Contains($"outcome={outcome}", entry.Message, StringComparison.Ordinal);
            Assert.Matches(ElapsedPattern(), entry.Message);
            var elapsed = ElapsedValue(entry);
            Assert.True(elapsed >= 0d);
            Assert.False(double.IsNaN(elapsed));
            Assert.Contains(
                $"elapsed={elapsed.ToString("0.000", CultureInfo.InvariantCulture)} ",
                entry.Message,
                StringComparison.Ordinal);
        }

        /// <summary>Reads a string structured property from the source-generated logger state.</summary>
        /// <param name="entry">Completion entry captured from <see cref="CollectingLogger{T}"/>.</param>
        /// <param name="name">Property name (for example <c>RequestId</c>).</param>
        /// <returns>The string property value.</returns>
        private static string StructuredString(CollectedLog entry, string name)
        {
            foreach (var item in Assert.IsAssignableFrom<System.Collections.IEnumerable>(entry.State))
            {
                if (item is KeyValuePair<string, object?> nullable && nullable.Key == name)
                {
                    return Assert.IsType<string>(nullable.Value);
                }

                if (item is KeyValuePair<string, object> pair && pair.Key == name)
                {
                    return Assert.IsType<string>(pair.Value);
                }
            }

            throw new Xunit.Sdk.XunitException($"ArticleProcessed logger state has no string {name} property.");
        }

        /// <summary>Reads the numeric <c>Elapsed</c> property from the source-generated logger state.</summary>
        /// <param name="entry">Completion entry captured from <see cref="CollectingLogger{T}"/>.</param>
        /// <returns>Elapsed seconds stored on the event.</returns>
        /// <exception cref="Xunit.Sdk.XunitException">The state has no numeric <c>Elapsed</c> property, or that property is not a <see cref="double"/>.</exception>
        private static double ElapsedValue(CollectedLog entry)
        {
            foreach (var item in Assert.IsAssignableFrom<System.Collections.IEnumerable>(entry.State))
            {
                if (item is KeyValuePair<string, object?> nullable && nullable.Key == "Elapsed")
                {
                    return Assert.IsType<double>(nullable.Value);
                }

                if (item is KeyValuePair<string, object> pair && pair.Key == "Elapsed")
                {
                    return Assert.IsType<double>(pair.Value);
                }
            }

            throw new Xunit.Sdk.XunitException("ArticleProcessed logger state has no numeric Elapsed property.");
        }

        /// <summary>
        /// Parses the <c>elapsed=</c> seconds field from a completion message for range assertions.
        /// </summary>
        /// <param name="message">Rendered completion log text.</param>
        /// <returns>Elapsed seconds from the structured field.</returns>
        private static double ElapsedSeconds(string message)
        {
            var match = ElapsedPattern().Match(message);
            Assert.True(match.Success);
            return double.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
        }

        /// <summary>
        /// Regex matching the completion log elapsed suffix (<c>s</c> or <c>seconds</c>).
        /// </summary>
        /// <returns>A culture-invariant pattern for elapsed extraction and assertion.</returns>
        private static Regex ElapsedPattern() => new(@"elapsed=(\d+\.\d{3}) (?:s|seconds)", RegexOptions.CultureInvariant);

        /// <summary>In-memory Serilog sink for one completion-event assertion.</summary>
        private sealed class ListSink : ILogEventSink
        {
            /// <summary>Events passed to <see cref="Emit"/>.</summary>
            internal List<LogEvent> Events { get; } = [];

            /// <inheritdoc />
            public void Emit(LogEvent logEvent)
            {
                ArgumentNullException.ThrowIfNull(logEvent);
                Events.Add(logEvent);
            }
        }

        /// <summary>
        /// Holds <see cref="RetainCanonical"/> behind explicit TCS gates so tests prove terminal logging waits for admission.
        /// </summary>
        private sealed class GatedRetentionAuthority : IArticleRetentionAuthority
        {
            private readonly ArticleRetentionAuthority _inner;
            private readonly TaskCompletionSource _entered;
            private readonly TaskCompletionSource _release;

            /// <summary>Wraps a real authority with enter/release gates around admission.</summary>
            internal GatedRetentionAuthority(
                ArticleRetentionAuthority inner,
                TaskCompletionSource entered,
                TaskCompletionSource release)
            {
                _inner = inner;
                _entered = entered;
                _release = release;
            }

            /// <inheritdoc />
            public TimeSpan SweepInterval => _inner.SweepInterval;

            /// <inheritdoc />
            public long RetainedPayloadBytes => _inner.RetainedPayloadBytes;

            /// <inheritdoc />
            public long ClaimHeldPayloadBytes => _inner.ClaimHeldPayloadBytes;

            /// <inheritdoc />
            public int RetainedCount => _inner.RetainedCount;

            /// <inheritdoc />
            public ArticleRetentionResult RetainCanonical(
                string messageId,
                Guid requestId,
                ArticleRecord record,
                NntpArticleHeaderName selectedDateHeaderName,
                string? endpointFqdn = null, string? backbone = null)
            {
                _entered.TrySetResult();
                _release.Task.GetAwaiter().GetResult();
                return _inner.RetainCanonical(messageId, requestId, record, selectedDateHeaderName, endpointFqdn, backbone);
            }

            /// <inheritdoc />
            public ArticleDeliveryClaimResult TryClaimForDelivery(ReadOnlySpan<byte> messageIdOctets) =>
                _inner.TryClaimForDelivery(messageIdOctets);

            /// <inheritdoc />
            public bool TryCancelPendingRequest(Guid requestId) => _inner.TryCancelPendingRequest(requestId);

            /// <inheritdoc />
            public bool TryActivateClientAvailability(Guid requestId) => _inner.TryActivateClientAvailability(requestId);

            /// <inheritdoc />
            public long SweepExpired() => _inner.SweepExpired();

            /// <inheritdoc />
            public void BeginShutdown() => _inner.BeginShutdown();
        }

        /// <summary>Cancels the caller's token then throws <see cref="OperationCanceledException"/> from retrieval.</summary>
        private sealed class CancellingRetriever : INntpArticleRetriever
        {
            private readonly CancellationTokenSource _cts;

            /// <summary>Creates a retriever that cancels <paramref name="cts"/> before throwing OCE.</summary>
            internal CancellingRetriever(CancellationTokenSource cts) => _cts = cts;

            /// <inheritdoc />
            public Task<ArticleRetrievalResult> RetrieveAsync(
                ArticleWorkItem item,
                int maxArticleBytes,
                Func<ReadOnlyMemory<byte>, ArticleRecordCreateResult> consumePayload,
                CancellationToken cancellationToken)
            {
                ArgumentNullException.ThrowIfNull(item);
                ArgumentNullException.ThrowIfNull(consumePayload);
                _cts.Cancel();
                throw new OperationCanceledException(cancellationToken);
            }
        }

        /// <summary>
        /// Fake retriever that optionally invokes the payload callback once, then returns a fixed <see cref="ArticleRetrievalResult"/>.
        /// Does not perform NNTP I/O, honor <paramref name="maxArticleBytes"/> limits, or observe cancellation.
        /// </summary>
        private sealed class ScriptedRetriever : INntpArticleRetriever
        {
            /// <summary>Destuffed article bytes passed to <c>consumePayload</c> when non-null.</summary>
            private readonly byte[]? _payload;

            /// <summary>Result returned after optional payload consumption; timestamp may be overwritten.</summary>
            private readonly ArticleRetrievalResult _result;

            /// <summary>Stopwatch timestamp applied to the returned result's command-start field.</summary>
            private readonly long _commandStartedTimestamp;

            /// <summary>
            /// Captures scripted retrieval inputs for elapsed and outcome logging tests.
            /// </summary>
            /// <param name="payload">Article bytes for the callback, or null to skip consumption (failures).</param>
            /// <param name="result">Base retrieval result (kind, code, session reuse).</param>
            /// <param name="commandStartedTimestamp">Value assigned to <see cref="ArticleRetrievalResult.CommandStartedTimestamp"/> on return.</param>
            /// <summary>Optional physical connection identity stamped onto the returned result.</summary>
            private readonly Guid _connectionId;

            /// <summary>Configures scripted retrieval inputs for elapsed and outcome logging tests.</summary>
            /// <param name="payload">Article bytes for the callback, or null to skip consumption (failures).</param>
            /// <param name="result">Base retrieval result (kind, code, session reuse).</param>
            /// <param name="commandStartedTimestamp">Value assigned to <see cref="ArticleRetrievalResult.CommandStartedTimestamp"/> on return.</param>
            /// <param name="connectionId">Optional connection identity stamped onto the returned result.</param>
            internal ScriptedRetriever(
                byte[]? payload,
                ArticleRetrievalResult result,
                long commandStartedTimestamp,
                Guid connectionId = default)
            {
                _payload = payload;
                _result = result;
                _commandStartedTimestamp = commandStartedTimestamp;
                _connectionId = connectionId;
            }

            /// <summary>
            /// Invokes <paramref name="consumePayload"/> when payload is present, stamps command start time, and completes synchronously.
            /// </summary>
            /// <param name="item">Work item (required non-null).</param>
            /// <param name="maxArticleBytes">Ignored by this fake.</param>
            /// <param name="consumePayload">Parser/materialization callback (required non-null).</param>
            /// <param name="cancellationToken">Ignored by this fake.</param>
            /// <returns>The configured <see cref="ArticleRetrievalResult"/>.</returns>
            public Task<ArticleRetrievalResult> RetrieveAsync(
                ArticleWorkItem item,
                int maxArticleBytes,
                Func<ReadOnlyMemory<byte>, ArticleRecordCreateResult> consumePayload,
                CancellationToken cancellationToken)
            {
                ArgumentNullException.ThrowIfNull(item);
                ArgumentNullException.ThrowIfNull(consumePayload);
                if (_payload is not null)
                {
                    _ = consumePayload(_payload);
                }

                _result.CommandStartedTimestamp = _commandStartedTimestamp;
                _result.ConnectionId = _connectionId;
                return Task.FromResult(_result);
            }
        }
    }
}
