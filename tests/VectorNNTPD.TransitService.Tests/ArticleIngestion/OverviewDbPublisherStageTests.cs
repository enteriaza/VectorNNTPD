using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.ArticleIngestion.OverviewDb;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.TransitService.Tests.Fixtures;
using VectorNNTPD.TransitService.Tests.TestDoubles;

namespace VectorNNTPD.TransitService.Tests.ArticleIngestion;

/// <summary>OverviewDB intermediate work-queue and publisher-pool contracts.</summary>
public sealed class OverviewDbPublisherStageTests
{
    [Fact]
    public async Task WorkQueue_BackpressuresWhenByteBudgetExhausted()
    {
        var queue = new OverviewDbWorkQueue(memoryLimitBytes: 10);
        var first = new OverviewDbWorkItem(new byte[8], "<a@test>");
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(first, CancellationToken.None));

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        var second = new OverviewDbWorkItem(new byte[8], "<b@test>");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => queue.EnqueueAsync(second, cts.Token).AsTask());
        Assert.True(queue.WaitingProducerCount >= 0);
        Assert.Equal(1, queue.Count);
    }

    [Fact]
    public async Task PublisherPool_PublishesMemberships_WithoutRabbitMqConfirm()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        using var journal = OverviewPublisherJournal.Open(journalDir);
        journal.Append(CanonicalArticleText.CreateQueued("<m@test>", InboundArticleProducer.TakeThis).Record);
        var work = new OverviewDbWorkQueue(memoryLimitBytes: 1024 * 1024);
        var publisher = new RecordingOverviewDbHandoffPublisher();
        var sink = new AutoCompleteOverviewDbMembershipSink();
        var options = new ArticleIngestionOptions
        {
            OverviewDbMinPublisherWorkers = 1,
            OverviewDbMaxPublisherWorkers = 1,
            MaxPublishConcurrency = 1,
            ScaleIntervalSeconds = 3600,
        };

        using var cts = new CancellationTokenSource();
        var pool = new OverviewDbPublisherPool(work, publisher, options, NullLogger.Instance, sink, journal: journal);
        var run = pool.RunAsync(cts.Token);

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (journal.GetPending().Length > 0)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        Assert.True(sink.PublishCount >= 1);
        Assert.Empty(publisher.Payloads);

        work.Complete();
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task PublisherPool_RetriesIncompleteMembership()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        using var journal = OverviewPublisherJournal.Open(journalDir);
        journal.Append(CanonicalArticleText.CreateQueued("<r@test>", InboundArticleProducer.TakeThis).Record);
        var work = new OverviewDbWorkQueue(memoryLimitBytes: 1024 * 1024);
        var publisher = new RecordingOverviewDbHandoffPublisher();
        var sink = new AutoCompleteOverviewDbMembershipSink { FailuresRemaining = 1 };
        var options = new ArticleIngestionOptions
        {
            OverviewDbMinPublisherWorkers = 1,
            OverviewDbMaxPublisherWorkers = 1,
            ScaleIntervalSeconds = 3600,
        };

        using var cts = new CancellationTokenSource();
        var pool = new OverviewDbPublisherPool(work, publisher, options, NullLogger.Instance, sink, journal: journal);
        var run = pool.RunAsync(cts.Token);

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (journal.GetPending().Length > 0)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        Assert.True(sink.PublishCount >= 2);
        Assert.Empty(publisher.Payloads);

        work.Complete();
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task PublisherPool_KeepsSingleOrderedWorker_EvenUnderPressure()
    {
        var work = new OverviewDbWorkQueue(memoryLimitBytes: 1024);
        var options = new ArticleIngestionOptions
        {
            MinWorkers = 1,
            MaxWorkers = 1,
            OverviewDbMinPublisherWorkers = 2,
            OverviewDbMaxPublisherWorkers = 4,
            ScaleUpPressureThreshold = 0.5,
            ScaleDownPressureThreshold = 0.1,
            ScaleUpConsecutiveIntervals = 1,
            ScaleDownConsecutiveIntervals = 1,
            ScaleIntervalSeconds = 3600,
        };

        using var cts = new CancellationTokenSource();
        var pool = new OverviewDbPublisherPool(
            work,
            new RecordingOverviewDbHandoffPublisher(),
            options,
            NullLogger.Instance,
            new AutoCompleteOverviewDbMembershipSink());
        var run = pool.RunAsync(cts.Token);

        Assert.Equal(1, pool.WorkerCount);
        pool.ApplyScaleDecisionForTests(new IngestionPressureSnapshot(1, 1, 1, 1, 1), cts.Token);
        Assert.Equal(1, pool.WorkerCount);

        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task PublisherPool_DrainsPendingJournalOnComplete_BeforeExit()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        using var journal = OverviewPublisherJournal.Open(journalDir);
        journal.Append(CanonicalArticleText.CreateQueued("<a@test>", InboundArticleProducer.TakeThis).Record);
        journal.Append(CanonicalArticleText.CreateQueued("<b@test>", InboundArticleProducer.TakeThis).Record);
        var work = new OverviewDbWorkQueue(memoryLimitBytes: 1024 * 1024);
        var sink = new AutoCompleteOverviewDbMembershipSink();
        var options = new ArticleIngestionOptions
        {
            OverviewDbMinPublisherWorkers = 1,
            OverviewDbMaxPublisherWorkers = 1,
            ScaleIntervalSeconds = 3600,
            OverviewDbPublisherShutdownSeconds = 5,
        };

        using var cts = new CancellationTokenSource();
        var pool = new OverviewDbPublisherPool(
            work,
            new RecordingOverviewDbHandoffPublisher(),
            options,
            NullLogger.Instance,
            sink,
            journal: journal);
        var run = pool.RunAsync(cts.Token);

        work.Complete();
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Empty(journal.GetPending());
        Assert.True(sink.PublishCount >= 2);
    }

    [Fact]
    public async Task PublisherPool_IncompleteMembership_DoesNotCompleteLogicalArticle()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        using var journal = OverviewPublisherJournal.Open(journalDir);
        journal.Append(CanonicalArticleText.CreateQueued("<fail@test>", InboundArticleProducer.TakeThis, newsgroups: "alt.test,rec.test").Record);
        var work = new OverviewDbWorkQueue(memoryLimitBytes: 1024 * 1024);
        var sink = new AutoCompleteOverviewDbMembershipSink { FailGroup = "rec.test" };
        var logger = new CollectingLogger();
        var options = new ArticleIngestionOptions
        {
            OverviewDbMinPublisherWorkers = 1,
            OverviewDbMaxPublisherWorkers = 1,
            ScaleIntervalSeconds = 3600,
            OverviewDbPublisherShutdownSeconds = 1,
        };

        using var cts = new CancellationTokenSource();
        var pool = new OverviewDbPublisherPool(
            work,
            new RecordingOverviewDbHandoffPublisher(),
            options,
            logger,
            sink,
            journal: journal);
        var run = pool.RunAsync(cts.Token);

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (sink.PublishCount < 2)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        Assert.Single(journal.GetPending());
        work.Complete();
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Single(journal.GetPending());
    }

    private sealed class CollectingLogger : ILogger
    {
        private readonly object _gate = new();

        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            lock (_gate)
            {
                Messages.Add(formatter(state, exception));
            }
        }
    }
}
