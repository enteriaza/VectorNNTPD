using System.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.ArticleIngestion.OverviewDb;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.TransitService.Newsgroups;
using VectorNNTPD.TransitService.Tests.Fixtures;
using VectorNNTPD.TransitService.Tests.TestDoubles;

namespace VectorNNTPD.TransitService.Tests.ArticleIngestion;

/// <summary>
/// Demonstrates that article workers are not serialized behind OverviewDB
/// publisher-confirm latency after the durable journal handoff, and that the
/// publisher stage waits for each confirm before the next producer sequence.
/// </summary>
public sealed class IngestionThroughputCeilingTests
{
    private static readonly TimeSpan ConfirmLatency = TimeSpan.FromMilliseconds(18);

    [Fact]
    public async Task ArticlePersistPath_IsNotSerializedBehindPublisherConfirmLatency()
    {
        const int articleCount = 32;
        var queue = new ArticleIngestionQueue(
            new ArticleIngestionOptions { QueueCapacity = articleCount + 8 },
            transitQueueMemoryLimit: 64 * 1024 * 1024);
        var overview = new RecordingOverviewDbHandoffPublisher
        {
            ConfirmDelay = ConfirmLatency,
            OutstandingWindow = 100,
        };
        using var done = new CountdownEvent(articleCount);
        var paths = new CountingPathSurvey(done);

        var writer = new IncomingSpoolWriterService(
            queue,
            Options.Create(new NntpdOptions
            {
                ArticleIngestion = new ArticleIngestionOptions
                {
                    MinWorkers = 4,
                    MaxWorkers = 4,
                    OverviewDbMinPublisherWorkers = 1,
                    OverviewDbMaxPublisherWorkers = 1,
                    OverviewDbPublisherBatchSize = 100,
                    ScaleIntervalSeconds = 3600,
                },
                Transit = new TransitOptions { WantTrash = true, LogTrash = true },
                OverviewDbJournalDirectory = OverviewDbJournalTestSupport.CreateDirectory(),
            }),
            NullLogger<IncomingSpoolWriterService>.Instance,
            catalogue: new StaticNewsgroupCatalogue(
                NewsgroupSnapshot.Create(
                [
                    new NewsgroupDefinition("alt.test", string.Empty, 2, 1, NewsgroupPostingStatus.Allowed),
                ])),
            overviewHandoff: overview,
            pathSurvey: paths);

        writer.OverviewMembershipSink ??= new AutoCompleteOverviewDbMembershipSink();

        await writer.StartAsync(CancellationToken.None);
        for (var i = 0; i < articleCount; i++)
        {
            var inbound = CanonicalArticleText.CreateQueued(
                $"<throughput-decouple-{i}@example.test>",
                InboundArticleProducer.TakeThis,
                body: "throughput-body\r\n",
                newsgroups: "alt.test");
            Assert.Equal(
                ArticleEnqueueResult.Accepted,
                await queue.EnqueueAsync(inbound, CancellationToken.None));
        }

        var sw = Stopwatch.StartNew();
        Assert.True(done.Wait(TimeSpan.FromSeconds(5)), "Timed out waiting for Path survey.");
        sw.Stop();

        Assert.True(
            sw.Elapsed < TimeSpan.FromMilliseconds(articleCount * ConfirmLatency.TotalMilliseconds / 2),
            $"Article persist took {sw.Elapsed.TotalMilliseconds:F0} ms; expected well under serial confirm ceiling.");

        var sink = (AutoCompleteOverviewDbMembershipSink)writer.OverviewMembershipSink!;
        using var confirmWait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (writer.OverviewJournal!.GetPending().Length > 0 || sink.PublishCount < articleCount)
        {
            confirmWait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, confirmWait.Token);
        }

        queue.Complete();
        await writer.StopAsync(CancellationToken.None);
        Assert.Equal(articleCount, sink.PublishCount);
        Assert.Empty(overview.Payloads);
        Assert.Equal(articleCount, paths.WriteCalls);
    }

    [Fact]
    public async Task PublisherStage_WaitsForDurableMembership_BeforePublishingTheNextItem()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        using var journal = OverviewPublisherJournal.Open(journalDir);
        const int count = 8;
        for (var i = 0; i < count; i++)
        {
            journal.Append(CanonicalArticleText.CreateQueued($"<order-{i}@test>", InboundArticleProducer.TakeThis).Record);
        }

        var work = new OverviewDbWorkQueue(memoryLimitBytes: 16 * 1024 * 1024);
        var overview = new RecordingOverviewDbHandoffPublisher();
        var sink = new AutoCompleteOverviewDbMembershipSink();
        var options = new ArticleIngestionOptions
        {
            OverviewDbMinPublisherWorkers = 1,
            OverviewDbMaxPublisherWorkers = 1,
            OverviewDbPublisherBatchSize = 100,
            OverviewDbPublisherShutdownSeconds = 5,
            ScaleIntervalSeconds = 3600,
        };

        using var cts = new CancellationTokenSource();
        var pool = new OverviewDbPublisherPool(work, overview, options, NullLogger.Instance, sink, journal: journal);
        var run = pool.RunAsync(cts.Token);

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (journal.GetPending().Length > 0)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        Assert.Equal(count, sink.PublishCount);
        Assert.Empty(overview.Payloads);

        work.Complete();
        await cts.CancelAsync();
        await run.WaitAsync(TimeSpan.FromSeconds(5));
    }

    private sealed class CountingPathSurvey(CountdownEvent done) : IPathSurveyWriter
    {
        private int _writeCalls;

        public int WriteCalls => Volatile.Read(ref _writeCalls);

        public void Write(ReadOnlySpan<byte> canonicalPath)
        {
            Interlocked.Increment(ref _writeCalls);
            done.Signal();
        }

        public void Flush()
        {
        }
    }
}
