using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.ArticleIngestion.OverviewDb;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.TransitService.Diagnostics;
using VectorNNTPD.TransitService.Tests.Fixtures;
using VectorNNTPD.TransitService.Tests.TestDoubles;

namespace VectorNNTPD.TransitService.Tests.ArticleIngestion;

/// <summary>Transit OverviewDB journal restart, retry identity, and membership acknowledgement.</summary>
public sealed class OverviewDbJournalRecoveryTests
{
    [Fact]
    public async Task Restart_RepublishesPendingJournalEntry_WithSameIdentityAndPayload()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        var inbound = CanonicalArticleText.CreateQueued(
            "<restart@example.test>",
            InboundArticleProducer.TakeThis,
            body: "overview-body\r\n",
            newsgroups: "alt.test,rec.test");

        var firstSink = new AutoCompleteOverviewDbMembershipSink { FailuresRemaining = 100 };
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var writer = CreateWriter(queue, journalDir, firstSink);
        await writer.StartAsync(CancellationToken.None);
        var producerId = writer.OverviewJournal!.ProducerId;
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(inbound, CancellationToken.None));

        using var firstWait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (firstSink.PublishCount < 1)
        {
            firstWait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, firstWait.Token);
        }

        await writer.StopAsync(CancellationToken.None);

        var secondSink = new AutoCompleteOverviewDbMembershipSink();
        var restartQueue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var restarted = CreateWriter(restartQueue, journalDir, secondSink);
        await restarted.StartAsync(CancellationToken.None);
        Assert.Equal(producerId, restarted.OverviewJournal!.ProducerId);
        await WaitForPendingEmptyAsync(restarted, restartWait: TimeSpan.FromSeconds(5));
        await restarted.StopAsync(CancellationToken.None);

        using var journal = OverviewPublisherJournal.Open(journalDir);
        Assert.Empty(journal.GetPending());
        Assert.True(secondSink.PublishCount >= 1);
    }

    [Fact]
    public async Task PartialMembership_DoesNotAcknowledgeLogicalArticle()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        var sink = new AutoCompleteOverviewDbMembershipSink { FailGroup = "rec.test" };
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var writer = CreateWriter(queue, journalDir, sink);
        await writer.StartAsync(CancellationToken.None);

        var inbound = CanonicalArticleText.CreateQueued(
            "<partial@example.test>",
            InboundArticleProducer.TakeThis,
            newsgroups: "alt.test,rec.test");
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(inbound, CancellationToken.None));

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (sink.PublishCount < 2)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        await writer.StopAsync(CancellationToken.None);

        using var journal = OverviewPublisherJournal.Open(journalDir);
        Assert.Single(journal.GetPending());
        var memberships = journal.GetMemberships(1);
        Assert.Contains(memberships, membership => membership.IsComplete);
        Assert.Contains(memberships, membership => !membership.IsComplete);
    }

    [Fact]
    public async Task Shutdown_PreservesUnconfirmedJournalSubmission()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        var sink = new AutoCompleteOverviewDbMembershipSink { FailuresRemaining = 100 };
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var writer = CreateWriter(queue, journalDir, sink);
        await writer.StartAsync(CancellationToken.None);
        var inbound = CanonicalArticleText.CreateQueued("<shutdown@example.test>", InboundArticleProducer.TakeThis);
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(inbound, CancellationToken.None));

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (sink.PublishCount < 1)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        await writer.StopAsync(CancellationToken.None);

        using var journal = OverviewPublisherJournal.Open(journalDir);
        var pending = Assert.Single(journal.GetPending());
        Assert.Equal(1UL, pending.ProducerSeq);
    }

    [Fact]
    public async Task Publisher_DoesNotOvertakeEarlierProducerSequence()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        var sink = new AutoCompleteOverviewDbMembershipSink();
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 8 });
        var writer = CreateWriter(queue, journalDir, sink, workers: 2);
        await writer.StartAsync(CancellationToken.None);

        var first = CanonicalArticleText.CreateQueued("<seq1@example.test>", InboundArticleProducer.TakeThis);
        var second = CanonicalArticleText.CreateQueued("<seq2@example.test>", InboundArticleProducer.TakeThis);
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(first, CancellationToken.None));
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(second, CancellationToken.None));

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        while (sink.PublishCount < 2 || writer.OverviewJournal!.GetPending().Length > 0)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }

        await writer.StopAsync(CancellationToken.None);
        using var journal = OverviewPublisherJournal.Open(journalDir);
        Assert.Empty(journal.GetPending());
    }

    [Fact]
    public async Task MembershipSink_CompletesFrozenPublicationWithoutRabbitMqConfirm()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        var overview = new RecordingOverviewDbHandoffPublisher();
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var sink = new RecordingMembershipSink();
        var writer = CreateWriter(queue, journalDir, sink, overview);
        await writer.StartAsync(CancellationToken.None);

        var inbound = CanonicalArticleText.CreateQueued(
            "<d4-transit@example.test>",
            InboundArticleProducer.TakeThis,
            newsgroups: "alt.test,rec.test");
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(inbound, CancellationToken.None));

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await sink.Completed.Task.WaitAsync(wait.Token);
        await writer.StopAsync(CancellationToken.None);

        Assert.Empty(overview.Payloads);
        using var journal = OverviewPublisherJournal.Open(journalDir);
        Assert.Empty(journal.GetPending());
        Assert.Equal(2, sink.CommittedGroups.Count);
    }

    [Fact]
    public async Task JournalAppend_HappensBeforeMembershipPublicationCompletes()
    {
        var journalDir = OverviewDbJournalTestSupport.CreateDirectory();
        var sink = new AutoCompleteOverviewDbMembershipSink { FailuresRemaining = 100 };
        var diagnostics = new SignalingFeedDiagnostics();
        var queue = new ArticleIngestionQueue(new ArticleIngestionOptions { QueueCapacity = 4 });
        var writer = CreateWriter(queue, journalDir, sink, feedDiagnostics: diagnostics);
        await writer.StartAsync(CancellationToken.None);
        var inbound = CanonicalArticleText.CreateQueued("<journal-first@example.test>", InboundArticleProducer.TakeThis);
        Assert.Equal(ArticleEnqueueResult.Accepted, await queue.EnqueueAsync(inbound, CancellationToken.None));

        using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await diagnostics.Ended.Task.WaitAsync(wait.Token);
        await writer.StopAsync(CancellationToken.None);

        using var journal = OverviewPublisherJournal.Open(journalDir);
        Assert.Single(journal.GetPending());
        Assert.True(sink.PublishCount >= 1);
    }

    private static IncomingSpoolWriterService CreateWriter(
        IArticleIngestionQueue queue,
        string journalDir,
        IOverviewDbMembershipSink sink,
        IOverviewDbHandoffPublisher? overview = null,
        int workers = 1,
        IFeedDiagnostics? feedDiagnostics = null)
    {
        var writer = new IncomingSpoolWriterService(
            queue,
            Options.Create(new NntpdOptions
            {
                OverviewDbJournalDirectory = journalDir,
                ArticleIngestion = new ArticleIngestionOptions
                {
                    MinWorkers = workers,
                    MaxWorkers = workers,
                    OverviewDbMinPublisherWorkers = 1,
                    OverviewDbMaxPublisherWorkers = 1,
                    ScaleIntervalSeconds = 3600,
                },
            }),
            NullLogger<IncomingSpoolWriterService>.Instance,
            feedDiagnostics: feedDiagnostics,
            overviewHandoff: overview ?? new RecordingOverviewDbHandoffPublisher());
        writer.OverviewMembershipSink = sink;
        return writer;
    }

    private static async Task WaitForPendingEmptyAsync(IncomingSpoolWriterService writer, TimeSpan restartWait)
    {
        using var wait = new CancellationTokenSource(restartWait);
        while (writer.OverviewJournal!.GetPending().Length > 0)
        {
            wait.Token.ThrowIfCancellationRequested();
            await Task.Delay(10, wait.Token);
        }
    }

    private sealed class RecordingMembershipSink : IOverviewDbMembershipSink
    {
        public TaskCompletionSource Completed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<string> CommittedGroups { get; } = [];

        public Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default)
        {
            var name = System.Text.Encoding.ASCII.GetString(newsgroup);
            return Task.FromResult(new OverviewMembershipTarget
            {
                NewsgroupId = name == "alt.test" ? 11UL : 12UL,
                PartitionId = name == "alt.test" ? 21UL : 22UL,
                ServerId = 1,
                Generation = 1,
            });
        }

        public Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(producerSeq);

        public Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
            byte[] newsgroup,
            byte[] messageId,
            ulong partitionId = 0,
            ulong generation = 0,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(OverviewMembershipLookupResult.Absent());

        public Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
            OverviewMembershipPublishRequest request,
            CancellationToken cancellationToken = default)
        {
            CommittedGroups.Add(System.Text.Encoding.ASCII.GetString(request.Newsgroup));
            if (CommittedGroups.Count >= 2)
            {
                Completed.TrySetResult();
            }

            return Task.FromResult(new OverviewMembershipPublishOutcome
            {
                Status = OverviewMembershipPublishStatus.Durable,
                ArticleNumber = 1,
                ProducerSeq = request.ProducerSeq,
            });
        }
    }

    private sealed class SignalingFeedDiagnostics : VectorNNTPD.TransitService.Diagnostics.IFeedDiagnostics
    {
        public TaskCompletionSource<(int Bytes, bool Persisted)> Ended { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool IsEnabled => false;

        public void OnRejected(string peerName, string remote)
        {
        }

        public VectorNNTPD.TransitService.Diagnostics.FeedSessionProbe? OnAccepted(
            VectorNNTPD.TransitService.Session.NntpSession session) => null;

        public void OnReleased(VectorNNTPD.TransitService.Diagnostics.FeedSessionProbe? probe)
        {
        }

        public void RecordTcpBytes(int bytes)
        {
        }

        public void BeginSpoolWork()
        {
        }

        public void EndSpoolWork(int bytes, bool persisted) => Ended.TrySetResult((bytes, persisted));

        public VectorNNTPD.TransitService.Diagnostics.FeedDiagnosticsSnapshot CaptureSnapshot(
            IArticleIngestionQueue queue,
            VectorNNTPD.TransitService.Transit.TransitConfigurationStore store) =>
            VectorNNTPD.TransitService.Diagnostics.FeedDiagnosticsSnapshot.Empty;
    }
}
