using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.ReaderService.Configuration;
using VectorNNTPD.ReaderService.Tests.Fixtures;
using VectorNNTPD.ReaderService.Tests.Transport.Vatp;
using VectorNNTPD.ReaderService.Transport.BackFillerNntp;

namespace VectorNNTPD.ReaderService.Tests.Transport.BackFillerNntp;

/// <summary>
/// BackFiller TLS NNTP cache client and connection pool: protocol classification, wire round trip, reuse,
/// retirement, limits, idle expiry, and shutdown.
/// </summary>
public sealed class BackFillerNntpArticleClientTests
{
    private const string Host = "backfiller01.usenet.ninja";
    private const string OtherHost = "backfiller02.usenet.ninja";
    private const int Port = 1190;
    private const string MessageId = "<cache-article@example.test>";
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(int.MaxValue)]
    [InlineData(5)]
    [InlineData(1)]
    public async Task Fetch_RoundTripsListenerWireImage(int writeChunkSize)
    {
        var prepared = PrepareArticle(MessageId, "hello\r\n.\r\n.dot\r\n..two\r\nend\r\n");
        Assert.Contains("\r\n..\r\n..dot\r\n...two\r\n", Encoding.ASCII.GetString(prepared.ArtData.Span), StringComparison.Ordinal);
        await using var listener = new ScriptedCacheListener { WriteChunkSize = writeChunkSize };
        listener.Register(prepared);
        await using var harness = new Harness(listener);

        var result = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Success, result.Kind);
        Assert.Equal(ArticleParseStatus.CanonicalV1, result.Record.ParseStatus);
        Assert.Equal(prepared.ArtId, result.Record.ArtId);
        Assert.True(result.Record.ArtData.Span.SequenceEqual(prepared.ArtData.Span));
        Assert.Equal("ARTICLE " + MessageId, Assert.Single(listener.Commands).Line);
        Assert.Equal((1, 1, 0, 0), harness.Manager.GetEndpointCounts(Host, Port));
    }

    [Fact]
    public async Task Fetch_430_IsNotFound_AndConnectionIsReused()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        await using var harness = new Harness(listener);

        var missing = await harness.FetchAsync("<missing@example.test>").WaitAsync(Timeout);
        var found = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.NotFound, missing.Kind);
        Assert.Equal(BackFillerNntpFetchKind.Success, found.Kind);
        Assert.Equal(1, listener.ConnectionCount);
        Assert.All(listener.Commands, command => Assert.Equal(1, command.Connection));
    }

    [Theory]
    [InlineData("403 Article not available\r\n")]
    [InlineData("500 What?\r\n")]
    public async Task Fetch_SingleLineFailure_IsTemporary_AndConnectionIsReused(string status)
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var first = true;
        listener.OnArticle = exchange =>
        {
            if (first)
            {
                first = false;
                return exchange.WriteAsync(status);
            }

            return exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener);

        var failed = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        var served = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, failed.Kind);
        Assert.Contains(status[..3], failed.Detail, StringComparison.Ordinal);
        Assert.Equal(BackFillerNntpFetchKind.Success, served.Kind);
        Assert.Equal(1, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_IdentityMismatch_IsNotFound()
    {
        var other = PrepareArticle("<other@example.test>");
        await using var listener = new ScriptedCacheListener();
        listener.OnArticle = exchange => exchange.ServeAsync(other);
        await using var harness = new Harness(listener);

        var result = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.NotFound, result.Kind);
        Assert.Equal(1, harness.Manager.GetSnapshot().Idle);
    }

    [Theory]
    [InlineData("junk\r\n")]
    [InlineData("100 informational\r\n")]
    [InlineData("2205 not a status\r\n")]
    public async Task Fetch_InvalidStatus_IsTemporary_AndRetiresConnection(string status)
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        listener.OnArticle = exchange => exchange.Connection == 1
            ? exchange.WriteAsync(status)
            : exchange.ServeRegisteredAsync();
        await using var harness = new Harness(listener);

        var failed = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Temporary, failed.Kind);
        Assert.Equal(0, harness.Manager.GetSnapshot().Connections);

        var served = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Success, served.Kind);
        Assert.Equal(2, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_EofMidBody_IsTemporary_AndRetiresConnection()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.OnArticle = async exchange =>
        {
            var wire = ScriptedCacheListener.ListenerWireImage(prepared);
            await exchange.WriteAsync("220 0 " + exchange.MessageId + " article follows\r\n");
            await exchange.WriteAsync(wire.AsMemory(0, wire.Length / 2));
            exchange.Close();
        };
        await using var harness = new Harness(listener);

        var result = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, result.Kind);
        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(0, snapshot.Connections);
        Assert.Equal(1, snapshot.RetiredTotal);
        Assert.Equal(1, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_TrailingBytesAfterResponse_ServesArticle_ButRetiresConnection()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        listener.OnArticle = exchange => exchange.Connection == 1
            ? exchange.ServeAsync(prepared, trailing: "430 unsolicited\r\n")
            : exchange.ServeRegisteredAsync();
        await using var harness = new Harness(listener);

        var first = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Success, first.Kind);
        Assert.Equal(0, harness.Manager.GetSnapshot().Connections);

        var second = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Success, second.Kind);
        Assert.Equal(2, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_CancelledMidBody_ReturnsCancelled_AndRetiresConnection()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var bodyStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            if (exchange.Connection != 1)
            {
                await exchange.ServeRegisteredAsync();
                return;
            }

            var wire = ScriptedCacheListener.ListenerWireImage(prepared);
            await exchange.WriteAsync("220 0 " + exchange.MessageId + " article follows\r\n");
            await exchange.WriteAsync(wire.AsMemory(0, wire.Length / 2));
            bodyStarted.TrySetResult();
            await exchange.HoldAsync();
        };
        await using var harness = new Harness(listener);
        using var cts = new CancellationTokenSource();

        var fetch = harness.FetchAsync(MessageId, cts.Token);
        await bodyStarted.Task.WaitAsync(Timeout);
        await cts.CancelAsync();
        var result = await fetch.WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Cancelled, result.Kind);
        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(0, snapshot.Connections);
        Assert.Equal(0, snapshot.Idle);
        Assert.Equal(0, snapshot.Admitted);
        Assert.Equal(1, snapshot.RetiredTotal);

        var next = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Success, next.Kind);
        Assert.Equal(2, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_Sequential_ReusesOneConnection()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        await using var harness = new Harness(listener);

        for (var i = 0; i < 5; i++)
        {
            Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        }

        Assert.Equal(1, listener.ConnectionCount);
        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(1, snapshot.EstablishedTotal);
        Assert.Equal(4, snapshot.ReusedTotal);
        Assert.Equal(0, snapshot.RetiredTotal);
    }

    [Fact]
    public async Task Fetch_StaleIdleConnection_RetriesOnceOnNewConnection()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var commandsOnFirst = 0;
        listener.OnArticle = exchange =>
        {
            if (exchange.Connection == 1 && ++commandsOnFirst == 2)
            {
                exchange.Close();
                return Task.CompletedTask;
            }

            return exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener);

        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        var retried = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Success, retried.Kind);
        Assert.Equal(2, listener.ConnectionCount);
        Assert.Equal(1, harness.Manager.GetSnapshot().RetiredTotal);
    }

    [Fact]
    public async Task Fetch_StaleRetryAlsoFails_DoesNotRetryAgain()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var served = 0;
        listener.OnArticle = exchange =>
        {
            if (Interlocked.Increment(ref served) == 1)
            {
                return exchange.ServeRegisteredAsync();
            }

            exchange.Close();
            return Task.CompletedTask;
        };
        await using var harness = new Harness(listener);

        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        var failed = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, failed.Kind);
        Assert.Equal(2, listener.ConnectionCount);
        Assert.Equal(3, listener.ArticleCommandCount);
    }

    [Fact]
    public async Task Fetch_ConcurrentBeyondEndpointLimit_WaitsAndReusesConnections()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 2, maxPending: 8));

        var fetches = Enumerable.Range(0, 4).Select(_ => harness.FetchAsync(MessageId)).ToArray();
        await listener.WhenArticleCommandsAsync(2).WaitAsync(Timeout);

        var counts = harness.Manager.GetEndpointCounts(Host, Port);
        Assert.Equal(2, counts.Connections);
        Assert.Equal(4, counts.Pending);
        Assert.Equal(2, listener.ConnectionCount);

        release.TrySetResult();
        var results = await Task.WhenAll(fetches).WaitAsync(Timeout);

        Assert.All(results, result => Assert.Equal(BackFillerNntpFetchKind.Success, result.Kind));
        Assert.Equal(2, listener.ConnectionCount);
        Assert.Equal(4, listener.ArticleCommandCount);
        Assert.Equal((2, 2, 0, 0), harness.Manager.GetEndpointCounts(Host, Port));
    }

    [Fact]
    public async Task Fetch_AdmittedWaiter_SurvivesPastConnectTimeout_ThenSucceedsOnRelease()
    {
        // After Found, hand-off wait must not be capped by ConnectTimeout; only the caller token bounds it.
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(
            listener,
            Options(maxPerEndpoint: 1, maxPending: 4, connectTimeoutSeconds: 1));

        var first = harness.FetchAsync(MessageId);
        await listener.WhenArticleCommandsAsync(1).WaitAsync(Timeout);
        var waiting = harness.FetchAsync(MessageId);
        await Task.Delay(TimeSpan.FromMilliseconds(1500));
        Assert.False(waiting.IsCompleted);

        release.TrySetResult();
        Assert.Equal(BackFillerNntpFetchKind.Success, (await first.WaitAsync(Timeout)).Kind);
        Assert.Equal(BackFillerNntpFetchKind.Success, (await waiting.WaitAsync(Timeout)).Kind);
        Assert.Equal((1, 1, 0, 0), harness.Manager.GetEndpointCounts(Host, Port));
    }

    [Fact]
    public async Task Fetch_AdmittedWaiter_CallerCancel_ReleasesWaiterWithoutLeak()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 1, maxPending: 4, connectTimeoutSeconds: 1));
        using var cts = new CancellationTokenSource();

        var first = harness.FetchAsync(MessageId);
        await listener.WhenArticleCommandsAsync(1).WaitAsync(Timeout);
        var waiting = harness.FetchAsync(MessageId, cts.Token);
        await cts.CancelAsync();

        Assert.Equal(BackFillerNntpFetchKind.Cancelled, (await waiting.WaitAsync(Timeout)).Kind);
        Assert.Equal(0, harness.Manager.GetEndpointCounts(Host, Port).Waiters);

        release.TrySetResult();
        Assert.Equal(BackFillerNntpFetchKind.Success, (await first.WaitAsync(Timeout)).Kind);
        Assert.Equal((1, 1, 0, 0), harness.Manager.GetEndpointCounts(Host, Port));
    }

    [Fact]
    public async Task Fetch_BeyondPendingLimit_FailsWithoutWaiting()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 1, maxPending: 2));

        var inFlight = harness.FetchAsync(MessageId);
        var waiting = harness.FetchAsync(MessageId);
        await listener.WhenArticleCommandsAsync(1).WaitAsync(Timeout);
        var rejected = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, rejected.Kind);
        Assert.Contains("pending", rejected.Detail, StringComparison.Ordinal);
        Assert.False(inFlight.IsCompleted);
        Assert.False(waiting.IsCompleted);

        release.TrySetResult();
        Assert.Equal(BackFillerNntpFetchKind.Success, (await inFlight.WaitAsync(Timeout)).Kind);
        Assert.Equal(BackFillerNntpFetchKind.Success, (await waiting.WaitAsync(Timeout)).Kind);
        Assert.Equal(1, listener.ConnectionCount);
        Assert.Equal(1, harness.Manager.GetSnapshot().SaturatedTotal);
    }

    [Fact]
    public async Task Fetch_CancelledWhileWaiting_ReturnsCancelled_AndLeavesNoWaiter()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 1, maxPending: 4));
        using var cts = new CancellationTokenSource();

        var inFlight = harness.FetchAsync(MessageId);
        var waiting = harness.FetchAsync(MessageId, cts.Token);
        await listener.WhenArticleCommandsAsync(1).WaitAsync(Timeout);
        await cts.CancelAsync();

        Assert.Equal(BackFillerNntpFetchKind.Cancelled, (await waiting.WaitAsync(Timeout)).Kind);
        var counts = harness.Manager.GetEndpointCounts(Host, Port);
        Assert.Equal(1, counts.Pending);
        Assert.Equal(0, counts.Waiters);

        release.TrySetResult();
        Assert.Equal(BackFillerNntpFetchKind.Success, (await inFlight.WaitAsync(Timeout)).Kind);
        Assert.Equal(1, listener.ArticleCommandCount);
    }

    [Fact]
    public async Task Fetch_ProcessLimit_EvictsIdleConnectionOfAnotherEndpoint()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 1, maxPerProcess: 1, maxPending: 4));

        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        var other = await harness.FetchAsync(MessageId, host: OtherHost).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Success, other.Kind);
        Assert.Equal(2, listener.ConnectionCount);
        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(1, snapshot.Connections);
        Assert.Equal(1, snapshot.RetiredTotal);
        Assert.Equal(0, harness.Manager.GetEndpointCounts(Host, Port).Connections);
        Assert.Equal(1, harness.Manager.GetEndpointCounts(OtherHost, Port).Idle);
    }

    [Fact]
    public async Task Fetch_ProcessLimitWithoutIdle_FailsWithoutWaiting()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 1, maxPerProcess: 1, maxPending: 4));

        var inFlight = harness.FetchAsync(MessageId);
        await listener.WhenArticleCommandsAsync(1).WaitAsync(Timeout);
        var rejected = await harness.FetchAsync(MessageId, host: OtherHost).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, rejected.Kind);
        Assert.Contains("process connection limit", rejected.Detail, StringComparison.Ordinal);
        release.TrySetResult();
        Assert.Equal(BackFillerNntpFetchKind.Success, (await inFlight.WaitAsync(Timeout)).Kind);
        Assert.Equal(1, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_MultipleEndpoints_UseSeparateConnections()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.OnArticle = async exchange =>
        {
            await release.Task.WaitAsync(exchange.Stopping);
            await exchange.ServeRegisteredAsync();
        };
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 1, maxPending: 4));

        var first = harness.FetchAsync(MessageId);
        var second = harness.FetchAsync(MessageId, host: OtherHost);
        await listener.WhenArticleCommandsAsync(2).WaitAsync(Timeout);
        release.TrySetResult();

        Assert.Equal(BackFillerNntpFetchKind.Success, (await first.WaitAsync(Timeout)).Kind);
        Assert.Equal(BackFillerNntpFetchKind.Success, (await second.WaitAsync(Timeout)).Kind);
        Assert.Equal(2, listener.ConnectionCount);
        var hosts = listener.Commands.Select(static c => (c.Connection, c.Host)).Distinct().ToArray();
        Assert.Equal(2, hosts.Length);
        Assert.Contains(hosts, static h => h.Host == Host);
        Assert.Contains(hosts, static h => h.Host == OtherHost);
        Assert.Equal(1, harness.Manager.GetEndpointCounts(Host, Port).Idle);
        Assert.Equal(1, harness.Manager.GetEndpointCounts(OtherHost, Port).Idle);
    }

    [Fact]
    public async Task IdleConnection_PastIdleTimeout_IsNotReused()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var time = new FakeTimeProvider();
        await using var harness = new Harness(listener, Options(idleTimeoutSeconds: 45), time);

        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        time.Advance(TimeSpan.FromSeconds(44));
        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        Assert.Equal(1, listener.ConnectionCount);

        time.Advance(TimeSpan.FromSeconds(45));
        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);

        Assert.Equal(2, listener.ConnectionCount);
        Assert.Equal(1, harness.Manager.GetSnapshot().RetiredTotal);
    }

    [Fact]
    public async Task SweepIdle_ClosesExpiredConnections_AndForgetsEndpoint()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        var time = new FakeTimeProvider();
        await using var harness = new Harness(listener, Options(idleTimeoutSeconds: 45), time);

        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId).WaitAsync(Timeout)).Kind);
        await harness.Manager.SweepIdleAsync();
        Assert.Equal(1, harness.Manager.GetSnapshot().Idle);

        time.Advance(TimeSpan.FromSeconds(45));
        await harness.Manager.SweepIdleAsync();

        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(0, snapshot.Idle);
        Assert.Equal(0, snapshot.Connections);
        Assert.Equal(1, snapshot.RetiredTotal);
        await harness.Manager.SweepIdleAsync();
        Assert.Equal(default, harness.Manager.GetEndpointCounts(Host, Port));
    }

    [Fact]
    public async Task Stop_CancelsInFlight_ClosesIdle_AndRejectsNewFetches()
    {
        var prepared = PrepareArticle(MessageId);
        await using var listener = new ScriptedCacheListener();
        listener.Register(prepared);
        listener.OnArticle = exchange => exchange.Connection == 1
            ? exchange.ServeRegisteredAsync()
            : exchange.HoldAsync();
        await using var harness = new Harness(listener, Options(maxPerEndpoint: 2, maxPending: 4));
        await harness.Manager.StartAsync(CancellationToken.None);

        Assert.Equal(BackFillerNntpFetchKind.Success, (await harness.FetchAsync(MessageId, host: OtherHost).WaitAsync(Timeout)).Kind);
        var held = harness.FetchAsync(MessageId);
        await listener.WhenArticleCommandsAsync(2).WaitAsync(Timeout);

        await harness.Manager.StopAsync(CancellationToken.None).WaitAsync(Timeout);

        var heldResult = await held.WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Temporary, heldResult.Kind);
        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(0, snapshot.Connections);
        Assert.Equal(0, snapshot.Idle);
        Assert.Equal(0, snapshot.Admitted);
        Assert.Equal(2, snapshot.RetiredTotal);
        Assert.NotNull(harness.Manager.Execution);
        Assert.True(harness.Manager.Execution!.IsCompletedSuccessfully);

        var rejected = await harness.FetchAsync(MessageId).WaitAsync(Timeout);
        Assert.Equal(BackFillerNntpFetchKind.Temporary, rejected.Kind);
        Assert.Equal(2, listener.ConnectionCount);
    }

    [Fact]
    public async Task Greeting_NotReady_IsTemporary()
    {
        await using var listener = new ScriptedCacheListener { Greeting = "400 Service temporarily unavailable\r\n"u8.ToArray() };
        await using var harness = new Harness(listener);

        var result = await harness.FetchAsync(MessageId).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, result.Kind);
        Assert.Contains("400", result.Detail, StringComparison.Ordinal);
        var snapshot = harness.Manager.GetSnapshot();
        Assert.Equal(1, snapshot.EstablishFailuresTotal);
        Assert.Equal(0, snapshot.Connections);
        Assert.Equal(0, listener.ArticleCommandCount);
    }

    [Theory]
    [InlineData("Backfiller01.usenet.ninja", Port, MessageId)]
    [InlineData(Host, 0, MessageId)]
    [InlineData(Host, Port, "no-brackets")]
    public async Task Fetch_InvalidRequest_IsTemporary_WithoutConnecting(string host, int port, string messageId)
    {
        await using var listener = new ScriptedCacheListener();
        await using var harness = new Harness(listener);

        var result = await harness.FetchAsync(messageId, host: host, port: port).WaitAsync(Timeout);

        Assert.Equal(BackFillerNntpFetchKind.Temporary, result.Kind);
        Assert.Equal(0, listener.ConnectionCount);
    }

    [Fact]
    public async Task Fetch_OverTlsLoopback_ReusesOneConnection()
    {
        var prepared = PrepareArticle(MessageId, "tls body\r\n.leading\r\n");
        using var certificate = VatpTestCertificates.CreateServerCertificate("backfiller.test");
        using var tcp = new TcpListener(IPAddress.Loopback, 0);
        tcp.Start();
        var port = ((IPEndPoint)tcp.LocalEndpoint).Port;
        using var stop = new CancellationTokenSource();
        var server = ServeTlsAsync(tcp, certificate, prepared, stop.Token);

        await using (var manager = new BackFillerNntpConnectionManager(
            NullLogger<BackFillerNntpConnectionManager>.Instance,
            Options(),
            TimeProvider.System)
        {
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
            TestTcpConnectHost = "127.0.0.1",
        })
        {
            var client = new BackFillerNntpArticleClient(manager, NullLogger<BackFillerNntpArticleClient>.Instance);
            var parser = new NntpArticleParser("nntpd.test");
            var midBytes = Encoding.ASCII.GetBytes(MessageId);

            var missing = await client.FetchArticleAsync(
                "backfiller.test",
                port,
                "<missing@example.test>"u8.ToArray(),
                ArticleId.FromMessageId("<missing@example.test>"u8),
                parser,
                CancellationToken.None).WaitAsync(Timeout);
            var found = await client.FetchArticleAsync(
                "backfiller.test",
                port,
                midBytes,
                prepared.ArtId,
                parser,
                CancellationToken.None).WaitAsync(Timeout);

            Assert.Equal(BackFillerNntpFetchKind.NotFound, missing.Kind);
            Assert.Equal(BackFillerNntpFetchKind.Success, found.Kind);
            Assert.True(found.Record.ArtData.Span.SequenceEqual(prepared.ArtData.Span));
            Assert.Equal(1, manager.GetSnapshot().EstablishedTotal);
            Assert.Equal(1, manager.GetSnapshot().ReusedTotal);
        }

        Assert.Equal(1, await server.WaitAsync(Timeout));
        await stop.CancelAsync();
    }

    /// <summary>Accepts one TLS client, answers 430 for unknown ids and serves <paramref name="article"/>; returns sessions served.</summary>
    private static async Task<int> ServeTlsAsync(
        TcpListener tcp,
        System.Security.Cryptography.X509Certificates.X509Certificate2 certificate,
        ArticleRecord article,
        CancellationToken cancellationToken)
    {
        using var client = await tcp.AcceptTcpClientAsync(cancellationToken);
        await using var ssl = new SslStream(client.GetStream(), leaveInnerStreamOpen: false);
        await ssl.AuthenticateAsServerAsync(
            new SslServerAuthenticationOptions
            {
                ServerCertificate = certificate,
                EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
            },
            cancellationToken);
        await ssl.WriteAsync(ScriptedCacheListener.ReadyGreeting, cancellationToken);
        var expected = "ARTICLE " + Encoding.ASCII.GetString(article.MessageId);
        var pending = new List<byte>();
        var buffer = new byte[1024];
        while (true)
        {
            var newline = pending.IndexOf((byte)'\n');
            if (newline < 0)
            {
                var read = await ssl.ReadAsync(buffer, cancellationToken);
                if (read == 0)
                {
                    return 1;
                }

                pending.AddRange(buffer.AsSpan(0, read));
                continue;
            }

            var line = Encoding.ASCII.GetString(pending.GetRange(0, newline).ToArray()).TrimEnd('\r');
            pending.RemoveRange(0, newline + 1);
            byte[] response = line == expected
                ? [
                    .. Encoding.ASCII.GetBytes("220 0 " + line["ARTICLE ".Length..] + " article follows\r\n"),
                    .. ScriptedCacheListener.ListenerWireImage(article),
                    .. ".\r\n"u8,
                ]
                : "430 No Such Article Found\r\n"u8.ToArray();
            await ssl.WriteAsync(response, cancellationToken);
        }
    }

    private static BackFillerNntpOptions Options(
        int maxPerEndpoint = BackFillerNntpOptions.DefaultMaxConnectionsPerEndpoint,
        int maxPerProcess = BackFillerNntpOptions.DefaultMaxConnectionsPerProcess,
        int maxPending = BackFillerNntpOptions.DefaultMaxPendingPerEndpoint,
        int idleTimeoutSeconds = BackFillerNntpOptions.DefaultIdleTimeoutSeconds,
        int connectTimeoutSeconds = BackFillerNntpOptions.DefaultConnectTimeoutSeconds) =>
        new()
        {
            MaxConnectionsPerEndpoint = maxPerEndpoint,
            MaxConnectionsPerProcess = maxPerProcess,
            MaxPendingPerEndpoint = maxPending,
            IdleTimeoutSeconds = idleTimeoutSeconds,
            ConnectTimeoutSeconds = connectTimeoutSeconds,
        };

    private static ArticleRecord PrepareArticle(string messageId, string body = "body\r\n")
    {
        var created = ArticleRecordFactory.TryCreate(
            new NntpArticleParser("nntpd.test"),
            Encoding.ASCII.GetBytes(CanonicalArticleText.Destuffed(messageId, body)));
        Assert.True(created.IsAccepted, created.ParseFailure.ToString());
        return created.Record;
    }

    private sealed class Harness : IAsyncDisposable
    {
        private readonly NntpArticleParser _parser = new("nntpd.test");

        public Harness(ScriptedCacheListener listener, BackFillerNntpOptions? options = null, TimeProvider? time = null)
        {
            Manager = new BackFillerNntpConnectionManager(
                NullLogger<BackFillerNntpConnectionManager>.Instance,
                options ?? Options(),
                time ?? TimeProvider.System)
            {
                TestStreamFactory = listener.ConnectAsync,
            };
            Client = new BackFillerNntpArticleClient(Manager, NullLogger<BackFillerNntpArticleClient>.Instance);
        }

        public BackFillerNntpConnectionManager Manager { get; }

        public BackFillerNntpArticleClient Client { get; }

        public Task<BackFillerNntpFetchResult> FetchAsync(
            string messageId,
            CancellationToken cancellationToken = default,
            string host = Host,
            int port = Port)
        {
            var bytes = Encoding.ASCII.GetBytes(messageId);
            return Client.FetchArticleAsync(
                host,
                port,
                bytes,
                ArticleId.FromMessageId(bytes),
                _parser,
                cancellationToken);
        }

        public ValueTask DisposeAsync() => Manager.DisposeAsync();
    }
}
