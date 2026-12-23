using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.Storage;
using VectorNNTPD.TransitService.Tests.Fixtures;
using VectorNNTPD.TransitService.Tests.TestDoubles;

namespace VectorNNTPD.TransitService.Tests.Storage;

public sealed class ArticlePlacementConnectionTests
{
    [Fact]
    public async Task Several_articles_reuse_one_connection()
    {
        await using var server = TakeThisServer.Start();
        await using var client = Client(maxOutstanding: 2);
        var target = Entry(server.Port);
        for (var i = 0; i < 3; i++)
        {
            var article = CanonicalArticleText.CreateQueued($"<reuse-{i}@example.test>", InboundArticleProducer.TakeThis);
            var result = await client.PlaceAsync(article.Record, target, CancellationToken.None);
            Assert.Equal(ArticlePlacementKind.Accepted, result.Kind);
        }

        Assert.Equal(1, client.ConnectCount);
        Assert.Equal(1, server.AcceptedConnections);
        Assert.Equal(3, server.Results);
    }

    [Fact]
    public async Task Two_targets_do_not_share_a_connection()
    {
        await using var left = TakeThisServer.Start();
        await using var right = TakeThisServer.Start();
        await using var client = Client(maxOutstanding: 1);
        var a = CanonicalArticleText.CreateQueued("<left@example.test>", InboundArticleProducer.TakeThis);
        var b = CanonicalArticleText.CreateQueued("<right@example.test>", InboundArticleProducer.TakeThis);
        Assert.Equal(ArticlePlacementKind.Accepted, (await client.PlaceAsync(a.Record, Entry(left.Port, "cache01.usenet.ninja"), CancellationToken.None)).Kind);
        Assert.Equal(ArticlePlacementKind.Accepted, (await client.PlaceAsync(b.Record, Entry(right.Port, "cache02.usenet.ninja"), CancellationToken.None)).Kind);
        Assert.Equal(2, client.ConnectCount);
        Assert.Equal(1, left.AcceptedConnections);
        Assert.Equal(1, right.AcceptedConnections);
    }

    [Fact]
    public async Task Fqdn_case_uses_one_connection()
    {
        await using var server = TakeThisServer.Start();
        await using var client = Client(maxOutstanding: 1);
        var lower = CanonicalArticleText.CreateQueued("<case-a@example.test>", InboundArticleProducer.TakeThis);
        var upper = CanonicalArticleText.CreateQueued("<case-b@example.test>", InboundArticleProducer.TakeThis);
        Assert.Equal(ArticlePlacementKind.Accepted, (await client.PlaceAsync(lower.Record, Entry(server.Port, "cache01.usenet.ninja"), CancellationToken.None)).Kind);
        Assert.Equal(ArticlePlacementKind.Accepted, (await client.PlaceAsync(upper.Record, Entry(server.Port, "Cache01.usenet.ninja"), CancellationToken.None)).Kind);
        Assert.Equal(1, client.ConnectCount);
        Assert.Equal(1, server.AcceptedConnections);
    }

    [Fact]
    public async Task Limit_one_does_not_overlap_transfers()
    {
        await using var server = TakeThisServer.Start(holdResult: true);
        await using var client = Client(maxOutstanding: 1);
        var target = Entry(server.Port);
        var first = CanonicalArticleText.CreateQueued("<seq-a@example.test>", InboundArticleProducer.TakeThis);
        var second = CanonicalArticleText.CreateQueued("<seq-b@example.test>", InboundArticleProducer.TakeThis);
        var firstTask = client.PlaceAsync(first.Record, target, CancellationToken.None).AsTask();
        await server.WaitForTransfersAsync(1);
        var secondTask = client.PlaceAsync(second.Record, target, CancellationToken.None).AsTask();
        await Task.Delay(50);
        Assert.Equal(1, server.PeakOutstanding);
        server.ReleaseResults();
        Assert.Equal(ArticlePlacementKind.Accepted, (await firstTask).Kind);
        Assert.Equal(ArticlePlacementKind.Accepted, (await secondTask).Kind);
        Assert.Equal(1, server.PeakOutstanding);
        Assert.Equal(1, client.ConnectCount);
    }

    [Fact]
    public async Task Two_pipelined_transfers_complete_with_ordered_status()
    {
        await using var server = TakeThisServer.Start(holdResult: true, rejectSecond: true);
        await using var client = Client(maxOutstanding: 2);
        var target = Entry(server.Port);
        var first = CanonicalArticleText.CreateQueued("<mux-a@example.test>", InboundArticleProducer.TakeThis);
        var second = CanonicalArticleText.CreateQueued("<mux-b@example.test>", InboundArticleProducer.TakeThis);
        var firstTask = client.PlaceAsync(first.Record, target, CancellationToken.None).AsTask();
        var secondTask = client.PlaceAsync(second.Record, target, CancellationToken.None).AsTask();
        await server.WaitForTransfersAsync(2);
        Assert.Equal(2, server.PeakOutstanding);
        server.ReleaseResults();
        var results = await Task.WhenAll(firstTask, secondTask);
        Assert.Contains(results, static result => result.Kind == ArticlePlacementKind.Accepted);
        Assert.Contains(results, static result => result.Kind == ArticlePlacementKind.RejectedInvalid);
        Assert.Equal(1, client.ConnectCount);
        Assert.Equal(0, server.ParseFailures);
    }

    [Fact]
    public async Task Dead_connection_is_replaced_once()
    {
        await using var server = TakeThisServer.Start(closeAfterAccepted: 1);
        await using var client = Client(maxOutstanding: 1);
        var target = Entry(server.Port);
        var first = CanonicalArticleText.CreateQueued("<replace-a@example.test>", InboundArticleProducer.TakeThis);
        Assert.Equal(ArticlePlacementKind.Accepted, (await client.PlaceAsync(first.Record, target, CancellationToken.None)).Kind);
        var replaced = ArticlePlacementKind.TransportFailure;
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline && replaced != ArticlePlacementKind.Accepted)
        {
            var article = CanonicalArticleText.CreateQueued($"<replace-{Guid.NewGuid():N}@example.test>", InboundArticleProducer.TakeThis);
            replaced = (await client.PlaceAsync(article.Record, target, CancellationToken.None)).Kind;
        }

        Assert.Equal(ArticlePlacementKind.Accepted, replaced);
        Assert.Equal(2, client.ConnectCount);
        Assert.Equal(2, server.AcceptedConnections);
    }

    [Fact]
    public async Task Closed_port_does_not_dial_again_during_backoff()
    {
        await using var client = new ArticlePlacementClient(
            NullLogger<ArticlePlacementClient>.Instance,
            new ArticlePlacementClientOptions(),
            maxOutstandingStores: 1)
        {
            TestTcpConnectHost = "127.0.0.1",
        };
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        var article = CanonicalArticleText.CreateQueued("<closed@example.test>", InboundArticleProducer.TakeThis);
        var target = Entry(port);
        var first = await client.PlaceAsync(article.Record, target, CancellationToken.None);
        Assert.Equal(ArticlePlacementKind.TransportFailure, first.Kind);
        Assert.StartsWith("SocketException:", first.Failure, StringComparison.Ordinal);
        var second = await client.PlaceAsync(article.Record, target, CancellationToken.None);
        Assert.Equal("backoff", second.Failure);
        Assert.Equal(1, client.DialAttempts);
    }

    [Fact]
    public async Task Drop_after_body_is_not_success()
    {
        await using var server = TakeThisServer.Start(dropAfterBody: true);
        await using var client = Client(maxOutstanding: 1);
        var article = CanonicalArticleText.CreateQueued("<ambiguous@example.test>", InboundArticleProducer.TakeThis);
        var result = await client.PlaceAsync(article.Record, Entry(server.Port), CancellationToken.None);
        Assert.Equal(ArticlePlacementKind.AcknowledgementNotObserved, result.Kind);
        Assert.False(result.Succeeded);
    }

    [Fact]
    public async Task Remote_rejection_is_not_success()
    {
        await using var server = TakeThisServer.Start(reject: true);
        await using var client = Client(maxOutstanding: 1);
        var article = CanonicalArticleText.CreateQueued("<reject@example.test>", InboundArticleProducer.TakeThis);
        var result = await client.PlaceAsync(article.Record, Entry(server.Port), CancellationToken.None);
        Assert.Equal(ArticlePlacementKind.RejectedInvalid, result.Kind);
        Assert.False(result.Succeeded);
    }

    [Fact]
    public async Task Cancel_while_waiting_for_a_slot_sends_nothing()
    {
        await using var server = TakeThisServer.Start(holdResult: true);
        await using var client = Client(maxOutstanding: 1);
        var target = Entry(server.Port);
        var held = CanonicalArticleText.CreateQueued("<held@example.test>", InboundArticleProducer.TakeThis);
        var heldTask = client.PlaceAsync(held.Record, target, CancellationToken.None).AsTask();
        await server.WaitForTransfersAsync(1);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        var queued = CanonicalArticleText.CreateQueued("<queued@example.test>", InboundArticleProducer.TakeThis);
        var result = await client.PlaceAsync(queued.Record, target, cts.Token);
        Assert.Equal(ArticlePlacementKind.Cancelled, result.Kind);
        Assert.Equal(1, server.Transfers);
        server.ReleaseResults();
        Assert.Equal(ArticlePlacementKind.Accepted, (await heldTask).Kind);
    }

    [Fact]
    public async Task Shutdown_cancels_an_outstanding_transfer_and_rejects_new_calls()
    {
        await using var server = TakeThisServer.Start(holdResult: true);
        await using var client = Client(maxOutstanding: 1);
        var article = CanonicalArticleText.CreateQueued("<stop@example.test>", InboundArticleProducer.TakeThis);
        var pending = client.PlaceAsync(article.Record, Entry(server.Port), CancellationToken.None).AsTask();
        await server.WaitForTransfersAsync(1);
        await client.DisposeAsync();
        var result = await pending;
        Assert.NotEqual(ArticlePlacementKind.Accepted, result.Kind);
        var later = await client.PlaceAsync(article.Record, Entry(server.Port), CancellationToken.None);
        Assert.Equal(ArticlePlacementKind.TransportFailure, later.Kind);
        Assert.Equal("shutdown", later.Failure);
    }

    [Fact]
    public async Task Message_ids_are_command_ordered()
    {
        await using var server = TakeThisServer.Start();
        await using var client = Client(maxOutstanding: 2);
        var target = Entry(server.Port);
        for (var i = 0; i < 3; i++)
        {
            var article = CanonicalArticleText.CreateQueued($"<id-{i}@example.test>", InboundArticleProducer.TakeThis);
            Assert.Equal(ArticlePlacementKind.Accepted, (await client.PlaceAsync(article.Record, target, CancellationToken.None)).Kind);
        }

        Assert.Equal(["<id-0@example.test>", "<id-1@example.test>", "<id-2@example.test>"], server.MessageIds);
        Assert.Equal(1, client.ConnectCount);
    }

    [Fact]
    public async Task Cancel_during_dial_does_not_open_a_second_connection()
    {
        await using var server = TakeThisServer.Start(handshakeDelay: TimeSpan.FromMilliseconds(400));
        await using var client = Client(maxOutstanding: 2);
        var target = Entry(server.Port);
        using var cts = new CancellationTokenSource();
        var firstArticle = CanonicalArticleText.CreateQueued("<dial-a@example.test>", InboundArticleProducer.TakeThis);
        var secondArticle = CanonicalArticleText.CreateQueued("<dial-b@example.test>", InboundArticleProducer.TakeThis);
        var first = client.PlaceAsync(firstArticle.Record, target, cts.Token).AsTask();
        var started = DateTime.UtcNow;
        while (client.DialAttempts < 1)
        {
            if (DateTime.UtcNow - started > TimeSpan.FromSeconds(2))
            {
                throw new TimeoutException("Dial did not start.");
            }

            await Task.Delay(5);
        }

        var second = client.PlaceAsync(secondArticle.Record, target, CancellationToken.None).AsTask();
        await cts.CancelAsync();
        var firstResult = await first;
        var secondResult = await second;
        Assert.Equal(ArticlePlacementKind.Cancelled, firstResult.Kind);
        Assert.Equal(ArticlePlacementKind.Accepted, secondResult.Kind);
        Assert.Equal(1, client.ConnectCount);
        Assert.Equal(1, server.AcceptedConnections);
    }

    [Fact]
    public async Task Two_pipelined_transfers_both_accept()
    {
        await using var server = TakeThisServer.Start(holdResult: true);
        await using var client = Client(maxOutstanding: 2);
        var target = Entry(server.Port);
        var first = CanonicalArticleText.CreateQueued("<win-a@example.test>", InboundArticleProducer.TakeThis, body: new string('a', 200) + "\r\n");
        var second = CanonicalArticleText.CreateQueued("<win-b@example.test>", InboundArticleProducer.TakeThis, body: new string('b', 200) + "\r\n");
        var firstTask = client.PlaceAsync(first.Record, target, CancellationToken.None).AsTask();
        var secondTask = client.PlaceAsync(second.Record, target, CancellationToken.None).AsTask();
        await server.WaitForTransfersAsync(2);
        Assert.Equal(2, server.PeakOutstanding);
        server.ReleaseResults();
        var results = await Task.WhenAll(firstTask, secondTask);
        Assert.All(results, static result => Assert.Equal(ArticlePlacementKind.Accepted, result.Kind));
        Assert.Equal(0, server.ParseFailures);
        Assert.Equal(1, client.ConnectCount);
    }

    [Fact]
    public async Task Connection_loss_after_body_is_ambiguous_for_every_outstanding_transfer()
    {
        await using var server = TakeThisServer.Start(holdResult: true);
        await using var client = Client(maxOutstanding: 2);
        var target = Entry(server.Port);
        var first = CanonicalArticleText.CreateQueued("<loss-a@example.test>", InboundArticleProducer.TakeThis);
        var second = CanonicalArticleText.CreateQueued("<loss-b@example.test>", InboundArticleProducer.TakeThis);
        var firstTask = client.PlaceAsync(first.Record, target, CancellationToken.None).AsTask();
        var secondTask = client.PlaceAsync(second.Record, target, CancellationToken.None).AsTask();
        await server.WaitForTransfersAsync(2);
        server.DropConnections();
        var results = await Task.WhenAll(firstTask, secondTask);
        Assert.All(results, static result => Assert.Equal(ArticlePlacementKind.AcknowledgementNotObserved, result.Kind));
        Assert.All(results, static result => Assert.False(result.Succeeded));
    }

    [Fact]
    public async Task Timeout_after_body_is_ambiguous()
    {
        await using var server = TakeThisServer.Start(holdResult: true);
        await using var client = Client(maxOutstanding: 1, ioTimeout: TimeSpan.FromMilliseconds(300));
        var article = CanonicalArticleText.CreateQueued("<late@example.test>", InboundArticleProducer.TakeThis);
        var result = await client.PlaceAsync(article.Record, Entry(server.Port), CancellationToken.None);
        Assert.Equal(ArticlePlacementKind.AcknowledgementNotObserved, result.Kind);
        Assert.False(result.Succeeded);
    }

    [Fact]
    public async Task Timeout_before_handshake_is_not_success()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var accept = listener.AcceptTcpClientAsync();
        await using var client = new ArticlePlacementClient(
            NullLogger<ArticlePlacementClient>.Instance,
            new ArticlePlacementClientOptions
            {
                ConnectTimeout = TimeSpan.FromMilliseconds(200),
                TlsHandshakeTimeout = TimeSpan.FromMilliseconds(200),
                IoTimeout = TimeSpan.FromMilliseconds(200),
            },
            maxOutstandingStores: 1)
        {
            TestTcpConnectHost = "127.0.0.1",
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
        };
        var article = CanonicalArticleText.CreateQueued("<hang@example.test>", InboundArticleProducer.TakeThis);
        var place = client.PlaceAsync(article.Record, Entry(port), CancellationToken.None).AsTask();
        using var accepted = await accept;
        var result = await place;
        listener.Stop();
        Assert.Equal(ArticlePlacementKind.TransportFailure, result.Kind);
        Assert.Equal("timeout", result.Failure);
        Assert.False(result.Succeeded);
    }

    [Fact]
    public void Production_placement_stays_disabled()
    {
        var property = typeof(IncomingSpoolWriterService)
            .GetProperty("ArticlePlacementEnabled", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static);
        Assert.NotNull(property);
        Assert.False((bool)property.GetValue(null)!);
    }

    [Fact]
    public void Outstanding_limit_rejects_values_other_than_one_or_two()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new ArticlePlacementClient(NullLogger<ArticlePlacementClient>.Instance, 64));
    }

    private static ArticlePlacementClient Client(int maxOutstanding, TimeSpan? ioTimeout = null) =>
        new(
            NullLogger<ArticlePlacementClient>.Instance,
            new ArticlePlacementClientOptions
            {
                ConnectTimeout = TimeSpan.FromSeconds(2),
                TlsHandshakeTimeout = TimeSpan.FromSeconds(2),
                IoTimeout = ioTimeout ?? TimeSpan.FromSeconds(2),
            },
            maxOutstanding)
        {
            TestTcpConnectHost = "127.0.0.1",
            ServerCertificateValidationCallback = static (_, _, _, _) => true,
        };

    private static StorageServerFleetEntry Entry(int port, string fqdn = "cache01.usenet.ninja") =>
        new(1, fqdn, 10_000, 0, 10_000, DateTimeOffset.UtcNow, port);

    private sealed class TakeThisServer : IAsyncDisposable
    {
        private static readonly byte[] Greeting = "200 VectorNNTP StorageServer ready\r\n"u8.ToArray();
        private static readonly byte[] TakeThisPrefix = "TAKETHIS "u8.ToArray();

        private readonly TcpListener _listener;
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _accept;
        private readonly ConcurrentDictionary<SslStream, byte> _streams = new();
        private readonly ConcurrentQueue<string> _messageIds = new();
        private int _outstanding;
        private int _peak;
        private int _transfers;
        private int _results;
        private int _acceptedConnections;
        private int _parseFailures;

        private TakeThisServer(
            TcpListener listener,
            bool holdResult,
            bool rejectSecond,
            bool dropAfterBody,
            bool reject,
            int closeAfterAccepted,
            TimeSpan handshakeDelay)
        {
            _listener = listener;
            HoldResult = holdResult;
            RejectSecond = rejectSecond;
            DropAfterBody = dropAfterBody;
            Reject = reject;
            CloseAfterAccepted = closeAfterAccepted;
            HandshakeDelay = handshakeDelay;
            Port = ((IPEndPoint)listener.LocalEndpoint).Port;
            _accept = Task.Run(AcceptLoop);
        }

        public int Port { get; }

        public bool HoldResult { get; }

        public bool RejectSecond { get; }

        public bool DropAfterBody { get; }

        public bool Reject { get; }

        public int CloseAfterAccepted { get; }

        public TimeSpan HandshakeDelay { get; }

        public int PeakOutstanding => Volatile.Read(ref _peak);

        public int Transfers => Volatile.Read(ref _transfers);

        public string[] MessageIds => _messageIds.ToArray();

        public int Results => Volatile.Read(ref _results);

        public int AcceptedConnections => Volatile.Read(ref _acceptedConnections);

        public int ParseFailures => Volatile.Read(ref _parseFailures);

        private TaskCompletionSource ResultsReleased { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public static TakeThisServer Start(
            bool holdResult = false,
            bool rejectSecond = false,
            bool dropAfterBody = false,
            bool reject = false,
            int closeAfterAccepted = 0,
            TimeSpan handshakeDelay = default)
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return new TakeThisServer(
                listener,
                holdResult,
                rejectSecond,
                dropAfterBody,
                reject,
                closeAfterAccepted,
                handshakeDelay);
        }

        public void DropConnections()
        {
            foreach (var stream in _streams.Keys)
            {
                stream.Close();
            }
        }

        public Task WaitForTransfersAsync(int count) => WaitForAsync(() => Transfers, count, "TAKETHIS transfers did not arrive.");

        private static async Task WaitForAsync(Func<int> read, int count, string message)
        {
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (read() < count)
            {
                if (DateTime.UtcNow > deadline)
                {
                    throw new TimeoutException(message);
                }

                await Task.Delay(10);
            }
        }

        public void ReleaseResults() => ResultsReleased.TrySetResult();

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            try
            {
                await _accept.WaitAsync(TimeSpan.FromSeconds(2));
            }
            catch (Exception ex) when (ex is OperationCanceledException or TimeoutException or SocketException or ObjectDisposedException)
            {
                _ = ex.GetType();
            }
        }

        private async Task AcceptLoop()
        {
            while (!_stop.IsCancellationRequested)
            {
                TcpClient tcp;
                try
                {
                    tcp = await _listener.AcceptTcpClientAsync(_stop.Token);
                }
                catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
                {
                    return;
                }

                Interlocked.Increment(ref _acceptedConnections);
                _ = HandleAsync(tcp);
            }
        }

        private async Task HandleAsync(TcpClient tcp)
        {
            using var certificate = TlsTestCertificates.CreateServerCertificate("cache01.usenet.ninja");
            using var tcpDisposable = tcp;
            var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false);
            _streams.TryAdd(ssl, 0);
            SemaphoreSlim? writeGate = null;
            Task? releaseWatcher = null;
            try
            {
                if (HandshakeDelay > TimeSpan.Zero)
                {
                    await Task.Delay(HandshakeDelay, _stop.Token);
                }

                await ssl.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
                {
                    ServerCertificate = certificate,
                    EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                });

                await ssl.WriteAsync(Greeting, _stop.Token);
                await ssl.FlushAsync(_stop.Token);

                var pending = new List<byte>();
                var buffer = new byte[64 * 1024];
                var pendingResults = new List<(string MessageId, bool Accept)>();
                var pendingGate = new object();
                writeGate = new SemaphoreSlim(1, 1);
                var transferIndex = 0;
                if (HoldResult)
                {
                    releaseWatcher = Task.Run(async () =>
                    {
                        try
                        {
                            await ResultsReleased.Task.WaitAsync(_stop.Token);
                            while (!_stop.IsCancellationRequested)
                            {
                                (string MessageId, bool Accept)[] batch;
                                lock (pendingGate)
                                {
                                    batch = pendingResults.ToArray();
                                    pendingResults.Clear();
                                }

                                if (batch.Length == 0)
                                {
                                    // Wait briefly for late arrivals after ReleaseResults, then exit.
                                    await Task.Delay(20, _stop.Token);
                                    lock (pendingGate)
                                    {
                                        if (pendingResults.Count == 0)
                                        {
                                            return;
                                        }
                                    }

                                    continue;
                                }

                                await writeGate.WaitAsync(_stop.Token);
                                try
                                {
                                    foreach (var item in batch)
                                    {
                                        await WriteStatusAsync(ssl, item.Accept, item.MessageId);
                                        Interlocked.Increment(ref _results);
                                        Interlocked.Decrement(ref _outstanding);
                                    }
                                }
                                finally
                                {
                                    writeGate.Release();
                                }
                            }
                        }
                        catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException)
                        {
                            _ = ex.GetType();
                        }
                    });
                }

                while (!_stop.IsCancellationRequested)
                {
                    var read = await ssl.ReadAsync(buffer.AsMemory(), _stop.Token);
                    if (read == 0)
                    {
                        break;
                    }

                    pending.AddRange(buffer.AsSpan(0, read).ToArray());
                    while (TryConsumeTransfer(pending, out var messageId, out var ok))
                    {
                        if (!ok)
                        {
                            Interlocked.Increment(ref _parseFailures);
                            return;
                        }

                        _messageIds.Enqueue(messageId);
                        var now = Interlocked.Increment(ref _transfers);
                        var outstanding = Interlocked.Increment(ref _outstanding);
                        int previousPeak;
                        do
                        {
                            previousPeak = Volatile.Read(ref _peak);
                            if (outstanding <= previousPeak)
                            {
                                break;
                            }
                        }
                        while (Interlocked.CompareExchange(ref _peak, outstanding, previousPeak) != previousPeak);

                        var accept = !Reject && !(RejectSecond && transferIndex == 1);
                        transferIndex++;

                        if (DropAfterBody)
                        {
                            Interlocked.Decrement(ref _outstanding);
                            ssl.Close();
                            return;
                        }

                        if (CloseAfterAccepted > 0 && now >= CloseAfterAccepted)
                        {
                            if (!HoldResult)
                            {
                                await writeGate.WaitAsync(_stop.Token);
                                try
                                {
                                    await WriteStatusAsync(ssl, accept, messageId);
                                    Interlocked.Increment(ref _results);
                                }
                                finally
                                {
                                    writeGate.Release();
                                }
                            }

                            Interlocked.Decrement(ref _outstanding);
                            ssl.Close();
                            return;
                        }

                        if (HoldResult)
                        {
                            lock (pendingGate)
                            {
                                pendingResults.Add((messageId, accept));
                            }
                        }
                        else
                        {
                            await writeGate.WaitAsync(_stop.Token);
                            try
                            {
                                await WriteStatusAsync(ssl, accept, messageId);
                                Interlocked.Increment(ref _results);
                            }
                            finally
                            {
                                writeGate.Release();
                            }

                            Interlocked.Decrement(ref _outstanding);
                        }
                    }
                }

                if (releaseWatcher is not null)
                {
                    try
                    {
                        await releaseWatcher.WaitAsync(TimeSpan.FromSeconds(2));
                    }
                    catch (TimeoutException ex)
                    {
                        _ = ex.GetType();
                    }
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException or AuthenticationException)
            {
                _ = ex.GetType();
            }
            finally
            {
                _streams.TryRemove(ssl, out _);
                await VectorNNTPD.Common.Core.DisposalHelpers.ReleaseAsync(ssl);
                if (writeGate is not null && (releaseWatcher is null || releaseWatcher.IsCompleted))
                {
                    VectorNNTPD.Common.Core.DisposalHelpers.Release(writeGate);
                }
                else if (writeGate is not null && releaseWatcher is not null)
                {
                    _ = releaseWatcher.ContinueWith(
                        static (_, state) => ((SemaphoreSlim)state!).Dispose(),
                        writeGate,
                        CancellationToken.None,
                        TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default);
                }
            }
        }

        private static async Task WriteStatusAsync(SslStream ssl, bool accept, string messageId)
        {
            var line = Encoding.ASCII.GetBytes(accept
                ? $"239 {messageId}\r\n"
                : $"439 {messageId}\r\n");
            await ssl.WriteAsync(line);
            await ssl.FlushAsync();
        }

        private static bool TryConsumeTransfer(List<byte> pending, out string messageId, out bool ok)
        {
            messageId = string.Empty;
            ok = false;
            var span = CollectionsMarshalAsSpan(pending);
            var crlf = IndexOfCrlf(span);
            if (crlf < 0)
            {
                return false;
            }

            if (crlf < TakeThisPrefix.Length || !span[..TakeThisPrefix.Length].SequenceEqual(TakeThisPrefix))
            {
                ok = false;
                return true;
            }

            messageId = Encoding.ASCII.GetString(span[TakeThisPrefix.Length..crlf]);
            var afterCommand = crlf + 2;
            var article = span[afterCommand..];
            int consume;
            if (article.StartsWith(".\r\n"u8))
            {
                consume = 3;
            }
            else
            {
                var term = article.IndexOf("\r\n.\r\n"u8);
                if (term < 0)
                {
                    return false;
                }

                consume = term + 5;
            }

            pending.RemoveRange(0, afterCommand + consume);
            ok = true;
            return true;
        }

        private static int IndexOfCrlf(ReadOnlySpan<byte> span)
        {
            for (var i = 0; i < span.Length - 1; i++)
            {
                if (span[i] == (byte)'\r' && span[i + 1] == (byte)'\n')
                {
                    return i;
                }
            }

            return -1;
        }

        private static Span<byte> CollectionsMarshalAsSpan(List<byte> list) =>
            System.Runtime.InteropServices.CollectionsMarshal.AsSpan(list);
    }
}
