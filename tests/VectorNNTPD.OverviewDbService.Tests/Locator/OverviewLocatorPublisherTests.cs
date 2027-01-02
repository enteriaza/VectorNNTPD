using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorPublisherTests
    {
        [Fact]
        public async Task LocalOwner_WritesThroughFencedFacade()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: false);
            var result = await harness.LocalPublisher.UpsertConfirmAsync(
                "<local-pub@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                4);
            Assert.True(result.Durable);
            Assert.Equal(OverviewLocatorRpcStatus.Durable, result.Status);
        }

        [Fact]
        public async Task RemoteOwner_ResolvesLiveAdvertisedEndpoint()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: true);
            var result = await harness.RemotePublisher.UpsertConfirmAsync(
                "<remote-pub@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                5);
            Assert.True(result.Durable);
            var bucket = LocatorHash.BucketId("<remote-pub@example.com>"u8);
            var shardId = await harness.Catalogue.GetLocatorBucketShardAsync(bucket);
            var found = await harness.LocalHost.GetShard(shardId).LookupAsync("<remote-pub@example.com>"u8.ToArray());
            Assert.Single(found);
            Assert.Equal(5UL, found[0].ArticleNumber);
        }

        [Fact]
        public async Task CatalogueFailure_DoesNotUseStaleEndpoint()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: true);
            harness.RemoteCatalogue.Unavailable = true;
            var result = await harness.RemotePublisher.UpsertConfirmAsync(
                "<stale@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                6);
            Assert.Equal(OverviewLocatorRpcStatus.CatalogueUnavailable, result.Status);
            Assert.False(result.Durable);
        }

        [Fact]
        public async Task UnavailableLocator_IsNotAbsence()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: false);
            var result = await harness.RemotePublisher.UpsertConfirmAsync(
                "<down@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                7);
            Assert.False(result.Durable);
            Assert.NotEqual(OverviewLocatorRpcStatus.AlreadyPresent, result.Status);
            Assert.True(
                result.Status is OverviewLocatorRpcStatus.ShardUnavailable
                    or OverviewLocatorRpcStatus.Indeterminate
                    or OverviewLocatorRpcStatus.CatalogueUnavailable);
        }

        [Fact]
        public async Task LostResponse_RetryReturnsAlreadyPresent()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: true);
            var first = await harness.LocalPublisher.UpsertConfirmAsync(
                "<lost-rpc@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                8);
            Assert.Equal(OverviewLocatorRpcStatus.Durable, first.Status);
            var retry = await harness.RemotePublisher.UpsertConfirmAsync(
                "<lost-rpc@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                8);
            Assert.Equal(OverviewLocatorRpcStatus.AlreadyPresent, retry.Status);
        }

        [Fact]
        public async Task ListenerAcceptThenClose_IsIndeterminate()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: false);
            await using var closer = await ClosingLocatorServer.StartAsync(closeAfterAccept: true, dropDuringRequest: false);
            await harness.Catalogue.EnsureLocalServerAsync("127.0.0.1:11990", closer.Endpoint);
            var result = await harness.RemotePublisher.UpsertConfirmAsync(
                "<close@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                9);
            Assert.False(result.Durable);
            Assert.Equal(OverviewLocatorRpcStatus.Indeterminate, result.Status);
        }

        [Fact]
        public async Task ConnectionLostDuringRequest_IsIndeterminate()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: false);
            await using var closer = await ClosingLocatorServer.StartAsync(closeAfterAccept: false, dropDuringRequest: true);
            await harness.Catalogue.EnsureLocalServerAsync("127.0.0.1:11990", closer.Endpoint);
            var result = await harness.RemotePublisher.UpsertConfirmAsync(
                "<mid@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                10);
            Assert.False(result.Durable);
            Assert.Equal(OverviewLocatorRpcStatus.Indeterminate, result.Status);
        }

        [Fact]
        public async Task ConnectionLostBeforeRequest_IsIndeterminate()
        {
            await using var harness = await PublisherHarness.CreateAsync(startRemoteListener: false);
            await using var closer = await ClosingLocatorServer.StartAsync(closeAfterAccept: true, dropDuringRequest: false);
            await harness.Catalogue.EnsureLocalServerAsync("127.0.0.1:11990", closer.Endpoint);
            var result = await harness.RemotePublisher.UpsertConfirmAsync(
                "<pre@example.com>"u8.ToArray(),
                "alt.test"u8.ToArray(),
                21,
                11);
            Assert.False(result.Durable);
            Assert.NotEqual(OverviewLocatorRpcStatus.AlreadyPresent, result.Status);
            Assert.NotEqual(OverviewLocatorRpcStatus.Durable, result.Status);
        }
    }

    internal sealed class ClosingLocatorServer : IAsyncDisposable
    {
        private readonly TcpListener _listener;
        private readonly CancellationTokenSource _cts = new();
        private readonly bool _closeAfterAccept;
        private readonly bool _dropDuringRequest;
        private readonly Task _loop;

        private ClosingLocatorServer(TcpListener listener, string endpoint, bool closeAfterAccept, bool dropDuringRequest)
        {
            _listener = listener;
            Endpoint = endpoint;
            _closeAfterAccept = closeAfterAccept;
            _dropDuringRequest = dropDuringRequest;
            _loop = Task.Run(AcceptAsync);
        }

        public string Endpoint { get; }

        public static Task<ClosingLocatorServer> StartAsync(bool closeAfterAccept, bool dropDuringRequest)
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var endpoint = "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
            return Task.FromResult(new ClosingLocatorServer(listener, endpoint, closeAfterAccept, dropDuringRequest));
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync();
            _listener.Stop();
            try
            {
                await _loop;
            }
            catch (Exception)
            {
            }

            _cts.Dispose();
        }

        private async Task AcceptAsync()
        {
            while (!_cts.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync(_cts.Token);
                }
                catch (Exception)
                {
                    break;
                }

                using (client)
                {
                    if (_closeAfterAccept)
                    {
                        client.Close();
                        continue;
                    }

                    if (_dropDuringRequest)
                    {
                        await using var stream = client.GetStream();
                        var prefix = new byte[4];
                        _ = await stream.ReadAsync(prefix);
                        client.Close();
                    }
                }
            }
        }
    }

    internal sealed class PublisherHarness : IAsyncDisposable
    {
        private PublisherHarness(
            string directory,
            InMemoryOverviewDbPlacementCatalogue catalogue,
            InMemoryOverviewDbPlacementCatalogue remoteCatalogue,
            LocatorShardHost localHost,
            LocatorShardHost remoteHost,
            OverviewLocatorListenerService? listener,
            OverviewLocatorPublisher localPublisher,
            OverviewLocatorPublisher remotePublisher)
        {
            Directory = directory;
            Catalogue = catalogue;
            RemoteCatalogue = remoteCatalogue;
            LocalHost = localHost;
            RemoteHost = remoteHost;
            Listener = listener;
            LocalPublisher = localPublisher;
            RemotePublisher = remotePublisher;
        }

        public string Directory { get; }

        public InMemoryOverviewDbPlacementCatalogue Catalogue { get; }

        public InMemoryOverviewDbPlacementCatalogue RemoteCatalogue { get; }

        public LocatorShardHost LocalHost { get; }

        public LocatorShardHost RemoteHost { get; }

        public OverviewLocatorListenerService? Listener { get; }

        public OverviewLocatorPublisher LocalPublisher { get; }

        public OverviewLocatorPublisher RemotePublisher { get; }

        public static async Task<PublisherHarness> CreateAsync(bool startRemoteListener)
        {
            var directory = LocatorTestSupport.CreateDataDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            var remoteCatalogue = catalogue.ForServer(2);
            var port = OverviewDbHostTestSupport.AllocatePort();
            var endpoint = "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", endpoint);
            await remoteCatalogue.EnsureLocalServerAsync("127.0.0.1:11992", "127.0.0.1:11993");
            var localHost = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            await localHost.StartAsync(System.IO.Path.Combine(directory, "s1"), 256L * 1024 * 1024);
            var remoteHost = new LocatorShardHost(remoteCatalogue, NullLogger<LocatorShardHost>.Instance);
            await remoteHost.StartAsync(System.IO.Path.Combine(directory, "s2"), 256L * 1024 * 1024);
            OverviewLocatorListenerService? listener = null;
            if (startRemoteListener)
            {
                listener = new OverviewLocatorListenerService(
                    Options.Create(new OverviewDbOptions
                    {
                        ServerId = 1,
                        QueryEndpoint = "127.0.0.1:11990",
                        LocatorListenAddress = "127.0.0.1",
                        LocatorListenPort = port,
                        LocatorAdvertisedAddress = "127.0.0.1",
                        LocatorAdvertisedPort = port,
                    }),
                    catalogue,
                    localHost,
                    NullLogger<OverviewLocatorListenerService>.Instance);
                await listener.StartAsync(CancellationToken.None);
            }

            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(5));
            return new PublisherHarness(
                directory,
                catalogue,
                remoteCatalogue,
                localHost,
                remoteHost,
                listener,
                new OverviewLocatorPublisher(catalogue, localHost, client, NullLogger.Instance),
                new OverviewLocatorPublisher(remoteCatalogue, remoteHost, client, NullLogger.Instance));
        }

        public async ValueTask DisposeAsync()
        {
            if (Listener is not null)
            {
                await Listener.DisposeAsync();
            }

            await LocalHost.DisposeAsync();
            await RemoteHost.DisposeAsync();
            try
            {
                System.IO.Directory.Delete(Directory, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }
}
