using System.Collections.Concurrent;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Membership
{
    /// <summary>
    /// Listens on the catalogue-recorded membership endpoint and serves lookup and frozen ingest.
    /// </summary>
    /// <remarks>
    /// The listener starts after store recovery. A response is written only after the receiver
    /// finishes durable ingest or classified lookup. Connection loss does not acknowledge membership.
    /// </remarks>
    internal sealed class OverviewMembershipListenerService : IApplicationService, IAsyncDisposable
    {
        private readonly OverviewDbOptions _options;
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly OverviewStoreHolder _store;
        private readonly IOverviewLocatorPublisher _locator;
        private readonly ILogger<OverviewMembershipListenerService> _logger;
        private readonly CancellationTokenSource _cts = new();
        private readonly ConcurrentDictionary<Task, byte> _clients = new();
        private TcpListener? _listener;
        private Task? _acceptLoop;
        private int _started;
        private int _disposed;

        /// <summary>Creates the membership listener.</summary>
        public OverviewMembershipListenerService(
            IOptions<OverviewDbOptions> options,
            IOverviewDbPlacementCatalogue catalogue,
            OverviewStoreHolder store,
            IOverviewLocatorPublisher locator,
            ILogger<OverviewMembershipListenerService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(locator);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options.Value;
            _catalogue = catalogue;
            _store = store;
            _locator = locator;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewMembershipListener";

        /// <inheritdoc />
        public Task? Execution => _acceptLoop;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            if (!OverviewMembershipEndpoint.TryParse(_options.QueryEndpoint, out var host, out var port))
            {
                Interlocked.Exchange(ref _started, 0);
                throw new InvalidOperationException("OverviewDb:QueryEndpoint must be a host:port membership endpoint.");
            }

            if (!_store.IsAvailable)
            {
                Interlocked.Exchange(ref _started, 0);
                throw new InvalidOperationException("OverviewDB store must recover before the membership listener starts.");
            }

            var address = ResolveBindAddress(host);
            EnsureBindAddressIsLocal(address);
            _listener = new TcpListener(address, port);
            _listener.Server.ExclusiveAddressUse = true;
            try
            {
                _listener.Start();
            }
            catch (SocketException ex)
            {
                Interlocked.Exchange(ref _started, 0);
                MembershipLogMessages.ListenerUnavailable(_logger, ex, _options.QueryEndpoint);
                throw new InvalidOperationException("OverviewDB membership listener could not bind QueryEndpoint.", ex);
            }

            var bound = (IPEndPoint)_listener.LocalEndpoint;
            if (bound.Port != port)
            {
                _listener.Stop();
                Interlocked.Exchange(ref _started, 0);
                throw new InvalidOperationException("OverviewDB membership listener bound a different port than QueryEndpoint.");
            }

            MembershipLogMessages.ListenerStarted(
                _logger,
                OverviewMembershipEndpoint.Format(bound.Address, bound.Port),
                _catalogue.LocalServerId);
            _acceptLoop = Task.Run(() => AcceptLoopAsync(_cts.Token), CancellationToken.None);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            _listener?.Stop();
            if (_acceptLoop is not null)
            {
                try
                {
                    await _acceptLoop.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }

            var clients = _clients.Keys.ToArray();
            if (clients.Length > 0)
            {
                try
                {
                    await Task.WhenAll(clients).WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is OperationCanceledException or IOException or ObjectDisposedException)
                {
                    _ = ex;
                }
            }

            MembershipLogMessages.ListenerStopped(_logger, _options.QueryEndpoint);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _cts.Dispose();
        }

        private async Task AcceptLoopAsync(CancellationToken cancellationToken)
        {
            var receiver = new OverviewMembershipReceiver(_catalogue, _store, _locator, _logger);
            while (!cancellationToken.IsCancellationRequested && _listener is not null)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (SocketException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                if (!IsAllowedSource(client))
                {
                    var source = client.Client.RemoteEndPoint?.ToString() ?? string.Empty;
                    MembershipLogMessages.ConnectionRejected(_logger, source);
                    client.Dispose();
                    continue;
                }

                var handling = TrackClientAsync(receiver, client, cancellationToken);
                _clients[handling] = 0;
            }
        }

        private async Task TrackClientAsync(
            OverviewMembershipReceiver receiver,
            TcpClient client,
            CancellationToken cancellationToken)
        {
            try
            {
                await HandleClientAsync(receiver, client, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                foreach (var pair in _clients)
                {
                    if (pair.Key.IsCompleted)
                    {
                        _clients.TryRemove(pair.Key, out _);
                    }
                }
            }
        }

        private async Task HandleClientAsync(
            OverviewMembershipReceiver receiver,
            TcpClient client,
            CancellationToken cancellationToken)
        {
            try
            {
                using (client)
                {
                    await using var stream = client.GetStream();
                    while (!cancellationToken.IsCancellationRequested && client.Connected)
                    {
                        var payload = await OverviewMembershipRpc.ReadFrameAsync(stream, cancellationToken)
                            .ConfigureAwait(false);
                        var request = OverviewMembershipRpc.DecodeRequest(payload);
                        byte[] responseBytes;
                        if (request.Operation == OverviewMembershipRpc.OperationPublishBatch)
                        {
                            var batch = await receiver.HandleBatchAsync(request, cancellationToken).ConfigureAwait(false);
                            responseBytes = OverviewMembershipRpc.EncodeBatchResponse(batch);
                        }
                        else if (request.Operation == OverviewMembershipRpc.OperationLookupBatch)
                        {
                            var batch = await receiver.HandleLookupBatchAsync(request, cancellationToken).ConfigureAwait(false);
                            responseBytes = OverviewMembershipRpc.EncodeBatchResponse(batch);
                        }
                        else
                        {
                            var response = await receiver.HandleAsync(request, cancellationToken).ConfigureAwait(false);
                            responseBytes = OverviewMembershipRpc.EncodeResponse(response);
                        }

                        await OverviewMembershipRpc.WriteFrameAsync(
                                stream,
                                responseBytes,
                                cancellationToken)
                            .ConfigureAwait(false);
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                MembershipLogMessages.ConnectionFailed(_logger, ex);
            }
        }

        private bool IsAllowedSource(TcpClient client)
        {
            if (client.Client.RemoteEndPoint is not IPEndPoint remote)
            {
                return false;
            }

            var address = remote.Address.IsIPv4MappedToIPv6 ? remote.Address.MapToIPv4() : remote.Address;
            if (IPAddress.IsLoopback(address))
            {
                return true;
            }

            var allowed = _options.MembershipAllowedSources ?? [];
            for (var i = 0; i < allowed.Length; i++)
            {
                if (IPAddress.TryParse(allowed[i], out var candidate) && candidate.Equals(address))
                {
                    return true;
                }
            }

            return false;
        }

        private static IPAddress ResolveBindAddress(string host)
        {
            if (string.Equals(host, "*", StringComparison.Ordinal)
                || string.Equals(host, "0.0.0.0", StringComparison.Ordinal)
                || string.Equals(host, "::", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("OverviewDb:QueryEndpoint must be a unicast host, not a wildcard address.");
            }

            if (IPAddress.TryParse(host, out var address))
            {
                return address;
            }

            var resolved = Dns.GetHostAddresses(host);
            return resolved.Length == 0
                ? throw new InvalidOperationException("OverviewDb:QueryEndpoint host could not be resolved.")
                : resolved[0];
        }

        private static void EnsureBindAddressIsLocal(IPAddress address)
        {
            if (address.Equals(IPAddress.Any) || address.Equals(IPAddress.IPv6Any))
            {
                throw new InvalidOperationException("OverviewDb:QueryEndpoint must be a unicast host, not a wildcard address.");
            }

            if (IPAddress.IsLoopback(address))
            {
                return;
            }

            foreach (var nic in NetworkInterface.GetAllNetworkInterfaces())
            {
                foreach (var unicast in nic.GetIPProperties().UnicastAddresses)
                {
                    if (unicast.Address.Equals(address))
                    {
                        return;
                    }
                }
            }

            throw new InvalidOperationException("OverviewDb:QueryEndpoint bind address is not assigned to a local NIC.");
        }
    }
}
