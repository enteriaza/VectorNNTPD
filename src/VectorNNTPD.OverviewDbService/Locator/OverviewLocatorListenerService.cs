using System.Collections.Concurrent;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Binds the sibling locator listener and serves <c>OVDL</c> UpsertConfirm, LookupMessageId, and ExportMemberships to allowlisted sources.
    /// </summary>
    /// <remarks>
    /// Source-IP allowlisting is network admission only. It is not cryptographic authentication.
    /// Malformed requests close the connection and do not crash the listener. CopyShard remains rejected.
    /// </remarks>
    internal sealed class OverviewLocatorListenerService : IApplicationService, IAsyncDisposable
    {
        private readonly OverviewDbOptions _options;
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardHost _host;
        private readonly OverviewStoreHolder? _store;
        private readonly OverviewLocatorMovement? _movement;
        private readonly ILogger<OverviewLocatorListenerService> _logger;
        private readonly CancellationTokenSource _cts = new();
        private readonly ConcurrentDictionary<Task, byte> _clients = new();
        private TcpListener? _listener;
        private Task? _acceptLoop;
        private int _started;
        private int _disposed;

        /// <summary>Creates the locator listener.</summary>
        /// <param name="options">Validated host options.</param>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="host">Locally opened locator shards.</param>
        /// <param name="logger">Listener logger.</param>
        /// <param name="store">Recovered partition store used by ExportMemberships. Optional for lookup-only tests.</param>
        /// <param name="movement">Movement coordinator used by destination staging and source export. Optional for lookup-only tests.</param>
        public OverviewLocatorListenerService(
            IOptions<OverviewDbOptions> options,
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            ILogger<OverviewLocatorListenerService> logger,
            OverviewStoreHolder? store = null,
            OverviewLocatorMovement? movement = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options.Value;
            _catalogue = catalogue;
            _host = host;
            _store = store;
            _movement = movement;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewLocatorListener";

        /// <inheritdoc />
        public Task? Execution => _acceptLoop;

        /// <summary>Bound listen endpoint after start, or empty before bind.</summary>
        internal string BoundEndpoint { get; private set; } = string.Empty;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            var address = ResolveBindAddress(_options.LocatorListenAddress);
            EnsureBindAddressIsLocal(address);
            _listener = new TcpListener(address, _options.LocatorListenPort);
            _listener.Server.ExclusiveAddressUse = true;
            try
            {
                _listener.Start();
            }
            catch (SocketException ex)
            {
                Interlocked.Exchange(ref _started, 0);
                LocatorLogMessages.ListenerUnavailable(
                    _logger,
                    ex,
                    FormatListenEndpoint());
                throw new InvalidOperationException("OverviewDB locator listener could not bind.", ex);
            }

            var bound = (IPEndPoint)_listener.LocalEndpoint;
            if (bound.Port != _options.LocatorListenPort)
            {
                _listener.Stop();
                Interlocked.Exchange(ref _started, 0);
                throw new InvalidOperationException("OverviewDB locator listener bound a different port than LocatorListenPort.");
            }

            BoundEndpoint = FormatListenEndpoint();
            LocatorLogMessages.ListenerStarted(
                _logger,
                BoundEndpoint,
                OverviewDbOptionsValidator.FormatEndpoint(
                    _options.LocatorAdvertisedAddress,
                    _options.LocatorAdvertisedPort),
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

            LocatorLogMessages.ListenerStopped(_logger, FormatListenEndpoint());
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
            var receiver = new OverviewLocatorReceiver(_catalogue, _host, _logger, _store, _movement);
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
                    LocatorLogMessages.ConnectionRejected(_logger, source);
                    client.Dispose();
                    continue;
                }

                var handling = TrackClientAsync(receiver, client, cancellationToken);
                _clients[handling] = 0;
            }
        }

        private async Task TrackClientAsync(
            OverviewLocatorReceiver receiver,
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
            OverviewLocatorReceiver receiver,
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
                        var payload = await OverviewLocatorRpc.ReadFrameAsync(stream, cancellationToken)
                            .ConfigureAwait(false);
                        byte operation;
                        try
                        {
                            operation = OverviewLocatorRpc.PeekOperation(payload);
                        }
                        catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
                        {
                            await WriteInvalidUpsertAsync(stream, ex, cancellationToken).ConfigureAwait(false);
                            break;
                        }

                        if (operation is >= OverviewLocatorRpc.OperationExportShard
                            and <= OverviewLocatorRpc.OperationMoveActivate)
                        {
                            OverviewLocatorMoveRpcRequest moveRequest;
                            try
                            {
                                moveRequest = OverviewLocatorRpc.DecodeMoveRequest(payload);
                            }
                            catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
                            {
                                LocatorLogMessages.ConnectionFailed(_logger, ex);
                                var invalidMove = new OverviewLocatorMoveRpcResponse
                                {
                                    Status = (byte)OverviewLocatorRpcStatus.InvalidRequest,
                                    FailureReason = "Locator RPC request is invalid.",
                                };
                                await OverviewLocatorRpc.WriteFrameAsync(
                                        stream,
                                        OverviewLocatorRpc.EncodeMoveResponse(invalidMove),
                                        cancellationToken)
                                    .ConfigureAwait(false);
                                break;
                            }

                            var moveResponse = await receiver.HandleMoveAsync(moveRequest, cancellationToken)
                                .ConfigureAwait(false);
                            await OverviewLocatorRpc.WriteFrameAsync(
                                    stream,
                                    OverviewLocatorRpc.EncodeMoveResponse(moveResponse),
                                    cancellationToken)
                                .ConfigureAwait(false);
                            continue;
                        }

                        if (operation == OverviewLocatorRpc.OperationExportMemberships)
                        {
                            OverviewLocatorExportRequest exportRequest;
                            try
                            {
                                exportRequest = OverviewLocatorRpc.DecodeExportRequest(payload);
                            }
                            catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
                            {
                                LocatorLogMessages.ConnectionFailed(_logger, ex);
                                var invalidExport = new OverviewLocatorExportResponse
                                {
                                    Status = (byte)OverviewLocatorRpcStatus.InvalidRequest,
                                    FailureReason = "Locator RPC request is invalid.",
                                };
                                await OverviewLocatorRpc.WriteFrameAsync(
                                        stream,
                                        OverviewLocatorRpc.EncodeExportResponse(invalidExport),
                                        cancellationToken)
                                    .ConfigureAwait(false);
                                break;
                            }

                            var exportResponse = await receiver.HandleExportAsync(exportRequest, cancellationToken)
                                .ConfigureAwait(false);
                            await OverviewLocatorRpc.WriteFrameAsync(
                                    stream,
                                    OverviewLocatorRpc.EncodeExportResponse(exportResponse),
                                    cancellationToken)
                                .ConfigureAwait(false);
                            continue;
                        }

                        if (operation == OverviewLocatorRpc.OperationLookupMessageId)
                        {
                            OverviewLocatorLookupRequest lookupRequest;
                            try
                            {
                                lookupRequest = OverviewLocatorRpc.DecodeLookupRequest(payload);
                            }
                            catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
                            {
                                LocatorLogMessages.ConnectionFailed(_logger, ex);
                                var invalidLookup = new OverviewLocatorLookupResponse
                                {
                                    Status = (byte)OverviewLocatorRpcStatus.InvalidRequest,
                                    FailureReason = "Locator RPC request is invalid.",
                                };
                                await OverviewLocatorRpc.WriteFrameAsync(
                                        stream,
                                        OverviewLocatorRpc.EncodeLookupResponse(invalidLookup),
                                        cancellationToken)
                                    .ConfigureAwait(false);
                                break;
                            }

                            var lookupResponse = await receiver.HandleLookupAsync(lookupRequest, cancellationToken)
                                .ConfigureAwait(false);
                            await OverviewLocatorRpc.WriteFrameAsync(
                                    stream,
                                    OverviewLocatorRpc.EncodeLookupResponse(lookupResponse),
                                    cancellationToken)
                                .ConfigureAwait(false);
                            continue;
                        }

                        OverviewLocatorRpcRequest request;
                        try
                        {
                            request = OverviewLocatorRpc.DecodeRequest(payload);
                        }
                        catch (Exception ex) when (ex is InvalidOperationException or ArgumentException)
                        {
                            await WriteInvalidUpsertAsync(stream, ex, cancellationToken).ConfigureAwait(false);
                            break;
                        }

                        var response = await receiver.HandleAsync(request, cancellationToken).ConfigureAwait(false);
                        await OverviewLocatorRpc.WriteFrameAsync(
                                stream,
                                OverviewLocatorRpc.EncodeResponse(response),
                                cancellationToken)
                            .ConfigureAwait(false);
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LocatorLogMessages.ConnectionFailed(_logger, ex);
            }
        }

        private async Task WriteInvalidUpsertAsync(Stream stream, Exception exception, CancellationToken cancellationToken)
        {
            LocatorLogMessages.ConnectionFailed(_logger, exception);
            var invalid = new OverviewLocatorRpcResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.InvalidRequest,
                FailureReason = "Locator RPC request is invalid.",
            };
            await OverviewLocatorRpc.WriteFrameAsync(
                    stream,
                    OverviewLocatorRpc.EncodeResponse(invalid),
                    cancellationToken)
                .ConfigureAwait(false);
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

            var allowed = _options.LocatorAllowedSources ?? [];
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
                || string.Equals(host, "0.0.0.0", StringComparison.Ordinal))
            {
                return IPAddress.Any;
            }

            if (string.Equals(host, "::", StringComparison.Ordinal)
                || string.Equals(host, "[::]", StringComparison.Ordinal))
            {
                return IPAddress.IPv6Any;
            }

            if (IPAddress.TryParse(host, out var address))
            {
                return address;
            }

            var resolved = Dns.GetHostAddresses(host);
            return resolved.Length == 0
                ? throw new InvalidOperationException("OverviewDb:LocatorListenAddress host could not be resolved.")
                : resolved[0];
        }

        private static void EnsureBindAddressIsLocal(IPAddress address)
        {
            if (address.Equals(IPAddress.Any) || address.Equals(IPAddress.IPv6Any) || IPAddress.IsLoopback(address))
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

            throw new InvalidOperationException("OverviewDb:LocatorListenAddress bind address is not assigned to a local NIC.");
        }

        private string FormatListenEndpoint() =>
            OverviewDbOptionsValidator.FormatEndpoint(_options.LocatorListenAddress, _options.LocatorListenPort);
    }
}
