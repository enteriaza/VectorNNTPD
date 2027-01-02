using VectorNNTPD.Common.Articles.OverviewDb;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// TCP client that sends <c>OVDL</c> requests to a catalogue-recorded locator endpoint.
    /// </summary>
    /// <remarks>
    /// Connections are reused from a bounded persistent pool. The locator listener already accepts
    /// multiple frames on one connection. Transport completion is not durable locator success or
    /// confirmed absence. Connection loss is an indeterminate remote outcome. The client never treats
    /// unavailability as absence and does not automatically retry a lost write.
    /// </remarks>
    internal sealed class OverviewLocatorRpcClient : IDisposable
    {
        private readonly OverviewPersistentRpc _rpc;

        /// <summary>Creates a client with a bounded per-call timeout.</summary>
        /// <param name="timeout">Connect and response timeout.</param>
        public OverviewLocatorRpcClient(TimeSpan timeout)
        {
            _rpc = new OverviewPersistentRpc(timeout);
        }

        /// <summary>Sends one request to <paramref name="endpoint"/> and returns the decoded response.</summary>
        /// <param name="endpoint">Catalogue-recorded advertised locator <c>host:port</c>.</param>
        /// <param name="request">Encoded request body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The decoded response.</returns>
        public async Task<OverviewLocatorRpcResponse> CallAsync(
            string endpoint,
            byte[] request,
            CancellationToken cancellationToken = default)
        {
            var payload = await CallRawAsync(endpoint, request, cancellationToken).ConfigureAwait(false);
            return OverviewLocatorRpc.DecodeResponse(payload);
        }

        /// <summary>Sends one LookupMessageId request and returns the decoded lookup response.</summary>
        /// <param name="endpoint">Catalogue-recorded advertised locator <c>host:port</c>.</param>
        /// <param name="request">Encoded lookup request body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The decoded lookup response.</returns>
        public async Task<OverviewLocatorLookupResponse> CallLookupAsync(
            string endpoint,
            byte[] request,
            CancellationToken cancellationToken = default)
        {
            var payload = await CallRawAsync(endpoint, request, cancellationToken).ConfigureAwait(false);
            return OverviewLocatorRpc.DecodeLookupResponse(payload);
        }

        /// <summary>Sends one ExportMemberships request and returns the decoded export response.</summary>
        /// <param name="endpoint">Catalogue-recorded advertised locator <c>host:port</c>.</param>
        /// <param name="request">Encoded export request body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The decoded export response.</returns>
        public async Task<OverviewLocatorExportResponse> CallExportAsync(
            string endpoint,
            byte[] request,
            CancellationToken cancellationToken = default)
        {
            var payload = await CallRawAsync(endpoint, request, cancellationToken).ConfigureAwait(false);
            return OverviewLocatorRpc.DecodeExportResponse(payload);
        }

        /// <summary>Sends one movement request and returns the decoded movement response.</summary>
        /// <param name="endpoint">Catalogue-recorded advertised locator <c>host:port</c>.</param>
        /// <param name="request">Encoded movement request body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The decoded response.</returns>
        public async Task<OverviewLocatorMoveRpcResponse> CallMoveAsync(
            string endpoint,
            byte[] request,
            CancellationToken cancellationToken = default)
        {
            var payload = await CallRawAsync(endpoint, request, cancellationToken).ConfigureAwait(false);
            return OverviewLocatorRpc.DecodeMoveResponse(payload);
        }

        /// <inheritdoc />
        public void Dispose() => _rpc.Dispose();

        private Task<byte[]> CallRawAsync(string endpoint, byte[] request, CancellationToken cancellationToken)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
            ArgumentNullException.ThrowIfNull(request);
            return _rpc.CallAsync(
                endpoint,
                request,
                OverviewLocatorRpc.MaxFrameBytes,
                "OverviewDB locator RPC timed out.",
                cancellationToken);
        }
    }
}
