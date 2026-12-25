namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// TCP client that sends membership RPC to a catalogue-recorded OverviewDB endpoint.
    /// </summary>
    /// <remarks>
    /// Connections are reused from a bounded persistent pool. The server already accepts multiple
    /// frames on one connection. Transport completion is not durable membership success.
    /// Connection loss is reported as an indeterminate remote outcome so the publisher can reconcile.
    /// Automatic retry is not performed, because a lost response may already be durable.
    /// </remarks>
    internal sealed class OverviewMembershipRpcClient : IDisposable
    {
        private readonly OverviewPersistentRpc _rpc;

        /// <summary>Creates a client with a bounded per-call timeout.</summary>
        /// <param name="timeout">Connect and response timeout.</param>
        public OverviewMembershipRpcClient(TimeSpan timeout)
        {
            _rpc = new OverviewPersistentRpc(timeout);
        }

        /// <summary>Sends one request to <paramref name="endpoint"/> and returns the decoded response.</summary>
        /// <param name="endpoint">Catalogue-recorded <c>host:port</c> endpoint.</param>
        /// <param name="request">Encoded request body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The decoded response.</returns>
        public async Task<OverviewMembershipRpcResponse> CallAsync(
            string endpoint,
            byte[] request,
            CancellationToken cancellationToken = default)
        {
            var payload = await _rpc.CallAsync(
                    endpoint,
                    request,
                    OverviewMembershipRpc.MaxFrameBytes,
                    "OverviewDB membership RPC timed out.",
                    cancellationToken)
                .ConfigureAwait(false);
            return OverviewMembershipRpc.DecodeResponse(payload);
        }

        /// <summary>Sends one lookup-batch or publish-batch request and returns the per-record outcomes.</summary>
        /// <param name="endpoint">Catalogue-recorded <c>host:port</c> endpoint.</param>
        /// <param name="request">Encoded batch request body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The decoded per-record responses.</returns>
        public async Task<OverviewMembershipRpcResponse[]> CallBatchAsync(
            string endpoint,
            byte[] request,
            CancellationToken cancellationToken = default)
        {
            var payload = await _rpc.CallAsync(
                    endpoint,
                    request,
                    OverviewMembershipRpc.MaxFrameBytes,
                    "OverviewDB membership RPC timed out.",
                    cancellationToken)
                .ConfigureAwait(false);
            return OverviewMembershipRpc.DecodeBatchResponse(payload);
        }

        /// <inheritdoc />
        public void Dispose() => _rpc.Dispose();
    }
}
