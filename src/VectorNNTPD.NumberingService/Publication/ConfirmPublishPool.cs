using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.NumberingService.Publication
{
    /// <summary>
    /// Pool of confirm-publish sessions. Each session owns one channel generation and a confirm window of at most 128.
    /// </summary>
    /// <remarks>
    /// Runtime construction uses four sessions. Publication selects the live session with the fewest outstanding
    /// confirms. After broker connection replacement, every session retires its current publisher-channel generation
    /// so outstanding attempts settle before new publications use the replacement connection.
    /// </remarks>
    internal sealed class ConfirmPublishPool : IAsyncDisposable
    {
        /// <summary>Independent confirm-publish sessions. Index 0 is the initial least-outstanding candidate.</summary>
        private readonly ConfirmPublishSession[] _sessions;

        /// <summary>Creates a pool of independent confirm-publish sessions.</summary>
        /// <param name="rabbitMq">Process RabbitMQ service used to open confirm-publish channels.</param>
        /// <param name="confirmTimeout">
        /// Per-attempt confirm deadline passed to each session. The operational default is 5 seconds.
        /// </param>
        /// <param name="tombstoneLimit">
        /// Maximum retained tombstones on one live publisher-channel generation. The operational default is 256.
        /// </param>
        /// <param name="confirmWindow">Outstanding confirm window for each session. Must be 1 through 128.</param>
        /// <param name="sessionCount">Number of independent sessions. Must be at least 1.</param>
        /// <param name="timeProvider">Clock used by confirm deadlines and timeout scans.</param>
        /// <param name="logger">Optional logger forwarded to each session.</param>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="sessionCount"/> is less than 1.</exception>
        internal ConfirmPublishPool(
            IRabbitMqService rabbitMq,
            TimeSpan confirmTimeout,
            int tombstoneLimit,
            int confirmWindow,
            int sessionCount,
            TimeProvider timeProvider,
            ILogger? logger = null)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(sessionCount, 1);
            _sessions = new ConfirmPublishSession[sessionCount];
            for (var i = 0; i < sessionCount; i++)
            {
                _sessions[i] = new ConfirmPublishSession(rabbitMq, confirmTimeout, tombstoneLimit, confirmWindow, timeProvider, logger);
            }
        }

        /// <summary>Gets the combined outstanding confirms across live sessions.</summary>
        /// <value>Sum of each session's current outstanding active attempts.</value>
        internal int OutstandingCount
        {
            get
            {
                var total = 0;
                foreach (var session in _sessions)
                {
                    total += session.OutstandingCount;
                }

                return total;
            }
        }

        /// <summary>Starts timeout scanners on every session.</summary>
        internal void Start()
        {
            foreach (var session in _sessions)
            {
                session.Start();
            }
        }

        /// <summary>
        /// Retires every live publisher-channel generation. Used after broker connection replacement
        /// so outstanding confirms settle before new publications use the replacement connection.
        /// </summary>
        /// <param name="cancellationToken">Cancels waiting for the publish gate or callback quiescence.</param>
        /// <returns>A task that completes after every session has retired its current generation.</returns>
        internal async Task RetireOpenChannelsAsync(CancellationToken cancellationToken)
        {
            foreach (var session in _sessions)
            {
                await session.RetireOpenChannelAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Publishes on the session with the fewest outstanding confirms.</summary>
        /// <param name="exchange">Destination exchange.</param>
        /// <param name="routingKey">Destination routing key.</param>
        /// <param name="messageId">AMQP message id. Batch publication uses the invariant batch sequence.</param>
        /// <param name="appId">AMQP app-id. Numbering publication uses <c>numbering</c>.</param>
        /// <param name="body">Encoded batch body.</param>
        /// <param name="logicalPublication">Caller-owned logical publication identity retained with the attempt.</param>
        /// <param name="cancellationToken">Cancels waiting for a confirm-window slot, the publish gate, or the write.</param>
        /// <returns>A handle whose completion is the serialized terminal outcome of the selected session.</returns>
        internal Task<PublicationAttemptHandle> PublishAsync(
            string exchange,
            string routingKey,
            string messageId,
            string appId,
            ReadOnlyMemory<byte> body,
            object logicalPublication,
            CancellationToken cancellationToken)
        {
            var selected = _sessions[0];
            var best = selected.OutstandingCount;
            for (var i = 1; i < _sessions.Length; i++)
            {
                var outstanding = _sessions[i].OutstandingCount;
                if (outstanding < best)
                {
                    selected = _sessions[i];
                    best = outstanding;
                }
            }

            return selected.PublishAsync(exchange, routingKey, messageId, appId, body, logicalPublication, cancellationToken);
        }

        /// <summary>Disposes every confirm-publish session, retiring live generations and waiting for quiescence.</summary>
        /// <returns>A task that completes after every session has been disposed.</returns>
        public async ValueTask DisposeAsync()
        {
            foreach (var session in _sessions)
            {
                await session.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
