namespace VectorNNTPD.BackFillerService.ArticleWork.SilentConsumerMonitor
{
    /// <summary>
    /// Read-only RabbitMQ Management queue poll surface used by
    /// <see cref="SilentConsumerMonitorHostedService"/>.
    /// </summary>
    internal interface IManagementQueueClient
    {
        /// <summary>
        /// Fetches one queue document and classifies success or failure without throwing for
        /// transport/auth/parse outcomes.
        /// </summary>
        /// <param name="virtualHost">RabbitMQ virtual host (URI-escaped by the implementation).</param>
        /// <param name="queueName">Queue entity name (URI-escaped by the implementation).</param>
        /// <param name="cancellationToken">
        /// Caller cancellation (cycle deadline or host stop). Implementations should treat caller cancel as
        /// <see cref="ManagementPollKind.Cancelled"/> rather than throwing when possible.
        /// </param>
        /// <returns>Classified poll result for shared-queue evaluation.</returns>
        Task<ManagementPollResult> GetQueueAsync(
            string virtualHost,
            string queueName,
            CancellationToken cancellationToken);
    }
}
