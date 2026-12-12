using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Bounds Storage confirmed-publish waits with
    /// <c>RabbitMQ:PublishConfirmTimeoutSeconds</c>, matching BackFiller's linked <c>CancelAfter</c> pattern.
    /// </summary>
    /// <remarks>
    /// Cancellation of the confirm wait does not retract a message that may already have reached the
    /// broker. Callers must treat timeout as an uncertain publication outcome.
    /// </remarks>
    internal static class StoragePublishConfirm
    {
        /// <summary>
        /// Async-local test seam: when set, arms the linked confirm-timeout CTS instead of
        /// <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/>.
        /// </summary>
        private static readonly AsyncLocal<Action<CancellationTokenSource>?> TestArmTimeout =
            new();

        /// <summary>
        /// Test seam that replaces wall-clock <c>CancelAfter</c> so confirm-timeout races stay deterministic.
        /// </summary>
        internal static Action<CancellationTokenSource>? TestArmPublishConfirmTimeout
        {
            get => TestArmTimeout.Value;
            set => TestArmTimeout.Value = value;
        }

        /// <summary>
        /// Publishes with a linked token that cancels on caller cancellation or the confirm deadline.
        /// </summary>
        /// <param name="channel">Confirm-tracked publish channel.</param>
        /// <param name="publication">Publication payload.</param>
        /// <param name="confirmTimeout">
        /// Configured <c>PublishConfirmTimeoutSeconds</c> as a <see cref="TimeSpan"/>. Non-positive
        /// values cancel the linked token immediately (test override).
        /// </param>
        /// <param name="cancellationToken">Caller/shutdown cancellation.</param>
        /// <returns>A task that completes when the broker confirms or the wait is cancelled/faults.</returns>
        /// <exception cref="OperationCanceledException">
        /// Thrown when <paramref name="cancellationToken"/> or the confirm deadline cancels the wait.
        /// Inspect <paramref name="cancellationToken"/> to distinguish caller cancel from timeout.
        /// </exception>
        internal static async Task PublishConfirmedAsync(
            IRabbitMqPublishChannel channel,
            RabbitMqConfirmedPublication publication,
            TimeSpan confirmTimeout,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(channel);
            ArgumentNullException.ThrowIfNull(publication);

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var arm = TestArmPublishConfirmTimeout;
            if (arm is not null)
            {
                arm(linked);
            }
            else if (confirmTimeout <= TimeSpan.Zero)
            {
                await linked.CancelAsync().ConfigureAwait(false);
            }
            else
            {
                linked.CancelAfter(confirmTimeout);
            }

            try
            {
                await channel.PublishConfirmedAsync(publication, linked.Token).ConfigureAwait(false);
            }
            finally
            {
                // Disarm so a late CancelAfter cannot cancel unrelated work that shares no token
                // but might observe this CTS if it were retained (BackFiller pattern).
                linked.CancelAfter(Timeout.InfiniteTimeSpan);
            }
        }

        /// <summary>
        /// Resolves <see cref="RabbitMqOptions.PublishConfirmTimeoutSeconds"/> to a positive span.
        /// </summary>
        /// <param name="options">Bound RabbitMQ options.</param>
        /// <returns>Confirm wait budget; defaults to 10s when unset (validator requires the value in production).</returns>
        internal static TimeSpan ResolveConfirmTimeout(RabbitMqOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var seconds = options.PublishConfirmTimeoutSeconds ?? 10;
            if (seconds <= 0)
            {
                seconds = 10;
            }

            return TimeSpan.FromSeconds(seconds);
        }
    }
}
