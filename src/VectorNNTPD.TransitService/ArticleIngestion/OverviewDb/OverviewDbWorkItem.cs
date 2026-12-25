namespace VectorNNTPD.TransitService.ArticleIngestion.OverviewDb
{
    /// <summary>
    /// One in-process OverviewDB handoff unit: an already-encoded
    /// <c>OverviewArticleV1</c> payload awaiting RabbitMQ publication.
    /// </summary>
    /// <remarks>
    /// Ownership of <see cref="Payload"/> transfers with the item. The publisher
    /// stage publishes these bytes and does not re-encode. Successful enqueue into
    /// the OverviewDB work queue is <b>not</b> equivalent to a RabbitMQ publisher
    /// confirmation; broker durability still occurs only after the OverviewDB publisher
    /// stage receives a broker confirmation for the outstanding publish.
    /// </remarks>
    public sealed class OverviewDbWorkItem
    {
        private TaskCompletionSource<bool> _confirmation =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Initializes a work item that owns <paramref name="payload"/>.</summary>
        public OverviewDbWorkItem(byte[] payload, string messageId, ulong producerSeq = 0)
        {
            ArgumentNullException.ThrowIfNull(payload);
            ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
            Payload = payload;
            MessageId = messageId;
            ProducerSeq = producerSeq;
        }

        /// <summary>Gets the owned encoded OverviewArticleV1 bytes.</summary>
        public byte[] Payload { get; }

        /// <summary>Gets the article Message-ID for diagnostics.</summary>
        public string MessageId { get; }

        /// <summary>Gets the reserved byte-budget length (payload length).</summary>
        public int ByteLength => Payload.Length;

        /// <summary>Gets the journal producer sequence, or zero when the item is not journal-backed.</summary>
        public ulong ProducerSeq { get; }

        /// <summary>Resets confirmation state so a retry can wait for a new broker outcome.</summary>
        public void ResetConfirmation() =>
            _confirmation = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Completes the in-flight confirmation wait. True means the broker confirmed.</summary>
        /// <param name="confirmed"><see langword="true"/> when RabbitMQ confirmed the publish.</param>
        public void NotifyConfirmed(bool confirmed) => _confirmation.TrySetResult(confirmed);

        /// <summary>Waits until this publication is confirmed or failed.</summary>
        /// <param name="cancellationToken">Cancels the wait. Cancellation is not a successful confirm.</param>
        /// <returns><see langword="true"/> when the broker confirmed.</returns>
        public Task<bool> WaitForConfirmAsync(CancellationToken cancellationToken) =>
            _confirmation.Task.WaitAsync(cancellationToken);
    }
}
