using System.IO.Pipelines;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// One established NNTP feed transport owned by a StorageServer session.
    /// Exposes the shared duplex pipe pair; the session is the sole <see cref="Input"/> consumer.
    /// </summary>
    public interface IStorageListenerTransport : IAsyncDisposable
    {
        /// <summary>Octets received from the peer (after TLS decryption when applicable).</summary>
        PipeReader Input { get; }

        /// <summary>Octets to send to the peer (before TLS encryption when applicable).</summary>
        PipeWriter Output { get; }

        /// <summary>
        /// Monotonic generation bumped when the underlying send pump becomes idle.
        /// Duplex-pipe test transports stay at zero; production TLS transports forward
        /// <see cref="VectorNNTPD.Common.Networking.Transport.INntpConnection.OutboundIdleVersion"/>.
        /// </summary>
        long OutboundIdleVersion => 0;

        /// <summary>
        /// Waits until outbound octets flushed after <paramref name="outboundIdleVersionBeforeFlush"/>
        /// have been written to the peer transport (TLS send pump idle).
        /// </summary>
        /// <param name="outboundIdleVersionBeforeFlush">
        /// <see cref="OutboundIdleVersion"/> captured before flushing the response into <see cref="Output"/>.
        /// </param>
        /// <param name="cancellationToken">Cancels the wait.</param>
        /// <remarks>
        /// Default is a no-op for duplex-pipe harnesses where <see cref="PipeWriter.FlushAsync"/> already
        /// makes octets visible to the peer reader. Production TLS transports must override.
        /// </remarks>
        Task WaitForOutboundDeliveryAsync(
            long outboundIdleVersionBeforeFlush,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        /// <summary>
        /// Suspends or resumes the session read no-progress timeout.
        /// A TAKETHIS wait for pipeline capacity suspends it until that wait ends.
        /// </summary>
        /// <param name="suspended"><see langword="true"/> to disarm the outstanding read timer.</param>
        void SetReadProgressSuspended(bool suspended) { }
    }
}
