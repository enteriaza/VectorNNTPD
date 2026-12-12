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
        /// Suspends or resumes the session read no-progress timeout.
        /// A TAKETHIS wait for pipeline capacity suspends it until that wait ends.
        /// </summary>
        /// <param name="suspended"><see langword="true"/> to disarm the outstanding read timer.</param>
        void SetReadProgressSuspended(bool suspended) { }
    }
}
