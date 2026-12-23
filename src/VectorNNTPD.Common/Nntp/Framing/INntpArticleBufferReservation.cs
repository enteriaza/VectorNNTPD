namespace VectorNNTPD.Common.Nntp.Framing
{
    /// <summary>
    /// Admission control for stuffed-article receive buffers.
    /// </summary>
    public interface INntpArticleBufferReservation
    {
        /// <summary>
        /// Opens a lease for one article receive. The lease is receiving until <see cref="INntpArticleBufferLease.EndReceive"/>.
        /// </summary>
        INntpArticleBufferLease CreateLease();
    }

    /// <summary>
    /// Reservation held for one stuffed-article receive buffer.
    /// </summary>
    public interface INntpArticleBufferLease
    {
        /// <summary>
        /// Waits until <paramref name="bytes"/> additional receive-buffer octets may be retained.
        /// </summary>
        /// <param name="bytes">Additional octets to reserve. Must be positive.</param>
        /// <param name="cancellationToken">Cancels the wait.</param>
        ValueTask ReserveAsync(int bytes, CancellationToken cancellationToken);

        /// <summary>
        /// Records that framing has finished. Reserved octets stay held until <see cref="Release"/>.
        /// </summary>
        void EndReceive();

        /// <summary>
        /// Returns previously reserved octets.
        /// </summary>
        /// <param name="bytes">Octets to release. Non-positive values are ignored.</param>
        void Release(int bytes);

    }
}
