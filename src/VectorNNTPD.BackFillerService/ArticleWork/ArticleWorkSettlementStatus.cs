namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Explicit outcome of one <see cref="ArticleWorkSettlementLease.TrySettleAsync"/> call.
    /// </summary>
    /// <remarks>
    /// <see cref="Settled"/> is the only confirmed broker success. <see cref="Failed"/> and
    /// <see cref="Ambiguous"/> both mean the delivery was not confirmed settled; they are not interchangeable.
    /// </remarks>
    internal enum ArticleWorkSettlementStatus
    {
        /// <summary>Broker ACK or REJECT completed successfully.</summary>
        Settled = 0,

        /// <summary>This lease already claimed its one settlement attempt; no second broker call was made.</summary>
        AlreadySettled = 1,

        /// <summary>
        /// Settlement was not attempted (cancelled token, stale/closed channel, or generation mismatch).
        /// The lease remains eligible if the attempt was never claimed.
        /// </summary>
        NotAttempted = 2,

        /// <summary>
        /// The broker call failed in a way classified as definite non-delivery (for example channel already closed).
        /// </summary>
        Failed = 3,

        /// <summary>
        /// The broker call was invoked but its outcome is unconfirmed; the delivery may already be settled at the broker.
        /// </summary>
        Ambiguous = 4,
    }
}
