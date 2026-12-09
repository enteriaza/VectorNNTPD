namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Structured result of one settlement attempt on an <see cref="ArticleWorkSettlementLease"/>.
    /// </summary>
    /// <param name="Status">Discriminated settlement outcome.</param>
    /// <param name="ChannelRetirementInitiated">
    /// <see langword="true"/> when this call aborted the consume channel because settlement was
    /// <see cref="ArticleWorkSettlementStatus.Failed"/> or <see cref="ArticleWorkSettlementStatus.Ambiguous"/>.
    /// </param>
    internal readonly record struct ArticleWorkSettlementResult(
        ArticleWorkSettlementStatus Status,
        bool ChannelRetirementInitiated)
    {
        /// <summary>Whether the broker ACK/REJECT completed successfully on this call.</summary>
        internal bool IsConfirmedSettled => Status == ArticleWorkSettlementStatus.Settled;
    }

    /// <summary>
    /// Correlation fields for settlement diagnostics. Values may be null for invalid-request paths.
    /// </summary>
    /// <param name="RequestId">Article Work request id when recovered.</param>
    /// <param name="MessageId">Article Message-ID when recovered.</param>
    /// <param name="Backbone">Provider backbone label when recovered.</param>
    internal readonly record struct ArticleWorkSettlementLogContext(
        string? RequestId,
        string? MessageId,
        string? Backbone);
}