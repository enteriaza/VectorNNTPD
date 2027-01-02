namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Resolves every durable newsgroup membership for one exact Message-ID.
    /// </summary>
    /// <remarks>
    /// The locator is an index of membership references. The partition store remains membership authority.
    /// The API returns every verified membership. It does not select one group, allocate article numbers,
    /// or advertise NNTP <c>OVER</c>.
    /// </remarks>
    internal interface IOverviewMessageIdLookup
    {
        /// <summary>Resolves every known durable membership for the exact Message-ID octets.</summary>
        /// <param name="messageId">Exact Message-ID octets. The octets are not rewritten.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A classified result. Unavailable outcomes are never NotFound.</returns>
        Task<OverviewMessageIdLookupResult> LookupAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken = default);
    }
}
