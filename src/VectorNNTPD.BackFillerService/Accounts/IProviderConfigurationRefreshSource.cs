using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Accounts
{
    /// <summary>
    /// Loads provider-account rows and one <c>nntpsharedconfig</c> snapshot for a single refresh generation.
    /// </summary>
    /// <remarks>
    /// Production MySQL reads must observe both datasets from one consistent database snapshot.
    /// Test doubles may compose independent fakes without that guarantee.
    /// </remarks>
    internal interface IProviderConfigurationRefreshSource
    {
        /// <summary>
        /// Reads account rows and shared configuration for one refresh candidate.
        /// </summary>
        /// <param name="cancellationToken">Token observed while querying.</param>
        /// <returns>Both datasets for the same refresh generation.</returns>
        Task<ProviderConfigurationRefreshSnapshot> ReadAsync(CancellationToken cancellationToken);
    }

    /// <summary>
    /// In-memory candidate loaded by <see cref="IProviderConfigurationRefreshSource"/> before validation and publication.
    /// </summary>
    /// <param name="Accounts">Provider-account rows for the configured server id.</param>
    /// <param name="Shared">Validated <c>nntpsharedconfig</c> snapshot.</param>
    internal readonly record struct ProviderConfigurationRefreshSnapshot(
        IReadOnlyList<ProviderAccountRow> Accounts,
        NntpSharedConfiguration Shared);
}
