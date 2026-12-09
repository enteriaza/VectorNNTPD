using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Accounts
{
    /// <summary>
    /// Test/host helper that reads accounts then shared configuration through separate sources.
    /// </summary>
    /// <remarks>
    /// Does not provide a MySQL snapshot guarantee. Production refresh uses
    /// <see cref="MySqlProviderConfigurationRefreshSource"/> instead.
    /// </remarks>
    internal sealed class CompositeProviderConfigurationRefreshSource : IProviderConfigurationRefreshSource
    {
        private readonly IProviderAccountSource _accounts;
        private readonly IBackFillerSharedConfigurationSource _shared;

        /// <summary>Retains the account and shared-configuration sources.</summary>
        /// <param name="accounts">Account query.</param>
        /// <param name="shared">Shared-configuration query.</param>
        internal CompositeProviderConfigurationRefreshSource(
            IProviderAccountSource accounts,
            IBackFillerSharedConfigurationSource shared)
        {
            ArgumentNullException.ThrowIfNull(accounts);
            ArgumentNullException.ThrowIfNull(shared);
            _accounts = accounts;
            _shared = shared;
        }

        /// <inheritdoc />
        public async Task<ProviderConfigurationRefreshSnapshot> ReadAsync(CancellationToken cancellationToken)
        {
            var rows = await _accounts.QueryAsync(cancellationToken).ConfigureAwait(false);
            var shared = await _shared.ReadAsync(cancellationToken).ConfigureAwait(false);
            return new ProviderConfigurationRefreshSnapshot(rows, shared);
        }
    }
}