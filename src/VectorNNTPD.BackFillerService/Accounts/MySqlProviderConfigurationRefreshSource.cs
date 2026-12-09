using System.Data;
using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Accounts
{
    /// <summary>
    /// Reads <c>nntpbackfilleraccounts</c> and <c>nntpsharedconfig</c> on one MySQL connection under one
    /// <see cref="IsolationLevel.RepeatableRead"/> transaction so both datasets share an InnoDB consistent snapshot.
    /// </summary>
    /// <remarks>
    /// A single joined SELECT was rejected: the shared-config singleton has a wide column set, and a join would
    /// duplicate those columns per account row and complicate the empty-accounts mapping. Two SELECTs on one
    /// Repeatable Read transaction provide the required snapshot without row multiplication.
    /// The transaction commits after both result sets are fully materialized and before the caller validates or publishes.
    /// </remarks>
    internal sealed class MySqlProviderConfigurationRefreshSource : IProviderConfigurationRefreshSource
    {
        /// <summary>
        /// Isolation level used for the dual-query refresh transaction (InnoDB consistent snapshot).
        /// </summary>
        internal const IsolationLevel RefreshIsolationLevel = IsolationLevel.RepeatableRead;

        /// <summary>Started NntpDB service. This source does not start or dispose it.</summary>
        private readonly NntpDbService _nntpDb;

        /// <summary>Server id bound to <c>@ServerId</c> as an unsigned byte.</summary>
        private readonly byte _serverId;

        /// <summary>Retains the database service and server id.</summary>
        /// <param name="nntpDb">Started NntpDB service.</param>
        /// <param name="serverId">BackFiller server id for <c>nntpbackfilleraccounts</c>.</param>
        /// <exception cref="ArgumentNullException"><paramref name="nntpDb"/> is null.</exception>
        /// <exception cref="InvalidOperationException"><paramref name="serverId"/> is outside 0–255.</exception>
        internal MySqlProviderConfigurationRefreshSource(NntpDbService nntpDb, int serverId)
        {
            ArgumentNullException.ThrowIfNull(nntpDb);
            if (serverId is < byte.MinValue or > byte.MaxValue)
            {
                throw new InvalidOperationException(
                    "BackFiller:ServerId must fit in an unsigned byte for nntpbackfilleraccounts.");
            }

            _nntpDb = nntpDb;
            _serverId = (byte)serverId;
        }

        /// <inheritdoc />
        /// <exception cref="OperationCanceledException">Open, begin, execute, read, or commit was cancelled.</exception>
        /// <exception cref="InvalidOperationException">
        /// A <see cref="MySqlException"/> occurred (inner), or <c>nntpsharedconfig</c> failed validation.
        /// </exception>
        public async Task<ProviderConfigurationRefreshSnapshot> ReadAsync(CancellationToken cancellationToken)
        {
            try
            {
                await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var transaction = await session
                    .BeginTransactionAsync(RefreshIsolationLevel, cancellationToken)
                    .ConfigureAwait(false);

                IReadOnlyList<ProviderAccountRow> accounts;
                {
                    await using var command = session.CreateCommand();
                    command.Transaction = transaction;
                    command.CommandText = MySqlProviderAccountSource.AccountsQuery;
                    _ = command.Parameters.Add(new MySqlParameter("@ServerId", MySqlDbType.UByte) { Value = _serverId });
                    await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                    accounts = await MySqlProviderAccountSource.ReadRowsAsync(reader, cancellationToken)
                        .ConfigureAwait(false);
                }

                var shared = await NntpSharedConfigurationReader
                    .ReadAsync(session, transaction, cancellationToken)
                    .ConfigureAwait(false);

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return new ProviderConfigurationRefreshSnapshot(accounts, shared);
            }
            catch (MySqlException ex)
            {
                throw new InvalidOperationException(
                    "Provider account and nntpsharedconfig refresh query failed against NntpDB.",
                    ex);
            }
        }
    }
}
