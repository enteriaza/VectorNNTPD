using System.Collections.Concurrent;
using MySqlConnector;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>
    /// Hybrid numbering catalogue: MySQL <c>nntpgroups</c> plus local SQLite ownership and reservation state.
    /// </summary>
    /// <remarks>
    /// Group identity is compared with <c>CAST(group_name AS BINARY)</c> so lookup uses the original octets.
    /// Reservation advances SQLite <c>reserved_high</c> inside an owner-fenced transaction and does not update
    /// <c>nntpgroups</c>. Availability writes persist SQLite allocator watermarks and, when
    /// <see cref="AllocatorCheckpoint.AvailabilityVersion"/> is greater than 0, set MySQL <c>count_low = 0</c>
    /// and <c>count_high</c> from <see cref="AllocatorCheckpoint.AvailableHigh"/>. Those two stores are not one
    /// atomic cross-database transaction. Recovery can rewrite a stale <c>count_high</c> from later availability evidence.
    /// This catalogue assumes one NumberingService host and one local durable data directory.
    /// </remarks>
    internal sealed class NumberingCatalogue : INumberingCatalogue, IDisposable
    {
        /// <summary>File name of the SQLite allocator database under the data directory.</summary>
        internal const string DatabaseFileName = "allocator.sqlite";

        /// <summary>File name of the exclusive process lock under the data directory.</summary>
        internal const string LockFileName = "allocator.lock";

        /// <summary>Started NntpDB service used to open MySQL sessions.</summary>
        private readonly NntpDbService _nntpDb;

        /// <summary>Local SQLite store for schema, owner fencing, and reservation watermarks.</summary>
        private readonly SqliteAllocatorStore _store;

        /// <summary>Exclusive process lock held for the catalogue lifetime.</summary>
        private readonly AllocatorProcessLock _processLock;

        /// <summary>Known-group cache replaced atomically by <see cref="RefreshKnownGroupsAsync"/>.</summary>
        private ConcurrentDictionary<GroupNameKey, byte> _knownGroups = new(GroupNameKeyComparer.Instance);

        /// <summary>Creates a production catalogue over MySQL <c>nntpgroups</c> and the SQLite data directory.</summary>
        /// <param name="nntpDb">Started NntpDB service used to open MySQL sessions.</param>
        /// <param name="dataDirectory">Resolved NumberingService data directory.</param>
        /// <exception cref="ArgumentNullException"><paramref name="nntpDb"/> is <see langword="null"/>.</exception>
        /// <exception cref="ArgumentException"><paramref name="dataDirectory"/> is empty.</exception>
        internal NumberingCatalogue(NntpDbService nntpDb, string dataDirectory)
            : this(nntpDb, dataDirectory, TimeProvider.System)
        {
        }

        /// <summary>Creates a catalogue with an explicit clock.</summary>
        /// <param name="nntpDb">Started NntpDB service used to open MySQL sessions.</param>
        /// <param name="dataDirectory">Resolved NumberingService data directory.</param>
        /// <param name="timeProvider">Clock used for SQLite lease timestamps.</param>
        internal NumberingCatalogue(NntpDbService nntpDb, string dataDirectory, TimeProvider timeProvider)
        {
            ArgumentNullException.ThrowIfNull(nntpDb);
            ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
            ArgumentNullException.ThrowIfNull(timeProvider);
            _nntpDb = nntpDb;
            Directory.CreateDirectory(dataDirectory);
            _processLock = new AllocatorProcessLock(Path.Combine(dataDirectory, LockFileName));
            try
            {
                _store = new SqliteAllocatorStore(Path.Combine(dataDirectory, DatabaseFileName), timeProvider);
            }
            catch
            {
                _processLock.Dispose();
                throw;
            }
        }

        /// <summary>Gets the absolute SQLite database path.</summary>
        internal string DatabasePath => _store.DatabasePath;

        /// <summary>Opens SQLite schema and refreshes known groups.</summary>
        /// <param name="cancellationToken">Cancels the known-group refresh.</param>
        /// <returns>A task that completes when SQLite schema is valid and known groups have been loaded.</returns>
        /// <remarks>
        /// Does not create <c>nntpgroups</c> rows. Allocator reservation and ownership state live only in SQLite.
        /// </remarks>
        /// <exception cref="InvalidOperationException"><c>nntpgroups</c> cannot be read.</exception>
        public async Task EnsureSchemaAsync(CancellationToken cancellationToken)
        {
            await RefreshKnownGroupsAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public Task<OwnerLease> TakeOwnershipAsync(Guid instanceId, TimeSpan lease, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_store.TakeOwnership(instanceId, lease));
        }

        /// <inheritdoc />
        public Task<bool> TryRenewLeaseAsync(OwnerLease lease, TimeSpan duration, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_store.TryRenewLease(lease, duration));
        }

        /// <inheritdoc />
        public Task<bool> HoldsOwnershipAsync(OwnerLease lease, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_store.HoldsOwnership(lease));
        }

        /// <inheritdoc />
        public Task<bool> ReleaseOwnershipAsync(OwnerLease lease, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_store.ReleaseOwnership(lease));
        }

        /// <summary>Expires the SQLite owner lease regardless of instance. Used by live tests that reopen the same data directory.</summary>
        internal void ExpireOwnershipForTests() => _store.ExpireLease();

        /// <inheritdoc />
        public async Task RefreshKnownGroupsAsync(CancellationToken cancellationToken)
        {
            await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT CAST(group_name AS BINARY) FROM nntpgroups;";
            var next = new ConcurrentDictionary<GroupNameKey, byte>(GroupNameKeyComparer.Instance);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var octets = (byte[])reader[0];
                if (GroupName.TryValidate(octets, out _))
                {
                    next.TryAdd(new GroupNameKey(octets), 0);
                }
            }

            _knownGroups = next;
        }

        /// <inheritdoc />
        public bool ContainsKnownGroup(ReadOnlySpan<byte> groupOctets) =>
            _knownGroups.ContainsKey(GroupName.Key(groupOctets));

        /// <inheritdoc />
        public Task<IReadOnlyList<AllocatorCheckpoint>> LoadAllCheckpointsAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_store.LoadAllCheckpoints());
        }

        /// <inheritdoc />
        public Task<AllocatorCheckpoint?> TryGetCheckpointAsync(ReadOnlyMemory<byte> groupOctets, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_store.TryGetCheckpoint(groupOctets));
        }

        /// <inheritdoc />
        public async Task<AllocatorCheckpoint> ReserveRangeAsync(
            OwnerLease lease,
            ReadOnlyMemory<byte> groupOctets,
            ReadOnlyMemory<byte> groupHash,
            ulong rangeSize,
            CancellationToken cancellationToken)
        {
            var reserved = await ReserveRangesAsync(
                    lease,
                    [new ReservationRequest(groupOctets.ToArray(), groupHash.ToArray(), rangeSize)],
                    cancellationToken)
                .ConfigureAwait(false);
            return reserved[0];
        }

        /// <summary>Reserves ranges for multiple groups after confirming each group exists in MySQL <c>nntpgroups</c>.</summary>
        /// <param name="lease">The current owner lease. The fence is checked once for the SQLite transaction.</param>
        /// <param name="requests">Per-group reservation requests. Each group CAS-advances from its own previous <c>reserved_high</c>.</param>
        /// <param name="cancellationToken">Cancels the MySQL group-existence reads.</param>
        /// <returns>
        /// Checkpoints in request order. An empty request list returns an empty result without writing SQLite.
        /// Reservation does not update <c>nntpgroups.count_high</c>.
        /// </returns>
        /// <exception cref="ArgumentNullException"><paramref name="requests"/> is <see langword="null"/>.</exception>
        /// <exception cref="InvalidOperationException">
        /// The owner fence does not match, a requested group is absent from <c>nntpgroups</c>,
        /// or a <c>reserved_high</c> CAS update does not affect exactly one row.
        /// </exception>
        public async Task<IReadOnlyList<AllocatorCheckpoint>> ReserveRangesAsync(
            OwnerLease lease,
            IReadOnlyList<ReservationRequest> requests,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(requests);
            if (requests.Count == 0)
            {
                return [];
            }

            await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            foreach (var request in requests)
            {
                if (!await GroupExistsExactAsync(session, request.GroupOctets, cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("Newsgroup is not present in nntpgroups.");
                }
            }

            return _store.ReserveRanges(lease, requests);
        }

        /// <summary>
        /// Writes SQLite availability fields and, when availability evidence exists,
        /// sets MySQL <c>count_low = 0</c> and <c>count_high</c> from that evidence.
        /// </summary>
        /// <param name="lease">The current owner lease. A mismatched generation fails the SQLite write.</param>
        /// <param name="checkpoint">
        /// Allocator watermarks to persist. <see cref="AllocatorCheckpoint.ReservedHigh"/> is not written here;
        /// <c>reserved_high</c> remains the reservation watermark.
        /// </param>
        /// <param name="cancellationToken">Cancels the MySQL watermark write.</param>
        /// <returns>A task that completes when the SQLite write and the MySQL watermark write have committed.</returns>
        /// <remarks>
        /// SQLite is committed first. If the later MySQL watermark write fails, a retry can rewrite <c>count_high</c>.
        /// Unused reserved numbers must not be published as <c>count_high</c>.
        /// </remarks>
        /// <exception cref="InvalidOperationException">The owner fence does not match the supplied lease.</exception>
        public async Task WriteAvailabilityAsync(OwnerLease lease, AllocatorCheckpoint checkpoint, CancellationToken cancellationToken)
        {
            _store.WriteAvailability(lease, checkpoint);
            if (checkpoint.AvailabilityVersion == 0)
            {
                return;
            }

            await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var watermark = session.CreateCommand();
            watermark.CommandText =
                """
                UPDATE nntpgroups
                SET count_low = 0, count_high = @high
                WHERE CAST(group_name AS BINARY) = @name;
                """;
            watermark.Parameters.AddWithValue("@high", checkpoint.AvailableHigh);
            AddBinaryName(watermark, checkpoint.GroupOctets);
            var updated = await watermark.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            if (updated != 1)
            {
                throw new InvalidOperationException("MySQL nntpgroups availability watermark update did not affect exactly one row.");
            }
        }

        /// <inheritdoc />
        public async Task RewriteAvailabilityWatermarksAsync(CancellationToken cancellationToken)
        {
            foreach (var checkpoint in _store.LoadAllCheckpoints())
            {
                if (checkpoint.AvailabilityVersion == 0)
                {
                    continue;
                }

                await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var watermark = session.CreateCommand();
                watermark.CommandText =
                    """
                    UPDATE nntpgroups
                    SET count_low = 0, count_high = @high
                    WHERE CAST(group_name AS BINARY) = @name;
                    """;
                watermark.Parameters.AddWithValue("@high", checkpoint.AvailableHigh);
                AddBinaryName(watermark, checkpoint.GroupOctets);
                var updated = await watermark.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                if (updated != 1)
                {
                    throw new InvalidOperationException("MySQL nntpgroups availability watermark rewrite did not affect exactly one row.");
                }
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            _store.Dispose();
            _processLock.Dispose();
        }

        /// <summary>Returns whether <c>nntpgroups</c> contains the exact group octets.</summary>
        /// <param name="session">Open NntpDB session.</param>
        /// <param name="groupOctets">Exact group octets compared as binary.</param>
        /// <param name="cancellationToken">Cancels the group lookup.</param>
        /// <returns><see langword="true"/> when a matching binary name exists.</returns>
        private static async Task<bool> GroupExistsExactAsync(
            INntpDbSession session,
            ReadOnlyMemory<byte> groupOctets,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT 1 FROM nntpgroups WHERE CAST(group_name AS BINARY) = @name LIMIT 1;";
            AddBinaryName(command, groupOctets);
            return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not null;
        }

        /// <summary>Binds exact group octets as a <see cref="MySqlDbType.VarBinary"/> parameter named <c>@name</c>.</summary>
        /// <param name="command">The command receiving the parameter.</param>
        /// <param name="groupOctets">Exact group octets. A copy is stored as the parameter value.</param>
        private static void AddBinaryName(MySqlCommand command, ReadOnlyMemory<byte> groupOctets)
        {
            var parameter = command.Parameters.Add("@name", MySqlDbType.VarBinary);
            parameter.Value = groupOctets.ToArray();
        }
    }
}
