using System.Collections.Concurrent;
using VectorNNTPD.Common.Messaging.Cache;

namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>Remote StorageService capacity entry from <c>cache.broadcast</c>.</summary>
    /// <param name="ServerId">Peer numeric StorageServer identity.</param>
    /// <param name="Fqdn">Peer generated FQDN.</param>
    /// <param name="TotalBytes">Advertised total bytes (Reader contract).</param>
    /// <param name="UsedBytes">Advertised used bytes (Reader contract).</param>
    /// <param name="AvailableBytes">Advertised available bytes (Reader contract).</param>
    /// <param name="LastSeen">UTC time this process last applied a message for the peer.</param>
    /// <param name="ListenerPort">TLS NNTP listen port when the peer is a placement target; otherwise null.</param>
    /// <param name="IsDraining">Whether the peer announced Draining and has not since recovered via a newer advertisement.</param>
    /// <param name="NewestMessageTimestamp">Newest peer-authored UTC timestamp observed for ordering.</param>
    public readonly record struct StorageFleetPeerEntry(
        int ServerId,
        string Fqdn,
        long TotalBytes,
        long UsedBytes,
        long AvailableBytes,
        DateTimeOffset LastSeen,
        int? ListenerPort,
        bool IsDraining,
        DateTimeOffset NewestMessageTimestamp)
    {
        /// <summary>Classifies liveness using <see cref="CacheFleetTopology.LivenessWindow"/>.</summary>
        /// <param name="utcNow">Current UTC time used for the liveness comparison.</param>
        /// <returns>
        /// <see langword="true"/> when not draining and <see cref="LastSeen"/> is within the liveness window.
        /// </returns>
        public bool IsActive(DateTimeOffset utcNow) =>
            !IsDraining && utcNow - LastSeen <= CacheFleetTopology.LivenessWindow;
    }

    /// <summary>In-memory registry of peer StorageService capacity advertisements.</summary>
    public interface IStorageFleetRegistry
    {
        /// <summary>
        /// Applies a peer advertisement, ignoring this instance's own FQDN.
        /// </summary>
        /// <param name="advertisement">Parsed <c>cache.broadcast</c> capacity advertisement.</param>
        /// <param name="receivedAtUtc">Local receive time recorded as <see cref="StorageFleetPeerEntry.LastSeen"/>.</param>
        /// <param name="localFqdn">This instance's FQDN; matching peers are ignored.</param>
        /// <returns>
        /// <see langword="true"/> when the entry was created or capacity/lifecycle fields changed;
        /// <see langword="false"/> when ignored (self, stale timestamp, or identical refresh).
        /// </returns>
        bool ApplyAdvertisement(StorageServerAdvertisement advertisement, DateTimeOffset receivedAtUtc, string localFqdn);

        /// <summary>Applies a peer Draining announcement, ignoring this instance's own FQDN.</summary>
        /// <param name="announcement">Parsed lifecycle announcement (only Draining is applied).</param>
        /// <param name="receivedAtUtc">Local receive time recorded as <see cref="StorageFleetPeerEntry.LastSeen"/>.</param>
        /// <param name="localFqdn">This instance's FQDN; matching peers are ignored.</param>
        /// <returns><see langword="true"/> when the draining state was newly applied or materially changed.</returns>
        bool ApplyLifecycle(StorageServerLifecycleAnnouncement announcement, DateTimeOffset receivedAtUtc, string localFqdn);

        /// <summary>Attempts to read one peer entry.</summary>
        /// <param name="fqdn">Peer FQDN key (trimmed; case-insensitive).</param>
        /// <param name="entry">Entry when found.</param>
        /// <returns><see langword="true"/> when the peer is known.</returns>
        bool TryGet(string fqdn, out StorageFleetPeerEntry entry);

        /// <summary>Returns all known peer entries.</summary>
        /// <returns>Snapshot of every stored peer, including draining and stale entries.</returns>
        IReadOnlyList<StorageFleetPeerEntry> Snapshot();

        /// <summary>Returns peers inside the Reader-compatible liveness window.</summary>
        /// <param name="utcNow">Current UTC time for <see cref="StorageFleetPeerEntry.IsActive"/>.</param>
        /// <returns>Active, non-draining peers only.</returns>
        IReadOnlyList<StorageFleetPeerEntry> GetActive(DateTimeOffset utcNow);
    }

    /// <summary>Thread-safe peer capacity registry (Reader freshness semantics).</summary>
    /// <remarks>
    /// Stale peer-authored timestamps are ignored. A draining peer remains draining until a newer
    /// capacity advertisement clears it. Heartbeat refreshes with identical capacity fields update
    /// <see cref="StorageFleetPeerEntry.LastSeen"/> without reporting a change to callers.
    /// </remarks>
    public sealed class StorageFleetRegistry : IStorageFleetRegistry
    {
        /// <summary>
        /// Peer entries keyed by FQDN (ordinal-ignore-case); updated from broadcast advertisements.
        /// </summary>
        private readonly ConcurrentDictionary<string, StorageFleetPeerEntry> _entries =
            new(StringComparer.OrdinalIgnoreCase);

        /// <inheritdoc />
        public bool ApplyAdvertisement(
            StorageServerAdvertisement advertisement,
            DateTimeOffset receivedAtUtc,
            string localFqdn)
        {
            ArgumentNullException.ThrowIfNull(advertisement);
            ArgumentException.ThrowIfNullOrWhiteSpace(advertisement.Fqdn);
            if (IsSelf(advertisement.Fqdn, localFqdn))
            {
                return false;
            }

            var key = advertisement.Fqdn.Trim();
            var receivedAt = receivedAtUtc.ToUniversalTime();
            StorageFleetPeerEntry? before = _entries.TryGetValue(key, out var existingBefore) ? existingBefore : null;
            var after = _entries.AddOrUpdate(
                key,
                _ => FromAdvertisement(advertisement, key, receivedAt),
                (_, existing) => MergeAdvertisement(existing, advertisement, key, receivedAt));

            if (before is null)
            {
                return true;
            }

            var prior = before.Value;
            // Heartbeat refreshes update LastSeen/timestamp without logging every interval.
            return prior.ServerId != after.ServerId
                || prior.TotalBytes != after.TotalBytes
                || prior.UsedBytes != after.UsedBytes
                || prior.AvailableBytes != after.AvailableBytes
                || prior .ListenerPort != after .ListenerPort
                || prior.IsDraining != after.IsDraining;
        }

        /// <inheritdoc />
        public bool ApplyLifecycle(
            StorageServerLifecycleAnnouncement announcement,
            DateTimeOffset receivedAtUtc,
            string localFqdn)
        {
            ArgumentNullException.ThrowIfNull(announcement);
            ArgumentException.ThrowIfNullOrWhiteSpace(announcement.Fqdn);
            if (announcement.State != StorageServerLifecycleState.Draining
                || IsSelf(announcement.Fqdn, localFqdn))
            {
                return false;
            }

            var key = announcement.Fqdn.Trim();
            var receivedAt = receivedAtUtc.ToUniversalTime();
            StorageFleetPeerEntry? before = _entries.TryGetValue(key, out var existingBefore) ? existingBefore : null;
            var after = _entries.AddOrUpdate(
                key,
                _ => new StorageFleetPeerEntry(
                    announcement.ServerId,
                    key,
                    0,
                    0,
                    0,
                    receivedAt,
                    announcement.ListenerPort,
                    IsDraining: true,
                    announcement.Timestamp.ToUniversalTime()),
                (_, existing) =>
                {
                    var timestamp = announcement.Timestamp.ToUniversalTime();
                    if (timestamp < existing.NewestMessageTimestamp)
                    {
                        return existing;
                    }

                    return existing with
                    {
                        ServerId = announcement.ServerId,
                        LastSeen = receivedAt,
                        ListenerPort = announcement.ListenerPort,
                        IsDraining = true,
                        NewestMessageTimestamp = timestamp,
                    };
                });

            if (before is null)
            {
                return true;
            }

            var prior = before.Value;
            return !prior.IsDraining
                || prior.NewestMessageTimestamp != after.NewestMessageTimestamp
                || prior.ServerId != after.ServerId
                || prior .ListenerPort != after .ListenerPort;
        }

        /// <inheritdoc />
        public bool TryGet(string fqdn, out StorageFleetPeerEntry entry)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(fqdn);
            return _entries.TryGetValue(fqdn.Trim(), out entry);
        }

        /// <inheritdoc />
        public IReadOnlyList<StorageFleetPeerEntry> Snapshot() => [.. _entries.Values];

        /// <inheritdoc />
        public IReadOnlyList<StorageFleetPeerEntry> GetActive(DateTimeOffset utcNow)
        {
            var now = utcNow.ToUniversalTime();
            List<StorageFleetPeerEntry>? active = null;
            foreach (var entry in _entries.Values)
            {
                if (!entry.IsActive(now))
                {
                    continue;
                }

                active ??= [];
                active.Add(entry);
            }

            return active is null ? Array.Empty<StorageFleetPeerEntry>() : active;
        }

        /// <summary>Returns whether <paramref name="fqdn"/> names this StorageService instance.</summary>
        /// <param name="fqdn">Peer or self FQDN from the wire payload.</param>
        /// <param name="localFqdn">This instance's generated FQDN.</param>
        /// <returns><see langword="true"/> when the two FQDNs match case-insensitively after trim.</returns>
        private static bool IsSelf(string fqdn, string localFqdn) =>
            !string.IsNullOrWhiteSpace(localFqdn)
            && string.Equals(fqdn.Trim(), localFqdn.Trim(), StringComparison.OrdinalIgnoreCase);

        /// <summary>Creates a new peer entry from a capacity advertisement.</summary>
        /// <param name="advertisement">Parsed advertisement.</param>
        /// <param name="key">Normalized FQDN dictionary key.</param>
        /// <param name="receivedAt">UTC receive time for <see cref="StorageFleetPeerEntry.LastSeen"/>.</param>
        /// <returns>Non-draining peer entry.</returns>
        private static StorageFleetPeerEntry FromAdvertisement(
            StorageServerAdvertisement advertisement,
            string key,
            DateTimeOffset receivedAt) =>
            new(
                advertisement.ServerId,
                key,
                advertisement.TotalBytes,
                advertisement.UsedBytes,
                advertisement.AvailableBytes,
                receivedAt,
                advertisement.ListenerPort,
                IsDraining: false,
                advertisement.Timestamp.ToUniversalTime());

        /// <summary>
        /// Merges a newer capacity advertisement into an existing peer entry, preserving stale entries.
        /// </summary>
        /// <param name="existing">Current registry entry.</param>
        /// <param name="advertisement">Incoming advertisement.</param>
        /// <param name="key">Normalized FQDN dictionary key.</param>
        /// <param name="receivedAt">UTC receive time for <see cref="StorageFleetPeerEntry.LastSeen"/>.</param>
        /// <returns>Updated entry, or <paramref name="existing"/> when the advertisement is stale.</returns>
        private static StorageFleetPeerEntry MergeAdvertisement(
            StorageFleetPeerEntry existing,
            StorageServerAdvertisement advertisement,
            string key,
            DateTimeOffset receivedAt)
        {
            var timestamp = advertisement.Timestamp.ToUniversalTime();
            if (timestamp < existing.NewestMessageTimestamp)
            {
                return existing;
            }

            if (existing.IsDraining && timestamp <= existing.NewestMessageTimestamp)
            {
                return existing;
            }

            return new StorageFleetPeerEntry(
                advertisement.ServerId,
                key,
                advertisement.TotalBytes,
                advertisement.UsedBytes,
                advertisement.AvailableBytes,
                receivedAt,
                advertisement.ListenerPort,
                IsDraining: false,
                timestamp);
        }
    }
}
