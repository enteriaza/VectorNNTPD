using System.Collections.Concurrent;
using VectorNNTPD.Common.Messaging.Cache;

namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>Remote StorageService capacity entry from <c>cache.broadcast</c>.</summary>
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
        public bool IsActive(DateTimeOffset utcNow) =>
            !IsDraining && utcNow - LastSeen <= CacheFleetTopology.LivenessWindow;
    }

    /// <summary>In-memory registry of peer StorageService capacity advertisements.</summary>
    public interface IStorageFleetRegistry
    {
        /// <summary>
        /// Applies a peer advertisement, ignoring this instance's own FQDN.
        /// </summary>
        /// <returns>
        /// <see langword="true"/> when the entry was created or capacity/lifecycle fields changed;
        /// <see langword="false"/> when ignored (self, stale timestamp, or identical refresh).
        /// </returns>
        bool ApplyAdvertisement(StorageServerAdvertisement advertisement, DateTimeOffset receivedAtUtc, string localFqdn);

        /// <summary>Applies a peer Draining announcement, ignoring this instance's own FQDN.</summary>
        /// <returns><see langword="true"/> when the draining state was newly applied.</returns>
        bool ApplyLifecycle(StorageServerLifecycleAnnouncement announcement, DateTimeOffset receivedAtUtc, string localFqdn);

        /// <summary>Attempts to read one peer entry.</summary>
        bool TryGet(string fqdn, out StorageFleetPeerEntry entry);

        /// <summary>Returns all known peer entries.</summary>
        IReadOnlyList<StorageFleetPeerEntry> Snapshot();

        /// <summary>Returns peers inside the Reader-compatible liveness window.</summary>
        IReadOnlyList<StorageFleetPeerEntry> GetActive(DateTimeOffset utcNow);
    }

    /// <summary>Thread-safe peer capacity registry (Reader freshness semantics).</summary>
    public sealed class StorageFleetRegistry : IStorageFleetRegistry
    {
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

        private static bool IsSelf(string fqdn, string localFqdn) =>
            !string.IsNullOrWhiteSpace(localFqdn)
            && string.Equals(fqdn.Trim(), localFqdn.Trim(), StringComparison.OrdinalIgnoreCase);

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
