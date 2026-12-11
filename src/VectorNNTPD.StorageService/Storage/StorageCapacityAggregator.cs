namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>Aggregates independent JBOD measurements for Reader-compatible advertisements.</summary>
    internal static class StorageCapacityAggregator
    {
        /// <summary>
        /// Sums available JBOD filesystems once per <see cref="FileSystemCapacity.VolumeKey"/>.
        /// Unavailable paths are excluded (not counted as zero).
        /// </summary>
        internal static StorageCapacitySnapshot AggregateJbod(IReadOnlyList<JbodSpoolCapacityStatus> jbod)
        {
            ArgumentNullException.ThrowIfNull(jbod);
            long total = 0;
            long used = 0;
            long available = 0;
            var seenVolumes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

            foreach (var entry in jbod)
            {
                if (!entry.IncludedInAggregate || !entry.Available)
                {
                    continue;
                }

                var volume = string.IsNullOrWhiteSpace(entry.VolumeKey) ? entry.Path : entry.VolumeKey;
                if (!seenVolumes.Add(volume))
                {
                    continue;
                }

                total = checked(total + entry.TotalBytes);
                used = checked(used + entry.UsedBytes);
                available = checked(available + entry.AvailableBytes);
            }

            if (used > total)
            {
                used = total;
            }

            return new StorageCapacitySnapshot(total, used, available);
        }

        /// <summary>Builds hot-spool status from a filesystem probe and configured max.</summary>
        internal static HotSpoolCapacityStatus BuildHotStatus(
            string directory,
            long configuredMaxBytes,
            FileSystemCapacity probe)
        {
            if (!probe.Available)
            {
                return new HotSpoolCapacityStatus(
                    directory,
                    configuredMaxBytes,
                    PathAvailable: false,
                    0,
                    0,
                    0,
                    probe.Error);
            }

            var logicalAvailable = Math.Min(configuredMaxBytes, probe.AvailableBytes);
            if (logicalAvailable < 0)
            {
                logicalAvailable = 0;
            }

            return new HotSpoolCapacityStatus(
                directory,
                configuredMaxBytes,
                PathAvailable: true,
                probe.TotalBytes,
                probe.AvailableBytes,
                logicalAvailable,
                Error: null);
        }
    }
}
