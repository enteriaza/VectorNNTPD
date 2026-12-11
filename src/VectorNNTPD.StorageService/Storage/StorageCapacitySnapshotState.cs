namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>Hot-spool status derived without article enumeration.</summary>
    /// <param name="Directory">Configured hot directory.</param>
    /// <param name="ConfiguredMaxBytes">Logical hot-spool maximum.</param>
    /// <param name="PathAvailable">Whether the hot filesystem was measurable.</param>
    /// <param name="PhysicalTotalBytes">Underlying filesystem total when available.</param>
    /// <param name="PhysicalAvailableBytes">Underlying filesystem free when available.</param>
    /// <param name="LogicalAvailableBytes">
    /// <c>min(ConfiguredMaxBytes, PhysicalAvailableBytes)</c> when the path is available; otherwise 0.
    /// Logical used is not tracked until placement exists.
    /// </param>
    /// <param name="Error">Failure reason when unavailable.</param>
    public readonly record struct HotSpoolCapacityStatus(
        string Directory,
        long ConfiguredMaxBytes,
        bool PathAvailable,
        long PhysicalTotalBytes,
        long PhysicalAvailableBytes,
        long LogicalAvailableBytes,
        string? Error);

    /// <summary>One JBOD path status plus measurement.</summary>
    public readonly record struct JbodSpoolCapacityStatus(
        string Path,
        bool Available,
        long TotalBytes,
        long UsedBytes,
        long AvailableBytes,
        string VolumeKey,
        bool IncludedInAggregate,
        string? Error);

    /// <summary>Full monitor snapshot used for logging and aggregation.</summary>
    /// <param name="Advertised">
    /// JBOD aggregate published on <c>cache.broadcast</c> (hot spool excluded; Reader contract has no hot fields).
    /// </param>
    /// <param name="Hot">Hot-spool status.</param>
    /// <param name="Jbod">Per-path JBOD status.</param>
    /// <param name="MeasuredAtUtc">UTC measurement time.</param>
    public readonly record struct StorageCapacityMonitorSnapshot(
        StorageCapacitySnapshot Advertised,
        HotSpoolCapacityStatus Hot,
        IReadOnlyList<JbodSpoolCapacityStatus> Jbod,
        DateTimeOffset MeasuredAtUtc);

    /// <summary>Thread-safe holder for the latest capacity measurement.</summary>
    public sealed class StorageCapacitySnapshotState : IStorageCapacityReader
    {
        private SnapshotBox _box = new(
            new StorageCapacityMonitorSnapshot(
                new StorageCapacitySnapshot(0, 0, 0),
                new HotSpoolCapacityStatus(string.Empty, 0, false, 0, 0, 0, "not measured"),
                Array.Empty<JbodSpoolCapacityStatus>(),
                DateTimeOffset.MinValue));

        /// <summary>Publishes a new monitor snapshot.</summary>
        public void Publish(StorageCapacityMonitorSnapshot snapshot) =>
            Volatile.Write(ref _box, new SnapshotBox(snapshot));

        /// <summary>Gets the latest detailed snapshot.</summary>
        public StorageCapacityMonitorSnapshot Current => Volatile.Read(ref _box).Value;

        /// <inheritdoc />
        public StorageCapacitySnapshot Read() => Current.Advertised;

        private sealed class SnapshotBox(StorageCapacityMonitorSnapshot value)
        {
            public StorageCapacityMonitorSnapshot Value { get; } = value;
        }
    }
}
