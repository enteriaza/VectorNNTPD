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

    /// <summary>One JBOD path status plus measurement for advertisement aggregation.</summary>
    /// <param name="Path">Configured JBOD path.</param>
    /// <param name="Available">Whether the volume filesystem was measurable.</param>
    /// <param name="TotalBytes">Filesystem total when available; otherwise 0.</param>
    /// <param name="UsedBytes">Filesystem used when available; otherwise 0.</param>
    /// <param name="AvailableBytes">Filesystem free when available; otherwise 0.</param>
    /// <param name="VolumeKey">Stable volume identity for double-count detection.</param>
    /// <param name="IncludedInAggregate">
    /// Whether this path contributes to advertised totals (Healthy volumes only).
    /// </param>
    /// <param name="Error">Non-secret failure reason when unavailable.</param>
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
    /// <param name="Hot">Hot-spool status (local-only; not advertised).</param>
    /// <param name="Jbod">Per-path JBOD status.</param>
    /// <param name="MeasuredAtUtc">UTC measurement time.</param>
    public readonly record struct StorageCapacityMonitorSnapshot(
        StorageCapacitySnapshot Advertised,
        HotSpoolCapacityStatus Hot,
        IReadOnlyList<JbodSpoolCapacityStatus> Jbod,
        DateTimeOffset MeasuredAtUtc);

    /// <summary>Thread-safe holder for the latest capacity measurement.</summary>
    /// <remarks>
    /// <see cref="Read"/> returns only the advertised JBOD aggregate for
    /// <see cref="StorageServerAdvertisementPublisherService"/>; hot status remains on
    /// <see cref="Current"/>.
    /// </remarks>
    public sealed class StorageCapacitySnapshotState : IStorageCapacityReader
    {
        /// <summary>
        /// Volatile box holding the latest monitor snapshot; starts as an empty unmeasured sentinel.
        /// </summary>
        private SnapshotBox _box = new(
            new StorageCapacityMonitorSnapshot(
                new StorageCapacitySnapshot(0, 0, 0),
                new HotSpoolCapacityStatus(string.Empty, 0, false, 0, 0, 0, "not measured"),
                Array.Empty<JbodSpoolCapacityStatus>(),
                DateTimeOffset.MinValue));

        /// <summary>Publishes a new monitor snapshot for concurrent readers.</summary>
        /// <param name="snapshot">Latest measurement from <see cref="StorageCapacityMonitorService"/>.</param>
        public void Publish(StorageCapacityMonitorSnapshot snapshot) =>
            Volatile.Write(ref _box, new SnapshotBox(snapshot));

        /// <summary>Gets the latest detailed snapshot.</summary>
        /// <value>Full monitor snapshot including hot and per-JBOD rows.</value>
        public StorageCapacityMonitorSnapshot Current => Volatile.Read(ref _box).Value;

        /// <inheritdoc />
        public StorageCapacitySnapshot Read() => Current.Advertised;

        /// <summary>Immutable box so <see cref="Volatile"/> swaps a single reference.</summary>
        /// <param name="value">Snapshot value held by this box.</param>
        private sealed class SnapshotBox(StorageCapacityMonitorSnapshot value)
        {
            /// <summary>Gets the boxed snapshot.</summary>
            public StorageCapacityMonitorSnapshot Value { get; } = value;
        }
    }
}
