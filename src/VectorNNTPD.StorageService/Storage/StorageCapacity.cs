namespace VectorNNTPD.StorageService.Storage
{

    /// <summary>
    /// Byte counts carried in a capacity advertisement (Reader contract fields
    /// <c>totalBytes</c> / <c>usedBytes</c> / <c>availableBytes</c>).
    /// </summary>
    /// <param name="TotalBytes">Total bytes reported to peers.</param>
    /// <param name="UsedBytes">Used bytes reported to peers.</param>
    /// <param name="AvailableBytes">Available bytes reported to peers.</param>
    public readonly record struct StorageCapacitySnapshot(
        long TotalBytes,
        long UsedBytes,
        long AvailableBytes);

    /// <summary>
    /// Supplies the capacity fields of a <c>cache.broadcast</c> advertisement
    /// (<see cref="StorageServerAdvertisementPublisherService"/>).
    /// </summary>
    public interface IStorageCapacityReader
    {
        /// <summary>Reads the current capacity snapshot for advertisement publication.</summary>
        /// <returns>
        /// JBOD Healthy-aggregate totals when backed by <see cref="StorageCapacitySnapshotState"/>;
        /// zeros when backed by <see cref="NoSpoolCapacityReader"/>.
        /// </returns>
        StorageCapacitySnapshot Read();
    }

    /// <summary>
    /// Publishes zero capacity totals. Spool files are not reflected in
    /// <c>cache.broadcast</c>. The advertisement exchange and payload shape are unchanged.
    /// </summary>
    public sealed class NoSpoolCapacityReader : IStorageCapacityReader
    {
        /// <inheritdoc />
        public StorageCapacitySnapshot Read() => new(0, 0, 0);
    }
}
