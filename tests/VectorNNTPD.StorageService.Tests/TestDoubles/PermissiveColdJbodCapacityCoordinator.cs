using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>Always-succeeds cold capacity gate for migration tests unrelated to capacity.</summary>
    internal sealed class PermissiveColdJbodCapacityCoordinator : IColdJbodCapacityCoordinator
    {
        /// <inheritdoc />
        public ColdCapacityAcquireResult TryAcquire(
            string volumeId,
            string jbodPath,
            long requiredBytes,
            uint? excludeSegmentId = null)
        {
            var reservation = new ColdCapacityReservation(
                volumeId,
                jbodPath,
                requiredBytes,
                VolumeCapacityBytes: long.MaxValue / 2,
                MaximumColdBytes: long.MaxValue / 4);
            var snap = new ColdJbodCapacitySnapshot(
                volumeId,
                jbodPath,
                reservation.VolumeCapacityBytes,
                ColdJbodCapacityPolicy.MaxFillPercent,
                reservation.MaximumColdBytes,
                ColdSegmentBytes: 0,
                TemporaryMigrationBytes: 0,
                PendingDeleteBytes: 0,
                ReservedBytes: requiredBytes,
                AccountedBytes: requiredBytes,
                FilesystemAvailableBytes: long.MaxValue / 2,
                SegmentCount: 0,
                EvictionCount: 0,
                OldestSegmentId: null,
                AtCapacity: false);
            return new ColdCapacityAcquireResult(true, "reserved", "permissive", reservation, snap);
        }

        /// <inheritdoc />
        public void Release(in ColdCapacityReservation reservation)
        {
        }

        /// <inheritdoc />
        public void Complete(in ColdCapacityReservation reservation)
        {
        }

        /// <inheritdoc />
        public ColdJbodCapacitySnapshot GetSnapshot(string volumeId, string jbodPath) =>
            new(
                volumeId,
                jbodPath,
                long.MaxValue / 2,
                ColdJbodCapacityPolicy.MaxFillPercent,
                long.MaxValue / 4,
                0,
                0,
                0,
                0,
                0,
                long.MaxValue / 2,
                0,
                0,
                null,
                false);
    }
}
