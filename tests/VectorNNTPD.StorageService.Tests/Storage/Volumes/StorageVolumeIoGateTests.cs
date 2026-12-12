using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Volumes
{
    /// <summary>
    /// Regresses per-volume I/O gate admission, concurrency bounds, shutdown rejection, and Recovering limits.
    /// </summary>
    public sealed class StorageVolumeIoGateTests
    {
        /// <summary>
        /// Verifies healthy admits and failed rejects without blocking other volume.
        /// </summary>
        [Fact]
        public void Healthy_admits_and_Failed_rejects_without_blocking_other_volume()
        {
            var set = new StorageVolumeIoGateSet(maxOutstanding: 2, recoveringMaxOutstanding: 1);
            var a = set.GetOrCreate(new StorageVolumeId("jbod-0000"));
            var b = set.GetOrCreate(new StorageVolumeId("jbod-0001"));
            a.SetState(StorageVolumeState.Healthy);
            b.SetState(StorageVolumeState.Failed);

            Assert.Equal(StorageVolumeIoAdmissionResult.Admitted, a.TryAdmit(out var leaseA));
            Assert.NotNull(leaseA);
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedState, b.TryAdmit(out var leaseB));
            Assert.Null(leaseB);
            Assert.Equal(1, a.Outstanding);
            leaseA!.Dispose();
            Assert.Equal(0, a.Outstanding);
        }
        /// <summary>
        /// Verifies bounded concurrency rejects when full.
        /// </summary>
        [Fact]
        public void Bounded_concurrency_rejects_when_full()
        {
            var gate = new StorageVolumeIoGate(maxOutstanding: 1, recoveringMaxOutstanding: 1);
            gate.SetState(StorageVolumeState.Healthy);
            Assert.Equal(StorageVolumeIoAdmissionResult.Admitted, gate.TryAdmit(out var first));
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedBusy, gate.TryAdmit(out _));
            first!.Dispose();
            Assert.Equal(StorageVolumeIoAdmissionResult.Admitted, gate.TryAdmit(out var second));
            second!.Dispose();
        }
        /// <summary>
        /// Verifies shutdown rejects new admissions.
        /// </summary>
        [Fact]
        public void Shutdown_rejects_new_admissions()
        {
            var gate = new StorageVolumeIoGate(4, 1);
            gate.SetState(StorageVolumeState.Healthy);
            gate.BeginShutdown();
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedShutdown, gate.TryAdmit(out _));
        }
        /// <summary>
        /// Verifies recovering uses reduced limit.
        /// </summary>
        [Fact]
        public void Recovering_uses_reduced_limit()
        {
            var gate = new StorageVolumeIoGate(maxOutstanding: 4, recoveringMaxOutstanding: 1);
            gate.SetState(StorageVolumeState.Recovering);
            Assert.Equal(StorageVolumeIoAdmissionResult.Admitted, gate.TryAdmit(out var first));
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedBusy, gate.TryAdmit(out _));
            first!.Dispose();
        }
    }
}
