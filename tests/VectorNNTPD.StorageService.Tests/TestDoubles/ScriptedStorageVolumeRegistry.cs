using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>Test double that returns scripted JBOD capacity rows.</summary>
    internal sealed class ScriptedStorageVolumeRegistry : IStorageVolumeRegistry
    {
        private IReadOnlyList<JbodSpoolCapacityStatus> _statuses = Array.Empty<JbodSpoolCapacityStatus>();

        public void SetStatuses(params JbodSpoolCapacityStatus[] statuses) => _statuses = statuses;

        public IReadOnlyList<StorageVolumeRuntime> Snapshot() => Array.Empty<StorageVolumeRuntime>();

        public bool TryGet(StorageVolumeId volumeId, out StorageVolumeRuntime? runtime)
        {
            runtime = null;
            return false;
        }

        public IReadOnlyList<JbodSpoolCapacityStatus> GetCapacityStatuses() => _statuses;

        public StorageVolumeHealthMetrics GetMetrics() =>
            new(
                Configured: _statuses.Count,
                Healthy: _statuses.Count(static s => s.IncludedInAggregate),
                Degraded: 0,
                Missing: _statuses.Count(static s => !s.IncludedInAggregate),
                Failed: 0,
                Recovering: 0,
                OutstandingIo: 0,
                RejectedIo: 0);
    }
}
