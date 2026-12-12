using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>Test double that returns scripted JBOD capacity rows.</summary>
    internal sealed class ScriptedStorageVolumeRegistry : IStorageVolumeRegistry
    {
        /// <summary>
        /// Scripted JBOD capacity rows.
        /// </summary>
        private IReadOnlyList<JbodSpoolCapacityStatus> _statuses = Array.Empty<JbodSpoolCapacityStatus>();

        /// <summary>
        /// Replaces the scripted JBOD capacity rows returned by the registry double.
        /// </summary>
        /// <param name="statuses">Scripted JBOD capacity rows.</param>
        public void SetStatuses(params JbodSpoolCapacityStatus[] statuses) => _statuses = statuses;

        /// <inheritdoc />
        public IReadOnlyList<StorageVolumeRuntime> Snapshot() => Array.Empty<StorageVolumeRuntime>();

        /// <inheritdoc />
        public bool TryGet(StorageVolumeId volumeId, out StorageVolumeRuntime? runtime)
        {
            runtime = null;
            return false;
        }

        /// <inheritdoc />
        public IReadOnlyList<JbodSpoolCapacityStatus> GetCapacityStatuses() => _statuses;

        /// <inheritdoc />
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
