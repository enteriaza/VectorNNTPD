using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Authoritative runtime registry of JBOD volumes.</summary>
    public interface IStorageVolumeRegistry
    {
        /// <summary>All configured volumes.</summary>
        IReadOnlyList<StorageVolumeRuntime> Snapshot();

        /// <summary>Attempts to resolve a volume by id.</summary>
        bool TryGet(StorageVolumeId volumeId, out StorageVolumeRuntime? runtime);

        /// <summary>JBOD capacity rows for aggregation (usable volumes only contribute).</summary>
        IReadOnlyList<JbodSpoolCapacityStatus> GetCapacityStatuses();

        /// <summary>Health counters for metrics.</summary>
        StorageVolumeHealthMetrics GetMetrics();
    }

    /// <summary>Aggregate volume health counters.</summary>
    /// <param name="Configured">Total configured volumes.</param>
    /// <param name="Healthy">Healthy count.</param>
    /// <param name="Degraded">Degraded count.</param>
    /// <param name="Missing">Missing count.</param>
    /// <param name="Failed">Failed count.</param>
    /// <param name="Recovering">Recovering count.</param>
    /// <param name="OutstandingIo">Sum of outstanding I/O leases.</param>
    /// <param name="RejectedIo">Sum of rejected admissions.</param>
    public readonly record struct StorageVolumeHealthMetrics(
        int Configured,
        int Healthy,
        int Degraded,
        int Missing,
        int Failed,
        int Recovering,
        int OutstandingIo,
        int RejectedIo);

    /// <summary>Default in-memory registry synchronized with inventory.</summary>
    public sealed class StorageVolumeRegistry : IStorageVolumeRegistry
    {
        /// <summary>Runtimes keyed by volume id text.</summary>
        private readonly ConcurrentDictionary<string, StorageVolumeRuntime> _volumes =
            new(StringComparer.Ordinal);
        /// <summary>Per-volume I/O admission gates (not used by the ARTICLE OpenRead path).</summary>
        private readonly StorageVolumeIoGateSet _gates;
        /// <summary>Controller/failure-domain monitor.</summary>
        private readonly StorageControllerMonitor _controllers;
        /// <summary>Authoritative inventory persistence.</summary>
        private readonly IStorageVolumeInventoryStore _inventoryStore;
        /// <summary>Serializes inventory persist operations.</summary>
        private readonly Lock _persistSync = new();

        /// <summary>Creates the registry.</summary>
        public StorageVolumeRegistry(
            IOptions<StorageSpoolOptions> options,
            IStorageVolumeInventoryStore inventoryStore)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(inventoryStore);
            _inventoryStore = inventoryStore;
            var spool = options.Value;
            _gates = new StorageVolumeIoGateSet(
                spool.VolumeIoMaxOutstanding <= 0 ? StorageSpoolOptions.DefaultVolumeIoMaxOutstanding : spool.VolumeIoMaxOutstanding,
                spool.VolumeIoRecoveringMaxOutstanding <= 0
                    ? StorageSpoolOptions.DefaultVolumeIoRecoveringMaxOutstanding
                    : spool.VolumeIoRecoveringMaxOutstanding);
            _controllers = new StorageControllerMonitor(
                spool.ControllerCorrelatedLossThreshold <= 1
                    ? 2
                    : spool.ControllerCorrelatedLossThreshold);
        }

        /// <summary>I/O gates for all volumes.</summary>
        public StorageVolumeIoGateSet Gates => _gates;

        /// <summary>Controller monitor.</summary>
        public StorageControllerMonitor Controllers => _controllers;

        /// <summary>
        /// Ensures inventory rows exist for each configured JBOD path and loads runtime entries.
        /// Missing disks do not throw.
        /// </summary>
        public void InitializeFromConfiguration(StorageSpoolOptions spool, DateTimeOffset utcNow)
        {
            ArgumentNullException.ThrowIfNull(spool);
            var document = _inventoryStore.Load();
            var byPath = document.Volumes.ToDictionary(
                static v => StoragePathNormalization.NormalizeForComparison(v.ConfiguredPath),
                StringComparer.OrdinalIgnoreCase);
            var byId = document.Volumes.ToDictionary(
                static v => v.VolumeId,
                StringComparer.OrdinalIgnoreCase);
            var changed = false;

            for (var i = 0; i < spool.ROCache.Length; i++)
            {
                var path = spool.ROCache[i].Path.Trim();
                var pathKey = StoragePathNormalization.NormalizeForComparison(path);
                StorageVolumeInventoryRecord record;
                if (byPath.TryGetValue(pathKey, out var existing))
                {
                    record = existing;
                    if (!string.Equals(record.ConfiguredPath, path, StringComparison.Ordinal))
                    {
                        record.ConfiguredPath = path;
                        changed = true;
                    }
                }
                else
                {
                    var configuredVolumeId = spool.ROCache[i].VolumeId;
                    var volumeId = string.IsNullOrWhiteSpace(configuredVolumeId)
                        ? StorageVolumeId.FromSlotIndex(i).Value
                        : new StorageVolumeId(configuredVolumeId).Value;
                    if (byId.ContainsKey(volumeId))
                    {
                        var suffix = i;
                        do
                        {
                            volumeId = StorageVolumeId.FromSlotIndex(suffix++).Value;
                        }
                        while (byId.ContainsKey(volumeId));
                    }

                    record = new StorageVolumeInventoryRecord
                    {
                        VolumeId = volumeId,
                        Generation = 1,
                        ConfiguredPath = path,
                        LastOperationalState = nameof(StorageVolumeState.Unconfigured),
                        ProvisioningState = "Configured",
                        History =
                        [
                            new StorageVolumeHistoryEntry
                            {
                                AtUtc = utcNow,
                                Kind = "Configured",
                                Generation = 1,
                                Detail = "Seeded from StorageSpool configuration.",
                            },
                        ],
                    };
                    document.Volumes.Add(record);
                    byPath[pathKey] = record;
                    byId[volumeId] = record;
                    changed = true;
                }

                var runtime = new StorageVolumeRuntime(record, utcNow);
                _volumes[runtime.VolumeId.Value] = runtime;
                var gate = _gates.GetOrCreate(runtime.VolumeId);
                gate.SetState(runtime.State);
                _controllers.Associate(runtime.ControllerId, runtime.VolumeId);
            }

            if (changed)
            {
                Persist();
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<StorageVolumeRuntime> Snapshot() => _volumes.Values.ToArray();

        /// <inheritdoc />
        public bool TryGet(StorageVolumeId volumeId, out StorageVolumeRuntime? runtime) =>
            _volumes.TryGetValue(volumeId.Value, out runtime);

        /// <inheritdoc />
        public IReadOnlyList<JbodSpoolCapacityStatus> GetCapacityStatuses()
        {
            var list = new List<JbodSpoolCapacityStatus>(_volumes.Count);
            foreach (var volume in _volumes.Values)
            {
                list.Add(volume.ToCapacityStatus());
            }

            return list;
        }

        /// <inheritdoc />
        public StorageVolumeHealthMetrics GetMetrics()
        {
            var healthy = 0;
            var degraded = 0;
            var missing = 0;
            var failed = 0;
            var recovering = 0;
            foreach (var volume in _volumes.Values)
            {
                switch (volume.State)
                {
                    case StorageVolumeState.Healthy:
                        healthy++;
                        break;
                    case StorageVolumeState.Degraded:
                        degraded++;
                        break;
                    case StorageVolumeState.Missing:
                        missing++;
                        break;
                    case StorageVolumeState.Failed:
                    case StorageVolumeState.ReplacementPending:
                        failed++;
                        break;
                    case StorageVolumeState.Recovering:
                        recovering++;
                        break;
                }
            }

            var outstanding = 0;
            var rejected = 0;
            foreach (var gate in _gates.Snapshot())
            {
                outstanding += gate.Outstanding;
                rejected += gate.RejectedAdmissions;
            }

            return new StorageVolumeHealthMetrics(
                _volumes.Count,
                healthy,
                degraded,
                missing,
                failed,
                recovering,
                outstanding,
                rejected);
        }

        /// <summary>Applies a state transition and updates the I/O gate.</summary>
        public bool Transition(StorageVolumeId volumeId, StorageVolumeState to, DateTimeOffset utcNow, string? detail = null)
        {
            if (!_volumes.TryGetValue(volumeId.Value, out var runtime))
            {
                return false;
            }

            if (!runtime.TryTransition(to, utcNow, detail))
            {
                return false;
            }

            _gates.GetOrCreate(volumeId).SetState(runtime.State);
            _controllers.Associate(runtime.ControllerId, volumeId);
            return true;
        }

        /// <summary>Persists the current registry to the inventory store.</summary>
        public void Persist()
        {
            lock (_persistSync)
            {
                var document = new StorageVolumeInventoryDocument
                {
                    Version = 1,
                    UpdatedAtUtc = DateTimeOffset.UtcNow,
                    Volumes = _volumes.Values.Select(static v => v.ToInventoryRecord()).ToList(),
                };
                _inventoryStore.Save(document);
            }
        }

        /// <summary>Returns a volume runtime or throws.</summary>
        internal StorageVolumeRuntime GetRequired(StorageVolumeId volumeId)
        {
            if (!_volumes.TryGetValue(volumeId.Value, out var runtime))
            {
                throw new KeyNotFoundException($"Volume '{volumeId}' is not registered.");
            }

            return runtime;
        }
    }
}
