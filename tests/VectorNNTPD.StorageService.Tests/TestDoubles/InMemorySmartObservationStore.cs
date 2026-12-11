using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>In-memory <see cref="ISmartObservationStore"/> for health-gate unit tests.</summary>
    internal sealed class InMemorySmartObservationStore : ISmartObservationStore
    {
        private readonly Lock _sync = new();
        private readonly Dictionary<string, List<SmartObservation>> _byKey = new(StringComparer.Ordinal);

        public void Append(SmartObservation observation)
        {
            ArgumentNullException.ThrowIfNull(observation);
            lock (_sync)
            {
                if (!_byKey.TryGetValue(observation.DeviceKey, out var list))
                {
                    list = [];
                    _byKey[observation.DeviceKey] = list;
                }

                list.Add(observation);
            }
        }

        public SmartObservation? GetLatestSuccessful(string deviceKey) =>
            GetLatestSuccessful(deviceKey, volumeId: null, generation: null);

        public SmartObservation? GetLatestSuccessful(string deviceKey, string? volumeId, int? generation)
        {
            lock (_sync)
            {
                if (!_byKey.TryGetValue(deviceKey, out var list))
                {
                    return null;
                }

                for (var i = list.Count - 1; i >= 0; i--)
                {
                    var o = list[i];
                    if (o.CollectionStatus != SmartCollectionStatus.Succeeded)
                    {
                        continue;
                    }

                    if (volumeId is not null
                        && !string.Equals(o.VolumeId, volumeId, StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (generation is not null && o.Generation != generation)
                    {
                        continue;
                    }

                    return o;
                }

                return null;
            }
        }

        public IReadOnlyList<SmartObservation> GetHistory(string deviceKey)
        {
            lock (_sync)
            {
                return _byKey.TryGetValue(deviceKey, out var list)
                    ? list.ToArray()
                    : Array.Empty<SmartObservation>();
            }
        }

        public void MarkStale(string deviceKey)
        {
            lock (_sync)
            {
                if (!_byKey.TryGetValue(deviceKey, out var list))
                {
                    return;
                }

                foreach (var o in list)
                {
                    o.Stale = true;
                }
            }
        }
    }
}
