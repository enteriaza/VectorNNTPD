using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>One retained SMART observation.</summary>
    public sealed class SmartObservation
    {
        /// <summary>Persisted schema version (migration gate).</summary>
        public int SchemaVersion { get; init; } = SmartPhysicalIdentity.ObservationSchemaVersion;

        /// <summary>Durable physical key (or isolated ephemeral/ambiguous key).</summary>
        public required string DeviceKey { get; init; }

        /// <summary>UTC observation time.</summary>
        public required DateTimeOffset AtUtc { get; init; }

        /// <summary>Collection status.</summary>
        public required SmartCollectionStatus CollectionStatus { get; init; }

        /// <summary>Health when snapshot present.</summary>
        public SmartHealthState? Health { get; init; }

        /// <summary>Condition category when snapshot present.</summary>
        public SmartConditionCategory? ConditionCategory { get; init; }

        /// <summary>Identity confidence at collection time.</summary>
        public SmartIdentityConfidence? IdentityConfidence { get; init; }

        /// <summary>Physical durable key captured at collection (may differ from history file key).</summary>
        public string? DurableKey { get; init; }

        /// <summary>Correlated volume id.</summary>
        public string? VolumeId { get; init; }

        /// <summary>Correlated generation.</summary>
        public int? Generation { get; init; }

        /// <summary>Temperature when known.</summary>
        public int? TemperatureCelsius { get; init; }

        /// <summary>Selected ATA raw counters for trend detection.</summary>
        public Dictionary<string, ulong>? AtaCounters { get; init; }

        /// <summary>NVMe media errors when known.</summary>
        public ulong? NvmeMediaErrors { get; init; }

        /// <summary>Whether this observation is stale relative to monitoring.</summary>
        public bool Stale { get; set; }

        /// <summary>Assessment reasons.</summary>
        public List<string> Reasons { get; init; } = [];
    }

    /// <summary>Bounded, crash-safe SMART observation history (system volume only).</summary>
    public interface ISmartObservationStore
    {
        /// <summary>Appends an observation and trims retention.</summary>
        void Append(SmartObservation observation);

        /// <summary>Latest successful snapshot observation for a device key.</summary>
        SmartObservation? GetLatestSuccessful(string deviceKey);

        /// <summary>
        /// Latest successful observation matching optional volume generation (replacement isolation).
        /// </summary>
        SmartObservation? GetLatestSuccessful(
            string deviceKey,
            string? volumeId,
            int? generation);

        /// <summary>All observations for a device key (newest last).</summary>
        IReadOnlyList<SmartObservation> GetHistory(string deviceKey);

        /// <summary>Marks prior observations stale for a device.</summary>
        void MarkStale(string deviceKey);
    }

    /// <summary>JSON file-backed observation store.</summary>
    public sealed class FileSmartObservationStore : ISmartObservationStore
    {
        /// <summary>Resolved history directory on the system volume.</summary>
        private readonly string _directory;
        /// <summary>Max observations retained per device key.</summary>
        private readonly int _retention;
        /// <summary>Serializes cache load/persist.</summary>
        private readonly Lock _sync = new();
        /// <summary>In-memory observation lists by device key.</summary>
        private readonly Dictionary<string, List<SmartObservation>> _cache = new(StringComparer.Ordinal);

        /// <summary>Compact camelCase JSON options for observation files.</summary>
        private static readonly JsonSerializerOptions JsonOptions = new()
        {
            WriteIndented = false,
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        };

        /// <summary>Creates a store under <see cref="StorageSmartOptions.HistoryDirectory"/>.</summary>
        public FileSmartObservationStore(IOptions<StorageSmartOptions> options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var configured = options.Value.HistoryDirectory.Trim();
            _directory = Path.IsPathRooted(configured)
                ? Path.GetFullPath(configured)
                : Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, configured));
            _retention = options.Value.ObservationRetention;
        }

        /// <summary>Test constructor.</summary>
        internal FileSmartObservationStore(string directory, int retention)
        {
            _directory = Path.GetFullPath(directory);
            _retention = retention;
        }

        /// <inheritdoc />
        public void Append(SmartObservation observation)
        {
            ArgumentNullException.ThrowIfNull(observation);
            lock (_sync)
            {
                var list = LoadLocked(observation.DeviceKey);
                list.Add(observation);
                while (list.Count > _retention)
                {
                    list.RemoveAt(0);
                }

                PersistLocked(observation.DeviceKey, list);
            }
        }

        /// <inheritdoc />
        public SmartObservation? GetLatestSuccessful(string deviceKey) =>
            GetLatestSuccessful(deviceKey, volumeId: null, generation: null);

        /// <inheritdoc />
        public SmartObservation? GetLatestSuccessful(
            string deviceKey,
            string? volumeId,
            int? generation)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            lock (_sync)
            {
                var list = LoadLocked(deviceKey);
                for (var i = list.Count - 1; i >= 0; i--)
                {
                    var item = list[i];
                    if (item.CollectionStatus != SmartCollectionStatus.Succeeded || item.Health is null)
                    {
                        continue;
                    }

                    if (generation is { } gen)
                    {
                        if (item.Generation is { } itemGen && itemGen != gen)
                        {
                            continue;
                        }

                        if (!string.IsNullOrWhiteSpace(volumeId)
                            && !string.IsNullOrWhiteSpace(item.VolumeId)
                            && !string.Equals(item.VolumeId, volumeId, StringComparison.Ordinal))
                        {
                            continue;
                        }
                    }

                    return item;
                }

                return null;
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<SmartObservation> GetHistory(string deviceKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            lock (_sync)
            {
                return LoadLocked(deviceKey).ToArray();
            }
        }

        /// <inheritdoc />
        public void MarkStale(string deviceKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            lock (_sync)
            {
                var list = LoadLocked(deviceKey);
                var changed = false;
                foreach (var item in list)
                {
                    if (!item.Stale)
                    {
                        item.Stale = true;
                        changed = true;
                    }
                }

                if (changed)
                {
                    PersistLocked(deviceKey, list);
                }
            }
        }

        /// <summary>Loads or returns the cached observation list (caller holds lock).</summary>
        /// <param name="deviceKey">History key.</param>
        /// <returns>Mutable list (never null).</returns>
        private List<SmartObservation> LoadLocked(string deviceKey)
        {
            if (_cache.TryGetValue(deviceKey, out var cached))
            {
                return cached;
            }

            var path = FilePath(deviceKey);
            if (!File.Exists(path))
            {
                var empty = new List<SmartObservation>();
                _cache[deviceKey] = empty;
                return empty;
            }

            try
            {
                var bytes = File.ReadAllBytes(path);
                var list = JsonSerializer.Deserialize<List<SmartObservation>>(bytes, JsonOptions) ?? [];
                // Corrupt or empty deserialize must not become a fabricated healthy baseline.
                _cache[deviceKey] = list;
                return list;
            }
            catch (JsonException)
            {
                var empty = new List<SmartObservation>();
                _cache[deviceKey] = empty;
                return empty;
            }
            catch (IOException)
            {
                var empty = new List<SmartObservation>();
                _cache[deviceKey] = empty;
                return empty;
            }
        }

        /// <summary>Atomically writes the observation list (caller holds lock).</summary>
        /// <param name="deviceKey">History key.</param>
        /// <param name="list">Observations to persist.</param>
        private void PersistLocked(string deviceKey, List<SmartObservation> list)
        {
            Directory.CreateDirectory(_directory);
            var path = FilePath(deviceKey);
            var payload = JsonSerializer.SerializeToUtf8Bytes(list, JsonOptions);
            var temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
            try
            {
                File.WriteAllBytes(temp, payload);
                File.Move(temp, path, overwrite: true);
            }
            finally
            {
                if (File.Exists(temp))
                {
                    try
                    {
                        File.Delete(temp);
                    }
                    catch (Exception)
                    {
                    }
                }
            }
        }

        /// <summary>Maps a device key to a hex-hashed JSON path under the history directory.</summary>
        /// <param name="deviceKey">History key.</param>
        /// <returns>Absolute file path.</returns>
        private string FilePath(string deviceKey)
        {
            var safe = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(
                System.Text.Encoding.UTF8.GetBytes(deviceKey)))[..32];
            return Path.Combine(_directory, safe + ".json");
        }
    }
}
