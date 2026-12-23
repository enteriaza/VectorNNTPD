using System.Collections.Concurrent;
using System.Text.Json;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Crash-oriented durable index for hot/cold segment locations under migration.
    /// </summary>
    internal sealed class HotSegmentMigrationIndex
    {
        /// <summary>JSON serialize options for the durable index file.</summary>
        private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

        /// <summary>Serialises mutate/load/persist against <see cref="_records"/>.</summary>
        private readonly object _gate = new();

        /// <summary>In-memory migration records keyed by segment id.</summary>
        private readonly ConcurrentDictionary<uint, HotSegmentMigrationRecord> _records = new();

        /// <summary>Absolute path of <c>hot-segment-migration-index.json</c> under the hot root.</summary>
        private readonly string _indexPath;

        /// <summary>Creates an index bound to <paramref name="hotRootDirectory"/> (file may not exist yet).</summary>
        /// <param name="hotRootDirectory">Absolute or relative hot store root.</param>
        public HotSegmentMigrationIndex(string hotRootDirectory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(hotRootDirectory);
            _indexPath = StorageRelativePath.CombineUnder(hotRootDirectory, "hot-segment-migration-index.json");
        }

        /// <summary>Absolute path of the durable JSON index file.</summary>
        public string IndexPath => _indexPath;

        /// <summary>Returns a clone of the record for <paramref name="segmentId"/> when present.</summary>
        /// <param name="segmentId">Segment to look up.</param>
        /// <param name="record">Cloned record when found.</param>
        /// <returns>True when a record exists.</returns>
        public bool TryGet(uint segmentId, out HotSegmentMigrationRecord record)
        {
            lock (_gate)
            {
                if (_records.TryGetValue(segmentId, out var existing))
                {
                    record = Clone(existing);
                    return true;
                }
            }

            record = null!;
            return false;
        }

        /// <summary>Returns clones of all records ordered by segment id.</summary>
        /// <returns>Snapshot array (never null).</returns>
        public HotSegmentMigrationRecord[] Snapshot()
        {
            lock (_gate)
            {
                return _records.Values.Select(Clone).OrderBy(r => r.SegmentId).ToArray();
            }
        }

        /// <summary>Inserts or replaces <paramref name="record"/> and atomically persists the JSON index.</summary>
        /// <param name="record">Migration location state to store (cloned).</param>
        public void Upsert(HotSegmentMigrationRecord record)
        {
            ArgumentNullException.ThrowIfNull(record);
            lock (_gate)
            {
                _records[record.SegmentId] = Clone(record);
                PersistUnlocked();
            }
        }

        /// <summary>Removes <paramref name="segmentId"/> when present and persists.</summary>
        /// <param name="segmentId">Segment to drop from the index.</param>
        public void Remove(uint segmentId)
        {
            lock (_gate)
            {
                if (_records.TryRemove(segmentId, out _))
                {
                    PersistUnlocked();
                }
            }
        }

        /// <summary>
        /// Replaces in-memory state from the durable JSON file when it exists; clears when absent.
        /// </summary>
        public void Load()
        {
            lock (_gate)
            {
                _records.Clear();
                if (!File.Exists(_indexPath))
                {
                    return;
                }

                var json = File.ReadAllText(_indexPath);
                var loaded = JsonSerializer.Deserialize<List<HotSegmentMigrationRecord>>(json, JsonOptions);
                if (loaded is null)
                {
                    return;
                }

                foreach (var r in loaded)
                {
                    _records[r.SegmentId] = r;
                }
            }
        }

        /// <summary>
        /// Writes all records to a temp file then replaces the index (caller holds <see cref="_gate"/>).
        /// </summary>
        private void PersistUnlocked()
        {
            var dir = Path.GetDirectoryName(_indexPath);
            if (!string.IsNullOrEmpty(dir))
            {
                Directory.CreateDirectory(dir);
            }

            var list = _records.Values.OrderBy(r => r.SegmentId).Select(Clone).ToList();
            var tmp = _indexPath + ".tmp";
            File.WriteAllText(tmp, JsonSerializer.Serialize(list, JsonOptions));
            File.Move(tmp, _indexPath, overwrite: true);
        }

        /// <summary>Deep-enough clone of mutable record properties for snapshot/upsert isolation.</summary>
        /// <param name="r">Source record.</param>
        /// <returns>New record instance with copied fields.</returns>
        private static HotSegmentMigrationRecord Clone(HotSegmentMigrationRecord r) =>
            new()
            {
                SegmentId = r.SegmentId,
                Tier = r.Tier,
                HotPath = r.HotPath,
                ColdPath = r.ColdPath,
                JbodVolumeId = r.JbodVolumeId,
                Length = r.Length,
            };
    }
}
