using System.Collections.Concurrent;
using System.Text.Json;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Crash-oriented durable index for hot/cold segment locations under migration.
    /// </summary>
    internal sealed class HotSegmentMigrationIndex
    {
        private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

        private readonly object _gate = new();
        private readonly ConcurrentDictionary<uint, HotSegmentMigrationRecord> _records = new();
        private readonly string _indexPath;

        public HotSegmentMigrationIndex(string hotRootDirectory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(hotRootDirectory);
            _indexPath = Path.Combine(hotRootDirectory, "hot-segment-migration-index.json");
        }

        public string IndexPath => _indexPath;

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

        public HotSegmentMigrationRecord[] Snapshot()
        {
            lock (_gate)
            {
                return _records.Values.Select(Clone).OrderBy(r => r.SegmentId).ToArray();
            }
        }

        public void Upsert(HotSegmentMigrationRecord record)
        {
            ArgumentNullException.ThrowIfNull(record);
            lock (_gate)
            {
                _records[record.SegmentId] = Clone(record);
                PersistUnlocked();
            }
        }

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
