using System.Collections.Concurrent;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Concurrent in-process index: <see cref="HashedMessageId"/> → <see cref="SegmentIndexEntry"/>.
    /// First successful <see cref="TryAdd"/> wins; later inserts of the same digest fail.
    /// </summary>
    internal sealed class SegmentArticleIndex
    {
        private readonly ConcurrentDictionary<HashedMessageId, SegmentIndexEntry> _map = new();

        /// <summary>Number of authoritative entries.</summary>
        public int Count => _map.Count;

        /// <summary>Attempts to insert <paramref name="entry"/> for <paramref name="id"/>.</summary>
        public bool TryAdd(HashedMessageId id, SegmentIndexEntry entry) => _map.TryAdd(id, entry);

        /// <summary>Looks up an existing entry.</summary>
        public bool TryGet(HashedMessageId id, out SegmentIndexEntry entry) => _map.TryGetValue(id, out entry);

        /// <summary>True when <paramref name="id"/> is already indexed.</summary>
        public bool Contains(HashedMessageId id) => _map.ContainsKey(id);

        /// <summary>Enumerates all entries (snapshot-unsafe; for capacity accounting only).</summary>
        public IEnumerable<KeyValuePair<HashedMessageId, SegmentIndexEntry>> Enumerate() => _map;

        /// <summary>Clears the index (recovery rebuild only).</summary>
        public void Clear() => _map.Clear();

        /// <summary>
        /// Removes every index entry that references <paramref name="segmentId"/>.
        /// Returns the number of entries removed and summed payload lengths.
        /// </summary>
        public int RemoveAllForSegment(uint segmentId, out long payloadBytesRemoved)
        {
            payloadBytesRemoved = 0;
            var removed = 0;
            foreach (var pair in _map)
            {
                if (pair.Value.SegmentId != segmentId)
                {
                    continue;
                }

                if (_map.TryRemove(pair.Key, out var entry))
                {
                    removed++;
                    payloadBytesRemoved += entry.PayloadLength;
                }
            }

            return removed;
        }
    }
}
