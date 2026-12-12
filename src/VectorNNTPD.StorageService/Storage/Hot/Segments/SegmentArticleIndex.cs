namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// In-process article index: <see cref="HashedMessageId"/> → <see cref="SegmentIndexEntry"/>.
    /// </summary>
    /// <remarks>
    /// Backed by <see cref="CompactArticleIndex"/> (open addressing, inline 32-byte keys). First
    /// successful <see cref="TryAdd"/> wins; later inserts of the same digest fail. Holds both
    /// published and live unpublished locators after startup loads SQLite into this structure.
    /// </remarks>
    internal sealed class SegmentArticleIndex
    {
        /// <summary>Underlying compact open-addressing table.</summary>
        private readonly CompactArticleIndex _map;

        /// <summary>Creates an empty index with a small default capacity.</summary>
        public SegmentArticleIndex()
            : this(new CompactArticleIndex())
        {
        }

        /// <summary>Creates an index pre-sized for approximately <paramref name="capacityHint"/> entries.</summary>
        public SegmentArticleIndex(int capacityHint)
            : this(new CompactArticleIndex(capacityHint))
        {
        }

        /// <summary>Wraps an existing compact table (startup atomic publish).</summary>
        public SegmentArticleIndex(CompactArticleIndex map)
        {
            ArgumentNullException.ThrowIfNull(map);
            _map = map;
        }

        /// <summary>Number of authoritative entries.</summary>
        public int Count => _map.Count;

        /// <summary>Underlying compact table (diagnostics / bulk load).</summary>
        internal CompactArticleIndex Compact => _map;

        /// <summary>Attempts to insert <paramref name="entry"/> for <paramref name="id"/>.</summary>
        public bool TryAdd(HashedMessageId id, SegmentIndexEntry entry) => _map.TryAdd(id, entry);

        /// <summary>Looks up an existing entry.</summary>
        public bool TryGet(HashedMessageId id, out SegmentIndexEntry entry) => _map.TryGet(id, out entry);

        /// <summary>True when <paramref name="id"/> is already indexed.</summary>
        public bool Contains(HashedMessageId id) => _map.Contains(id);

        /// <summary>Enumerates all entries (locked snapshot; for capacity accounting / tests).</summary>
        public IEnumerable<KeyValuePair<HashedMessageId, SegmentIndexEntry>> Enumerate() => _map.Enumerate();

        /// <summary>Clears the index (recovery rebuild / disabled-index scan only).</summary>
        public void Clear() => _map.Clear();

        /// <summary>
        /// Removes every index entry that references <paramref name="segmentId"/>.
        /// Prefer <see cref="RemoveKeys"/> when keys are already known.
        /// </summary>
        public int RemoveAllForSegment(uint segmentId, out long payloadBytesRemoved) =>
            _map.RemoveAllForSegment(segmentId, out payloadBytesRemoved);

        /// <summary>Removes the given keys.</summary>
        public int RemoveKeys(IReadOnlyList<HashedMessageId> keys, out long payloadBytesRemoved) =>
            _map.RemoveKeys(keys, out payloadBytesRemoved);

        /// <summary>Atomically replaces this index's table with <paramref name="source"/>'s table.</summary>
        public void PublishFrom(CompactArticleIndex source) => _map.LoadFrom(source);
    }
}
