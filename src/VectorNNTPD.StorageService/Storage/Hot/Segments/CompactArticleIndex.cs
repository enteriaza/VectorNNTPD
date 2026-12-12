using System.Buffers.Binary;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Compact open-addressing article index: inline 32-byte BLAKE3 keys + packed locators.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Designed for hundreds of millions of published articles. Each occupied slot is a contiguous
    /// value-type entry (no per-article managed objects). Mutations take a process-wide write lock;
    /// lookups are lock-free against stable slots (writers publish occupancy after writing the
    /// payload; tombstones are used on delete).
    /// </para>
    /// <para>
    /// Record offsets are stored as <see cref="uint"/> — sufficient for the configured max segment
    /// capacity (<see cref="MemoryDumpSegmentOptions.DefaultSegmentCapacityBytes"/> = 512 MiB).
    /// </para>
    /// </remarks>
    internal sealed class CompactArticleIndex
    {
        /// <summary>Empty slot.</summary>
        private const byte StateEmpty = 0;

        /// <summary>Occupied slot.</summary>
        private const byte StateOccupied = 1;

        /// <summary>Deleted slot (keeps probe chains intact).</summary>
        private const byte StateTombstone = 2;

        /// <summary>Target maximum load factor before grow.</summary>
        private const double MaxLoadFactor = 0.70;

        /// <summary>Serialises all mutating index operations.</summary>
        private readonly object _writeGate = new();
        /// <summary>Open-addressing bucket array (stable under lock-free readers via volatile publish).</summary>
        private Slot[] _slots;
        /// <summary>Occupied entry count.</summary>
        private int _count;
        /// <summary>Occupied plus tombstone count (load-factor numerator).</summary>
        private int _used; // occupied + tombstone

        /// <summary>Creates an empty index with a small initial capacity.</summary>
        public CompactArticleIndex()
            : this(capacityHint: 16)
        {
        }

        /// <summary>
        /// Creates an index pre-sized for approximately <paramref name="capacityHint"/> entries
        /// (bucket count ≈ ceil(hint / <see cref="MaxLoadFactor"/>), rounded up to a multiple of 64).
        /// </summary>
        public CompactArticleIndex(int capacityHint)
        {
            var buckets = ComputeBucketCount(capacityHint);
            _slots = new Slot[buckets];
        }

        /// <summary>Occupied entry count.</summary>
        public int Count => Volatile.Read(ref _count);

        /// <summary>Current bucket array length (power of two).</summary>
        public int BucketCount => _slots.Length;

        /// <summary>Raw slot struct size used by the bucket array.</summary>
        public static int SlotSizeBytes => Unsafe.SizeOf<Slot>();

        /// <summary>
        /// Steady-state bytes for the bucket array alone at the current size
        /// (excludes object header / sync block).
        /// </summary>
        public long BucketArrayBytes => (long)_slots.Length * SlotSizeBytes;

        /// <summary>Attempts to insert; first-wins.</summary>
        public bool TryAdd(HashedMessageId id, SegmentIndexEntry entry)
        {
            if (entry.RecordOffset < 0 || entry.RecordOffset > uint.MaxValue)
            {
                throw new ArgumentOutOfRangeException(nameof(entry), "RecordOffset exceeds compact index range.");
            }

            lock (_writeGate)
            {
                EnsureCapacityForInsert_NoLock();
                return TryInsert_NoLock(id, entry.SegmentId, (uint)entry.RecordOffset, entry.PayloadLength);
            }
        }

        /// <summary>Looks up an entry (lock-free).</summary>
        public bool TryGet(HashedMessageId id, out SegmentIndexEntry entry)
        {
            var slots = Volatile.Read(ref _slots);
            var len = slots.Length;
            var i = StartIndex(id.GetHashCode(), len);
            var dig = DigestLanes.From(id);

            for (var probe = 0; probe < len; probe++)
            {
                ref var slot = ref slots[i];
                var state = Volatile.Read(ref slot.State);
                if (state == StateEmpty)
                {
                    entry = default;
                    return false;
                }

                if (state == StateOccupied
                    && slot.W0 == dig.W0
                    && slot.W1 == dig.W1
                    && slot.W2 == dig.W2
                    && slot.W3 == dig.W3)
                {
                    entry = new SegmentIndexEntry(slot.SegmentId, slot.RecordOffset, slot.PayloadLength);
                    return true;
                }

                i++;
                if (i == len)
                {
                    i = 0;
                }
            }

            entry = default;
            return false;
        }

        /// <summary>True when the digest is present.</summary>
        public bool Contains(HashedMessageId id) => TryGet(id, out _);

        /// <summary>Removes one key if present.</summary>
        public bool TryRemove(HashedMessageId id, out SegmentIndexEntry entry)
        {
            lock (_writeGate)
            {
                var slots = _slots;
                var len = slots.Length;
                var i = StartIndex(id.GetHashCode(), len);
                var dig = DigestLanes.From(id);
                for (var probe = 0; probe < len; probe++)
                {
                    ref var slot = ref slots[i];
                    if (slot.State == StateEmpty)
                    {
                        entry = default;
                        return false;
                    }

                    if (slot.State == StateOccupied
                        && slot.W0 == dig.W0
                        && slot.W1 == dig.W1
                        && slot.W2 == dig.W2
                        && slot.W3 == dig.W3)
                    {
                        entry = new SegmentIndexEntry(slot.SegmentId, slot.RecordOffset, slot.PayloadLength);
                        slot.State = StateTombstone;
                        slot.W0 = slot.W1 = slot.W2 = slot.W3 = 0;
                        slot.SegmentId = 0;
                        slot.RecordOffset = 0;
                        slot.PayloadLength = 0;
                        _count--;
                        return true;
                    }

                    i++;
                    if (i == len)
                    {
                        i = 0;
                    }
                }

                entry = default;
                return false;
            }
        }

        /// <summary>
        /// Removes every entry whose segment id matches. Prefer
        /// <see cref="RemoveKeys"/> when keys are known (avoids full table scan).
        /// </summary>
        public int RemoveAllForSegment(uint segmentId, out long payloadBytesRemoved)
        {
            payloadBytesRemoved = 0;
            var removed = 0;
            lock (_writeGate)
            {
                var slots = _slots;
                for (var i = 0; i < slots.Length; i++)
                {
                    ref var slot = ref slots[i];
                    if (slot.State != StateOccupied || slot.SegmentId != segmentId)
                    {
                        continue;
                    }

                    payloadBytesRemoved += slot.PayloadLength;
                    slot.State = StateTombstone;
                    slot.W0 = slot.W1 = slot.W2 = slot.W3 = 0;
                    slot.SegmentId = 0;
                    slot.RecordOffset = 0;
                    slot.PayloadLength = 0;
                    _count--;
                    removed++;
                }
            }

            return removed;
        }

        /// <summary>Removes the supplied keys (first-wins map; missing keys ignored).</summary>
        public int RemoveKeys(IReadOnlyList<HashedMessageId> keys, out long payloadBytesRemoved)
        {
            ArgumentNullException.ThrowIfNull(keys);
            payloadBytesRemoved = 0;
            var removed = 0;
            for (var i = 0; i < keys.Count; i++)
            {
                if (TryRemove(keys[i], out var entry))
                {
                    removed++;
                    payloadBytesRemoved += entry.PayloadLength;
                }
            }

            return removed;
        }

        /// <summary>Clears all entries (keeps current bucket capacity).</summary>
        public void Clear()
        {
            lock (_writeGate)
            {
                Array.Clear(_slots);
                _count = 0;
                _used = 0;
            }
        }

        /// <summary>
        /// Replaces contents by streaming inserts under a single write lock. Used for atomic
        /// startup publication after SQLite load into a builder instance.
        /// </summary>
        public void LoadFrom(CompactArticleIndex source)
        {
            ArgumentNullException.ThrowIfNull(source);
            lock (_writeGate)
            {
                lock (source._writeGate)
                {
                    _slots = source._slots;
                    _count = source._count;
                    _used = source._used;
                    // Detach source so it cannot mutate the published array.
                    source._slots = new Slot[16];
                    source._count = 0;
                    source._used = 0;
                }
            }
        }

        /// <summary>Bulk-loads entries without per-call locking (caller must own exclusive access).</summary>
        public int BulkTryAddUnlocked(HashedMessageId id, uint segmentId, uint recordOffset, int payloadLength)
        {
            EnsureCapacityForInsert_NoLock();
            return TryInsert_NoLock(id, segmentId, recordOffset, payloadLength) ? 1 : 0;
        }

        /// <summary>Acquires the write gate for exclusive bulk load.</summary>
        public void EnterWriteLock() => Monitor.Enter(_writeGate);

        /// <summary>Releases the write gate.</summary>
        public void ExitWriteLock() => Monitor.Exit(_writeGate);

        /// <summary>Enumerates occupied entries (takes a write lock; for accounting/tests).</summary>
        public IEnumerable<KeyValuePair<HashedMessageId, SegmentIndexEntry>> Enumerate()
        {
            lock (_writeGate)
            {
                var snapshot = new List<KeyValuePair<HashedMessageId, SegmentIndexEntry>>(_count);
                foreach (ref readonly var slot in _slots.AsSpan())
                {
                    if (slot.State != StateOccupied)
                    {
                        continue;
                    }

                    var key = DigestLanes.ToHashedMessageId(slot.W0, slot.W1, slot.W2, slot.W3);
                    snapshot.Add(new KeyValuePair<HashedMessageId, SegmentIndexEntry>(
                        key,
                        new SegmentIndexEntry(slot.SegmentId, slot.RecordOffset, slot.PayloadLength)));
                }

                return snapshot;
            }
        }

        /// <summary>Estimates bucket bytes required for <paramref name="articleCount"/> at MaxLoadFactor.</summary>
        public static long EstimateBucketArrayBytes(long articleCount)
        {
            if (articleCount < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(articleCount));
            }

            if (articleCount == 0)
            {
                return 16L * SlotSizeBytes;
            }

            var needed = (long)Math.Ceiling(articleCount / MaxLoadFactor);
            var buckets = AlignBucketCount(Math.Max(16, needed));
            if (buckets > int.MaxValue)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(articleCount),
                    "Article count requires more buckets than a single .NET array supports.");
            }

            return buckets * SlotSizeBytes;
        }

        /// <summary>Inserts under the write lock without capacity checks; returns false on duplicate.</summary>
        private bool TryInsert_NoLock(HashedMessageId id, uint segmentId, uint recordOffset, int payloadLength)
        {
            var slots = _slots;
            var len = slots.Length;
            var i = StartIndex(id.GetHashCode(), len);
            var dig = DigestLanes.From(id);
            var firstTomb = -1;

            for (var probe = 0; probe < len; probe++)
            {
                ref var slot = ref slots[i];
                if (slot.State == StateOccupied)
                {
                    if (slot.W0 == dig.W0 && slot.W1 == dig.W1 && slot.W2 == dig.W2 && slot.W3 == dig.W3)
                    {
                        return false;
                    }
                }
                else if (slot.State == StateTombstone)
                {
                    if (firstTomb < 0)
                    {
                        firstTomb = i;
                    }
                }
                else
                {
                    var dest = firstTomb >= 0 ? firstTomb : i;
                    ref var target = ref slots[dest];
                    target.W0 = dig.W0;
                    target.W1 = dig.W1;
                    target.W2 = dig.W2;
                    target.W3 = dig.W3;
                    target.SegmentId = segmentId;
                    target.RecordOffset = recordOffset;
                    target.PayloadLength = payloadLength;
                    Volatile.Write(ref target.State, StateOccupied);
                    if (firstTomb < 0)
                    {
                        _used++;
                    }

                    _count++;
                    return true;
                }

                i++;
                if (i == len)
                {
                    i = 0;
                }
            }

            if (firstTomb >= 0)
            {
                ref var target = ref slots[firstTomb];
                target.W0 = dig.W0;
                target.W1 = dig.W1;
                target.W2 = dig.W2;
                target.W3 = dig.W3;
                target.SegmentId = segmentId;
                target.RecordOffset = recordOffset;
                target.PayloadLength = payloadLength;
                Volatile.Write(ref target.State, StateOccupied);
                _count++;
                return true;
            }

            throw new InvalidOperationException("Compact article index is full.");
        }

        /// <summary>Grows the table when load factor would exceed <see cref="MaxLoadFactor"/>.</summary>
        private void EnsureCapacityForInsert_NoLock()
        {
            if (_used + 1 <= (int)(_slots.Length * MaxLoadFactor))
            {
                return;
            }

            Grow_NoLock();
        }

        /// <summary>Allocates a larger bucket array and rehashes occupied slots (write lock held).</summary>
        private void Grow_NoLock()
        {
            var old = _slots;
            var nextLen = old.Length < 16 ? 32 : checked(old.Length * 2);
            if (nextLen <= 0)
            {
                throw new InvalidOperationException("Compact article index cannot grow further.");
            }

            _slots = new Slot[nextLen];
            _count = 0;
            _used = 0;
            foreach (ref readonly var slot in old.AsSpan())
            {
                if (slot.State != StateOccupied)
                {
                    continue;
                }

                var key = DigestLanes.ToHashedMessageId(slot.W0, slot.W1, slot.W2, slot.W3);
                if (!TryInsert_NoLock(key, slot.SegmentId, slot.RecordOffset, slot.PayloadLength))
                {
                    throw new UnreachableException("Rehash collision on grow.");
                }
            }
        }

        /// <summary>Computes initial bucket count from a capacity hint and max load factor.</summary>
        private static int ComputeBucketCount(int capacityHint)
        {
            var hint = Math.Max(16, capacityHint);
            var needed = (long)Math.Ceiling(hint / MaxLoadFactor);
            var aligned = AlignBucketCount(needed);
            if (aligned > int.MaxValue)
            {
                throw new ArgumentOutOfRangeException(nameof(capacityHint), "Requested capacity exceeds array limits.");
            }

            return (int)aligned;
        }

        /// <summary>Rounds needed bucket count up to a multiple of 64.</summary>
        private static long AlignBucketCount(long needed)
        {
            if (needed < 16)
            {
                return 16;
            }

            // Round up to a multiple of 64 for predictable sizing without power-of-two waste.
            return (needed + 63) & ~63L;
        }
        /// <summary>Maps a hash to the starting probe index for a table of <paramref name="length"/>.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int StartIndex(int hash, int length)
        {
            unchecked
            {
                var x = (uint)hash;
                x ^= x >> 16;
                x *= 0x7feb352dU;
                x ^= x >> 15;
                x *= 0x846ca68bU;
                x ^= x >> 16;
                return (int)(x % (uint)length);
            }
        }

        /// <summary>One open-addressing slot (inline key + packed locator).</summary>
        [StructLayout(LayoutKind.Sequential, Pack = 1)]
        internal struct Slot
        {
            /// <summary>BLAKE3 digest lanes 0..7 (little-endian).</summary>
            public ulong W0;
            /// <summary>BLAKE3 digest lanes 8..15.</summary>
            public ulong W1;
            /// <summary>BLAKE3 digest lanes 16..23.</summary>
            public ulong W2;
            /// <summary>BLAKE3 digest lanes 24..31.</summary>
            public ulong W3;
            /// <summary>Published segment id.</summary>
            public uint SegmentId;
            /// <summary>Record byte offset within the segment (compact uint range).</summary>
            public uint RecordOffset;
            /// <summary>Stuffed payload length.</summary>
            public int PayloadLength;
            /// <summary>Empty / occupied / tombstone state byte.</summary>
            public byte State;
            /// <summary>Padding for alignment.</summary>
            public byte Pad0;
            /// <summary>Padding for alignment.</summary>
            public byte Pad1;
            /// <summary>Padding for alignment.</summary>
            public byte Pad2;
        }

        /// <summary>Four little-endian ulong lanes of a 32-byte BLAKE3 digest for probe compare.</summary>
        private readonly struct DigestLanes
        {
            /// <summary>Digest octets 0..7.</summary>
            public readonly ulong W0;
            /// <summary>Digest octets 8..15.</summary>
            public readonly ulong W1;
            /// <summary>Digest octets 16..23.</summary>
            public readonly ulong W2;
            /// <summary>Digest octets 24..31.</summary>
            public readonly ulong W3;

            /// <summary>Creates lanes from four ulongs.</summary>
            private DigestLanes(ulong w0, ulong w1, ulong w2, ulong w3)
            {
                W0 = w0;
                W1 = w1;
                W2 = w2;
                W3 = w3;
            }

            /// <summary>Splits a <see cref="HashedMessageId"/> into four ulong lanes.</summary>
            /// <param name="id">Article key digest.</param>
            /// <returns>Lane tuple for probe equality.</returns>
            public static DigestLanes From(HashedMessageId id)
            {
                Span<byte> dig = stackalloc byte[HashedMessageId.Length];
                id.CopyTo(dig);
                return new DigestLanes(
                    BinaryPrimitives.ReadUInt64LittleEndian(dig),
                    BinaryPrimitives.ReadUInt64LittleEndian(dig[8..]),
                    BinaryPrimitives.ReadUInt64LittleEndian(dig[16..]),
                    BinaryPrimitives.ReadUInt64LittleEndian(dig[24..]));
            }

            /// <summary>Reconstructs a <see cref="HashedMessageId"/> from four ulong lanes.</summary>
            public static HashedMessageId ToHashedMessageId(ulong w0, ulong w1, ulong w2, ulong w3)
            {
                Span<byte> dig = stackalloc byte[HashedMessageId.Length];
                BinaryPrimitives.WriteUInt64LittleEndian(dig, w0);
                BinaryPrimitives.WriteUInt64LittleEndian(dig[8..], w1);
                BinaryPrimitives.WriteUInt64LittleEndian(dig[16..], w2);
                BinaryPrimitives.WriteUInt64LittleEndian(dig[24..], w3);
                return HashedMessageId.FromDigest(dig);
            }
        }
    }
}
