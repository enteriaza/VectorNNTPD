namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Fixed-capacity segment buffer used for the active append target or a sealed dump-in-flight segment.
    /// Reference-counted so memory is not released while readers still hold a view.
    /// </summary>
    internal sealed class MemorySegmentBuffer
    {
        /// <summary>Outstanding memory reader leases (ARTICLE streams over this buffer).</summary>
        private int _readerRefs;
        /// <summary>1 while the dump/owner still holds exclusive release responsibility.</summary>
        private int _ownerHeld = 1;

        /// <summary>Creates a buffer with a pre-sized array (not grown).</summary>
        public MemorySegmentBuffer(int capacityBytes)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(capacityBytes, SegmentRecordFormat.SegmentHeaderSize + SegmentRecordFormat.RecordOverheadBytes);
            // Single LOH allocation per buffer lifetime; reused across segment generations.
            Data = GC.AllocateUninitializedArray<byte>(capacityBytes);
            Capacity = capacityBytes;
        }

        /// <summary>Underlying storage (full capacity).</summary>
        public byte[] Data { get; }

        /// <summary>Fixed capacity in octets.</summary>
        public int Capacity { get; }

        /// <summary>Segment id assigned for the current generation.</summary>
        public uint SegmentId { get; private set; }

        /// <summary>Octets of valid segment content (header + records).</summary>
        public int Used { get; private set; }

        /// <summary>Number of complete records appended in this generation.</summary>
        public int RecordCount { get; private set; }

        /// <summary>True when this buffer is sealed and awaiting / undergoing dump.</summary>
        public bool IsSealed { get; private set; }

        /// <summary>True when disk publication succeeded for this generation.</summary>
        public bool IsDiskPublished { get; private set; }

        /// <summary>Absolute published path when <see cref="IsDiskPublished"/>.</summary>
        public string? PublishedPath { get; private set; }

        /// <summary>Writable used-span for append.</summary>
        public Span<byte> FreeSpan => Data.AsSpan(Used);

        /// <summary>Readable used content.</summary>
        public ReadOnlySpan<byte> UsedSpan => Data.AsSpan(0, Used);

        /// <summary>Remaining capacity.</summary>
        public int Remaining => Capacity - Used;

        /// <summary>Prepares the buffer for a new segment generation (caller holds exclusive ownership).</summary>
        public void ResetForSegment(uint segmentId)
        {
            SegmentId = segmentId;
            Used = 0;
            RecordCount = 0;
            IsSealed = false;
            IsDiskPublished = false;
            PublishedPath = null;
            SegmentRecordFormat.WriteSegmentHeader(
                Data.AsSpan(0, SegmentRecordFormat.SegmentHeaderSize),
                segmentId,
                writerPartition: 0,
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            Used = SegmentRecordFormat.SegmentHeaderSize;
            Volatile.Write(ref _ownerHeld, 1);
        }

        /// <summary>Advances <see cref="Used"/> after a successful record append.</summary>
        public void CommitBytes(int byteCount, bool isNewRecord)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(byteCount);
            if (Used + byteCount > Capacity)
            {
                throw new InvalidOperationException("Segment buffer overflow.");
            }

            Used += byteCount;
            if (isNewRecord)
            {
                RecordCount++;
            }
        }

        /// <summary>Marks the buffer sealed (no further appends).</summary>
        public void Seal() => IsSealed = true;

        /// <summary>Records successful atomic disk publication.</summary>
        public void MarkDiskPublished(string absolutePath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(absolutePath);
            PublishedPath = absolutePath;
            IsDiskPublished = true;
        }

        /// <summary>Acquires a reader lease; returns false when the buffer is no longer memory-authoritative.</summary>
        public bool TryAddReaderRef()
        {
            while (true)
            {
                var current = Volatile.Read(ref _readerRefs);
                if (Volatile.Read(ref _ownerHeld) == 0 && IsDiskPublished)
                {
                    // Owner already released; prefer disk.
                    return false;
                }

                if (Interlocked.CompareExchange(ref _readerRefs, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        /// <summary>Releases a reader lease acquired via <see cref="TryAddReaderRef"/>.</summary>
        public void ReleaseReaderRef() => Interlocked.Decrement(ref _readerRefs);

        /// <summary>Current reader lease count.</summary>
        public int ReaderRefCount => Volatile.Read(ref _readerRefs);

        /// <summary>
        /// Drops owner hold after disk publish. Returns true when no readers remain and the buffer
        /// may be reused for the next generation.
        /// </summary>
        public bool TryReleaseOwner()
        {
            Volatile.Write(ref _ownerHeld, 0);
            return Volatile.Read(ref _readerRefs) == 0;
        }

        /// <summary>True when the buffer may be reset and reused (no owner, no readers).</summary>
        public bool CanReuse => Volatile.Read(ref _ownerHeld) == 0 && Volatile.Read(ref _readerRefs) == 0;

        /// <summary>Marks a newly constructed idle buffer as reusable (no active generation).</summary>
        public void MarkIdle()
        {
            SegmentId = 0;
            Used = 0;
            RecordCount = 0;
            IsSealed = false;
            IsDiskPublished = false;
            PublishedPath = null;
            Volatile.Write(ref _ownerHeld, 0);
        }

        /// <summary>Waits briefly until readers drain after owner release (used before reuse).</summary>
        public async ValueTask WaitForReadersAsync(CancellationToken cancellationToken)
        {
            var spins = 0;
            while (Volatile.Read(ref _readerRefs) > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                spins++;
                if (spins < 100)
                {
                    await Task.Yield();
                }
                else
                {
                    await Task.Delay(1, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        /// <summary>
        /// Waits until this buffer may be reset (owner released and no reader leases).
        /// Used when the peer buffer is still finishing dump release after the dump slot is free.
        /// </summary>
        /// <param name="cancellationToken">Wait cancellation.</param>
        /// <param name="onSpin">Optional per-spin probe (e.g. dump-fault check).</param>
        public async ValueTask WaitUntilReusableAsync(
            CancellationToken cancellationToken,
            Action? onSpin = null)
        {
            var spins = 0;
            while (!CanReuse)
            {
                cancellationToken.ThrowIfCancellationRequested();
                onSpin?.Invoke();
                spins++;
                if (spins < 100)
                {
                    await Task.Yield();
                }
                else
                {
                    await Task.Delay(1, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }
}
