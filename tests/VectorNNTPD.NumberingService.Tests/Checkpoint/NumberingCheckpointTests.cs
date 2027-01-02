using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Checkpoint
{
    /// <summary>
    /// Checkpoint durability, truncated-tail handling, CRC failure, and recovery abandonment.
    /// </summary>
    public sealed class NumberingCheckpointTests
    {
        /// <summary>
        /// A durable checkpoint round-trips, and a truncated tail is discarded without treating the partition as corrupt.
        /// </summary>
        [Fact]
        public void Checkpoint_RoundTripsAndDiscardsTruncatedTail()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var store = new NumberingCheckpointStore(directory, 256);
            var record = CreateRecord(nextArticle: 3, reservedHigh: 100, allocatedHigh: 2);
            store.Append(record);
            File.AppendAllBytes(Path.Combine(directory, "checkpoints", "part-" + store.Partition(record.GroupHash).ToString("D3")), [1, 2, 3]);

            var loaded = store.LoadLatest(out var corrupt);
            Assert.Equal(0, corrupt);
            Assert.True(loaded.TryGetValue(Convert.ToHexString(record.GroupHash), out var decoded));
            Assert.Equal(3UL, decoded.NextArticle);
            Assert.Equal(2UL, decoded.AllocatedHigh);
        }

        /// <summary>
        /// Missing checkpoint state abandons the reserved range and resumes at <c>reserved_high + 1</c>.
        /// </summary>
        [Fact]
        public void Recovery_AbandonsUntrustedRangeAndResumesAboveReservedHigh()
        {
            var allocator = new AllocatorCheckpoint
            {
                GroupOctets = "alt.test"u8.ToArray(),
                GroupHash = HashGroup(),
                ReservedHigh = 100,
                AllocatedHigh = 0,
                PublishedHigh = 0,
                AvailableHigh = 0,
                NextAllocationGeneration = 1,
                AvailabilityVersion = 0,
                NextRangeSize = 100,
            };
            var recovered = NumberingRecovery.Recover([allocator], new Dictionary<string, CheckpointRecord>(), 7, 1);
            Assert.Single(recovered);
            Assert.Equal(101UL, recovered[0].NextArticle);
            Assert.Equal(100UL, recovered[0].AllocatedHigh);
        }

        /// <summary>
        /// A checkpoint that matches durable allocator identity, reserved high-water, and a contiguous cursor resumes the stored next article.
        /// </summary>
        [Fact]
        public void Recovery_ResumesTrustworthyCheckpoint()
        {
            var hash = HashGroup();
            var allocator = new AllocatorCheckpoint
            {
                GroupOctets = "alt.test"u8.ToArray(),
                GroupHash = hash,
                ReservedHigh = 100,
                AllocatedHigh = 0,
                PublishedHigh = 0,
                AvailableHigh = 0,
                NextAllocationGeneration = 1,
                AvailabilityVersion = 0,
                NextRangeSize = 100,
            };
            var checkpoint = CreateRecord(nextArticle: 4, reservedHigh: 100, allocatedHigh: 3);
            var recovered = NumberingRecovery.Recover(
                [allocator],
                new Dictionary<string, CheckpointRecord> { [Convert.ToHexString(hash)] = checkpoint },
                7,
                1);
            Assert.Equal(4UL, recovered[0].NextArticle);
            Assert.Equal(3UL, recovered[0].AllocatedHigh);
        }

        /// <summary>
        /// A trustworthy checkpoint that lags durable membership cannot reuse the later exposed article number.
        /// </summary>
        [Fact]
        public void Recovery_RaisesCursorWhenMembershipIsAheadOfStaleCheckpoint()
        {
            var hash = HashGroup();
            var allocator = CreateAllocator(hash, reservedHigh: 100);
            var checkpoint = CreateRecord(nextArticle: 2, reservedHigh: 100, allocatedHigh: 1);
            var recovered = NumberingRecovery.Recover(
                [allocator],
                new Dictionary<string, CheckpointRecord> { [Convert.ToHexString(hash)] = checkpoint },
                7,
                1);
            NumberingRecovery.RaiseCursorsFromMembership(
                recovered,
                new Dictionary<string, ulong>(StringComparer.Ordinal)
                {
                    [Convert.ToHexString(allocator.GroupOctets)] = 2,
                });
            Assert.Equal(3UL, recovered[0].NextArticle);
            Assert.Equal(2UL, recovered[0].AllocatedHigh);
        }

        /// <summary>
        /// An abandoned reservation whose allocated high-water is already past membership is not rewound.
        /// </summary>
        [Fact]
        public void Recovery_DoesNotRewindAbandonedRangeBelowMembership()
        {
            var hash = HashGroup();
            var allocator = CreateAllocator(hash, reservedHigh: 100);
            var recovered = NumberingRecovery.Recover([allocator], new Dictionary<string, CheckpointRecord>(), 7, 1);
            NumberingRecovery.RaiseCursorsFromMembership(
                recovered,
                new Dictionary<string, ulong>(StringComparer.Ordinal)
                {
                    [Convert.ToHexString(allocator.GroupOctets)] = 2,
                });
            Assert.Equal(101UL, recovered[0].NextArticle);
            Assert.Equal(100UL, recovered[0].AllocatedHigh);
        }

        /// <summary>
        /// Membership that claims an article number beyond the durable reservation fails closed.
        /// </summary>
        [Fact]
        public void Recovery_FailsWhenMembershipExceedsReservedHigh()
        {
            var hash = HashGroup();
            var allocator = CreateAllocator(hash, reservedHigh: 100);
            var checkpoint = CreateRecord(nextArticle: 2, reservedHigh: 100, allocatedHigh: 1);
            var recovered = NumberingRecovery.Recover(
                [allocator],
                new Dictionary<string, CheckpointRecord> { [Convert.ToHexString(hash)] = checkpoint },
                7,
                1);
            var error = Assert.Throws<InvalidOperationException>(() =>
                NumberingRecovery.RaiseCursorsFromMembership(
                    recovered,
                    new Dictionary<string, ulong>(StringComparer.Ordinal)
                    {
                        [Convert.ToHexString(allocator.GroupOctets)] = 101,
                    }));
            Assert.Contains("reservation", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// A corrupted MANIFEST CRC makes every partition untrusted so recovery cannot resume from disk.
        /// </summary>
        [Fact]
        public void ManifestCrcFailure_TreatsCheckpointSetAsUntrusted()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var store = new NumberingCheckpointStore(directory, 256);
            var record = CreateRecord(nextArticle: 2, reservedHigh: 100, allocatedHigh: 1);
            store.Append(record);
            var manifest = Path.Combine(directory, "checkpoints", "MANIFEST");
            var bytes = File.ReadAllBytes(manifest);
            bytes[^1] ^= 0xFF;
            File.WriteAllBytes(manifest, bytes);

            var reopened = new NumberingCheckpointStore(directory, 256);
            var loaded = reopened.LoadLatest(out var corrupt);
            Assert.Equal(256, corrupt);
            Assert.Empty(loaded);
        }

        /// <summary>
        /// A corrupted partition CRC yields no records from that partition and counts it as corrupt.
        /// </summary>
        [Fact]
        public void CrcFailure_TreatsPartitionAsMissing()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var store = new NumberingCheckpointStore(directory, 256);
            var record = CreateRecord(nextArticle: 2, reservedHigh: 100, allocatedHigh: 1);
            store.Append(record);
            var path = Path.Combine(directory, "checkpoints", "part-" + store.Partition(record.GroupHash).ToString("D3"));
            var bytes = File.ReadAllBytes(path);
            bytes[^1] ^= 0xFF;
            File.WriteAllBytes(path, bytes);

            var loaded = store.LoadLatest(out var corrupt);
            Assert.Equal(1, corrupt);
            Assert.Empty(loaded);
        }

        /// <summary>Builds a durable allocator row for <c>alt.test</c>.</summary>
        /// <param name="hash">32-byte group hash.</param>
        /// <param name="reservedHigh">Reserved high-water mark.</param>
        /// <returns>An allocator checkpoint with empty availability watermarks.</returns>
        private static AllocatorCheckpoint CreateAllocator(byte[] hash, ulong reservedHigh) =>
            new()
            {
                GroupOctets = "alt.test"u8.ToArray(),
                GroupHash = hash,
                ReservedHigh = reservedHigh,
                AllocatedHigh = 0,
                PublishedHigh = 0,
                AvailableHigh = 0,
                NextAllocationGeneration = 1,
                AvailabilityVersion = 0,
                NextRangeSize = reservedHigh,
            };

        /// <summary>Builds a checkpoint record for <c>alt.test</c> at owner generation 7.</summary>
        /// <param name="nextArticle">Next article cursor stored in the checkpoint.</param>
        /// <param name="reservedHigh">Reserved high-water mark.</param>
        /// <param name="allocatedHigh">Allocated high-water mark.</param>
        /// <returns>A checkpoint record with empty availability watermarks.</returns>
        private static CheckpointRecord CreateRecord(ulong nextArticle, ulong reservedHigh, ulong allocatedHigh) =>
            new()
            {
                GroupHash = HashGroup(),
                GroupOctets = "alt.test"u8.ToArray(),
                NextArticle = nextArticle,
                ReservedHigh = reservedHigh,
                AllocatedHigh = allocatedHigh,
                NextAllocationGeneration = allocatedHigh + 1,
                OwnerGeneration = 7,
                AvailableHigh = 0,
                AvailabilityVersion = 0,
                CheckpointUnixMs = 1,
            };

        /// <summary>Hashes <c>alt.test</c> with the numbering group-hash function.</summary>
        /// <returns>A 32-byte group hash.</returns>
        private static byte[] HashGroup()
        {
            var hash = new byte[32];
            NumberingIdentity.HashGroup("alt.test"u8, hash);
            return hash;
        }
    }
}
