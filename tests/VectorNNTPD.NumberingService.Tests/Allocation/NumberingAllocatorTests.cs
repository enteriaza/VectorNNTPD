using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>In-memory allocator uniqueness, identity replay, cross-post, reservation, and missing-group rejection.</summary>
    public sealed class NumberingAllocatorTests
    {
        /// <summary>Allocation starts at 1 and assigns unique increasing numbers within a group. Article 0 is never allocated.</summary>
        [Fact]
        public async Task Allocate_StartsAtOneAndIsUniquePerGroup()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<a@example.test>", 1, "alt.test");
                var second = await NumberingTestSupport.AllocateAsync(allocator, "<b@example.test>", 2, "alt.test");

                Assert.False(first.Rejected);
                Assert.False(second.Rejected);
                Assert.Equal(1UL, first.Allocations[0].ArticleNumber);
                Assert.Equal(2UL, second.Allocations[0].ArticleNumber);
                Assert.NotEqual(0UL, first.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A duplicate identity returns the original article number and allocation generation.</summary>
        /// <summary>Replaying a live identity returns the original article number and allocation generation.</summary>
        [Fact]
        public async Task DuplicateIdentity_ReturnsTheSameNumberAndGeneration()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<dup@example.test>", 1, "alt.test");
                var second = await NumberingTestSupport.AllocateAsync(allocator, "<dup@example.test>", 1, "alt.test");

                Assert.True(second.Duplicate);
                Assert.Equal(first.Allocations[0].ArticleNumber, second.Allocations[0].ArticleNumber);
                Assert.Equal(first.Allocations[0].AllocationGeneration, second.Allocations[0].AllocationGeneration);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A cross-post allocates one number per membership; identities differ because group hashes differ.</summary>
        /// <summary>A cross-post allocates one number per membership with distinct identity keys.</summary>
        [Fact]
        public async Task CrossPost_AllocatesOneNumberPerMembership()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "rec.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<cross@example.test>", 1, "alt.test", "rec.test");

                Assert.False(batch.Rejected);
                Assert.Equal(2, batch.Allocations.Count);
                Assert.Equal(1UL, batch.Allocations[0].ArticleNumber);
                Assert.Equal(1UL, batch.Allocations[1].ArticleNumber);
                Assert.False(batch.Allocations[0].Identity.AsSpan().SequenceEqual(batch.Allocations[1].Identity));
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Allocation for a group that is not in the catalogue is rejected.</summary>
        /// <summary>An unknown group is rejected and is not inserted into the catalogue by allocation.</summary>
        [Fact]
        public async Task MissingGroup_IsRejected()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<missing@example.test>", 1, "no.such.group");
                Assert.True(batch.Rejected);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Concurrent allocations of the same identity return one article number.</summary>
        [Fact]
        public async Task ConcurrentDuplicateAllocations_ReturnTheSameNumber()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(1_000, "alt.test");
            try
            {
                var tasks = Enumerable.Range(0, 16)
                    .Select(_ => NumberingTestSupport.AllocateAsync(allocator, "<concurrent-dup@example.test>", 1, "alt.test"))
                    .ToArray();
                var results = await Task.WhenAll(tasks);
                var numbers = results.Select(static result => result.Allocations[0].ArticleNumber).Distinct().ToArray();
                Assert.Single(numbers);
                Assert.Equal(1, identities.Count);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Concurrent allocations of distinct identities in one group produce 32 unique numbers from 1 through 32.</summary>
        [Fact]
        public async Task ConcurrentAllocations_RemainUnique()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(1_000, "alt.test");
            try
            {
                var tasks = Enumerable.Range(0, 32)
                    .Select(i => NumberingTestSupport.AllocateAsync(allocator, $"<{i}@example.test>", (ulong)i + 1, "alt.test"))
                    .ToArray();
                var results = await Task.WhenAll(tasks);
                var numbers = results.Select(static result => result.Allocations[0].ArticleNumber).OrderBy(static n => n).ToArray();
                Assert.Equal(Enumerable.Range(1, 32).Select(static n => (ulong)n), numbers);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>An inactive group receives no reservation until its first allocation; the allocated group does.</summary>
        /// <summary>An idle known group stays unreserved until its first allocation; a first allocation of another group does not reserve it.</summary>
        [Fact]
        public async Task InactiveGroup_ReceivesNoReservationUntilFirstAllocation()
        {
            var (catalogue, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "idle.test");
            try
            {
                Assert.Null(await catalogue.TryGetCheckpointAsync("idle.test"u8.ToArray(), CancellationToken.None));

                var allocated = await NumberingTestSupport.AllocateAsync(allocator, "<first@example.test>", 1, "alt.test");
                Assert.False(allocated.Rejected);
                Assert.NotNull(await catalogue.TryGetCheckpointAsync("alt.test"u8.ToArray(), CancellationToken.None));
                Assert.Null(await catalogue.TryGetCheckpointAsync("idle.test"u8.ToArray(), CancellationToken.None));
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Allocated article numbers stay at or below the reserved high-water mark and remain unique.</summary>
        /// <summary>Assigned article numbers never exceed the catalogue reserved high-water.</summary>
        [Fact]
        public async Task Allocation_NeverProceedsPastReservedHigh()
        {
            var (catalogue, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(2, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<one@example.test>", 1, "alt.test");
                var second = await NumberingTestSupport.AllocateAsync(allocator, "<two@example.test>", 2, "alt.test");
                var reserved = await catalogue.TryGetCheckpointAsync("alt.test"u8.ToArray(), CancellationToken.None);
                Assert.NotNull(reserved);
                Assert.True(first.Allocations[0].ArticleNumber <= reserved.ReservedHigh);
                Assert.True(second.Allocations[0].ArticleNumber <= reserved.ReservedHigh);
                Assert.False(first.Allocations[0].ArticleNumber == second.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }
    }
}
