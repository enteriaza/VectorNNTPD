using System.Text;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Callbacks;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Callbacks
{
    /// <summary>Callback apply confirmation and empty-group snapshot availability.</summary>
    public sealed class NumberingCallbackApplierTests
    {
        /// <summary>
        /// A committed callback confirms the current allocation generation. Applying the same callback again is idempotent.
        /// </summary>
        [Fact]
        public async Task CommittedCallback_ConfirmsCurrentGeneration_AndDuplicateIsIdempotent()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<cb@example.test>", 1, "alt.test");
                var allocation = batch.Allocations[0];
                var applier = new NumberingCallbackApplier(allocator, identities);

                Span<byte> groupHash = stackalloc byte[32];
                Span<byte> messageHash = stackalloc byte[32];
                NumberingIdentity.HashGroup("alt.test"u8, groupHash);
                NumberingIdentity.HashMessageId("<cb@example.test>"u8, messageHash);
                var callback = new NmcbFrame
                {
                    EventKind = NmcbEventKind.Committed,
                    Flags = 1,
                    AvailabilityVersion = 1,
                    OwnerGeneration = allocation.OwnerGeneration,
                    AllocationGeneration = allocation.AllocationGeneration,
                    ArticleNumber = allocation.ArticleNumber,
                    PreviousAllocationGeneration = 0,
                    StoredGeneration = 0,
                    AvailableHigh = 1,
                    GroupHash = groupHash.ToArray(),
                    MessageIdHash = messageHash.ToArray(),
                    PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                    StoredMessageIdHash = NmcbCodec.EmptyHash(),
                    GroupOctets = "alt.test"u8.ToArray(),
                    MessageIdOctets = "<cb@example.test>"u8.ToArray(),
                    PreviousMessageIdOctets = [],
                    StoredMessageIdOctets = [],
                };

                var first = applier.Apply(callback);
                Assert.True(first.Confirmed);
                Assert.True(first.FirstConfirmed);
                var second = applier.Apply(callback);
                Assert.True(second.Confirmed);
                Assert.False(second.FirstConfirmed);
                Assert.True(applier.TryApply(callback));
                Assert.True(identities.TryGet(allocation.Identity, allocation.GroupOctets, allocation.MessageIdOctets, out var confirmed));
                Assert.Equal(allocation.ArticleNumber, confirmed!.ArticleNumber);
                Assert.Equal(AllocationState.Confirmed, confirmed.State);
                var group = allocator.TryGetGroupByHash(groupHash);
                Assert.NotNull(group);
                Assert.Equal(1UL, group.AvailableHigh);
                Assert.Equal(1UL, group.AvailabilityVersion);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// An empty-group snapshot with availability version 0 does not prevent the first committed callback
        /// from raising available high and availability version to 1.
        /// </summary>
        [Fact]
        public async Task EmptySnapshotVersionZero_DoesNotBlockFirstCommittedAvailability()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            var batch = await NumberingTestSupport.AllocateAsync(allocator, "<cb-empty@example.test>", 1, "alt.test");
            var allocation = batch.Allocations[0];
            var applier = new NumberingCallbackApplier(allocator, identities);
            Span<byte> groupHash = stackalloc byte[32];
            Span<byte> messageHash = stackalloc byte[32];
            NumberingIdentity.HashGroup("alt.test"u8, groupHash);
            NumberingIdentity.HashMessageId("<cb-empty@example.test>"u8, messageHash);

            Assert.True(applier.TryApply(CreateFrame(NmcbEventKind.GroupSnapshot, 0, 0, allocation, groupHash, messageHash, "<cb-empty@example.test>")));
            var group = allocator.TryGetGroupByHash(groupHash);
            Assert.NotNull(group);
            Assert.Equal(0UL, group.AvailabilityVersion);
            Assert.Equal(0UL, group.AvailableHigh);

            Assert.True(applier.TryApply(CreateFrame(NmcbEventKind.Committed, 1, 1, allocation, groupHash, messageHash, "<cb-empty@example.test>")));
            group = allocator.TryGetGroupByHash(groupHash);
            Assert.NotNull(group);
            Assert.Equal(1UL, group.AvailableHigh);
            Assert.Equal(1UL, group.AvailabilityVersion);
            Assert.True(identities.TryGet(allocation.Identity, allocation.GroupOctets, allocation.MessageIdOctets, out var confirmed));
            Assert.Equal(allocation.ArticleNumber, confirmed!.ArticleNumber);
            identities.Dispose();
        }

        /// <summary>Builds one NMCB frame for <c>alt.test</c> from an allocation.</summary>
        /// <param name="kind">Callback event kind.</param>
        /// <param name="availabilityVersion">Availability version encoded on the frame.</param>
        /// <param name="availableHigh">Available high-water encoded on the frame.</param>
        /// <param name="allocation">Live allocation whose generations and article number are copied.</param>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <param name="messageHash">32-byte Message-ID hash.</param>
        /// <param name="messageId">ASCII Message-ID including brackets.</param>
        /// <returns>A populated NMCB frame.</returns>
        private static NmcbFrame CreateFrame(
            NmcbEventKind kind,
            ulong availabilityVersion,
            ulong availableHigh,
            AllocationRecord allocation,
            ReadOnlySpan<byte> groupHash,
            ReadOnlySpan<byte> messageHash,
            string messageId) =>
            new()
            {
                EventKind = kind,
                Flags = availableHigh == 0 ? (byte)0 : (byte)1,
                AvailabilityVersion = availabilityVersion,
                OwnerGeneration = allocation.OwnerGeneration,
                AllocationGeneration = allocation.AllocationGeneration,
                ArticleNumber = kind == NmcbEventKind.GroupSnapshot ? 0UL : allocation.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = 0,
                AvailableHigh = availableHigh,
                GroupHash = groupHash.ToArray(),
                MessageIdHash = kind == NmcbEventKind.GroupSnapshot ? NmcbCodec.EmptyHash() : messageHash.ToArray(),
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = NmcbCodec.EmptyHash(),
                GroupOctets = "alt.test"u8.ToArray(),
                MessageIdOctets = kind == NmcbEventKind.GroupSnapshot ? [] : Encoding.ASCII.GetBytes(messageId),
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = [],
            };
    }
}
