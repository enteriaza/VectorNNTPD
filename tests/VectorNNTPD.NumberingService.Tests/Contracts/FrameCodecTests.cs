using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Contracts
{
    /// <summary>CRC-32C and NMIB/NMRB/NMOB/NMCB codec contracts.</summary>
    public sealed class FrameCodecTests
    {
        /// <summary>CRC-32C of the Castagnoli check string matches <c>0xE3069283</c>.</summary>
        [Fact]
        public void Crc32C_MatchesCastagnoliCheckValue()
        {
            Assert.Equal(0xE3069283u, Crc32C.Compute("123456789"u8));
        }

        /// <summary>NMIB decode returns the overview payload unchanged.</summary>
        [Fact]
        public void Nmib_RoundTripsUnchangedOverviewPayload()
        {
            var payload = NumberingTestSupport.EncodeOverview("<nmib@example.test>", 1, "alt.test");
            var body = NumberingTestSupport.EncodeNmib("reply.test", "<nmib@example.test>", 1, "alt.test");
            Assert.True(NmibCodec.TryDecode(body, 2_097_152, out var batch, out var error), error);
            Assert.NotNull(batch);
            Assert.Single(batch.Records);
            Assert.True(batch.Records[0].IsValid);
            Assert.Equal(payload, batch.Records[0].OverviewPayload.ToArray());
        }

        /// <summary>
        /// An invalid NMIB record stays in the decoded batch with <c>IsValid</c> false; the valid sibling remains valid.
        /// </summary>
        [Fact]
        public void Nmib_InvalidRecord_DoesNotDiscardTheBatch()
        {
            var valid = NumberingTestSupport.EncodeOverview("<good@example.test>", 1, "alt.test");
            var invalid = NumberingTestSupport.EncodeOverview("<bad@example.test>", 2, "alt.test");
            invalid[20] ^= 0xFF;
            var body = NmibCodec.Encode(
                1,
                [
                    new NmibRecord { ProducerId = 1, ProducerSeq = 1, ReplyKey = "reply.test"u8.ToArray(), OverviewPayload = valid },
                    new NmibRecord { ProducerId = 1, ProducerSeq = 2, ReplyKey = "reply.test"u8.ToArray(), OverviewPayload = invalid },
                ]);
            Assert.True(NmibCodec.TryDecode(body, 2_097_152, out var batch, out var error), error);
            Assert.NotNull(batch);
            Assert.True(batch.Records[0].IsValid);
            Assert.False(batch.Records[1].IsValid);
        }

        /// <summary>A flipped NMIB CRC trailer causes decode to fail.</summary>
        [Fact]
        public void Nmib_RejectsCrcMismatch()
        {
            var body = NumberingTestSupport.EncodeNmib("reply.test", "<nmib@example.test>", 1, "alt.test");
            body[^1] ^= 0xFF;
            Assert.False(NmibCodec.TryDecode(body, 2_097_152, out _, out _));
        }

        /// <summary>NMRB round-trips group octets and article number needed to construct <c>Xref</c>.</summary>
        [Fact]
        public void Nmrb_RoundTripsMembershipsSufficientForXref()
        {
            var body = NmrbCodec.Encode(
                1,
                [
                    new NmrbRecord
                    {
                        ProducerId = 1,
                        ProducerSeq = 1,
                        Status = NmrbStatus.Allocated,
                        RejectReason = [],
                        Memberships =
                        [
                            new NmrbMembership
                            {
                                GroupOctets = "alt.test"u8.ToArray(),
                                ArticleNumber = 1,
                                AllocationGeneration = 1,
                                OwnerGeneration = 1,
                            },
                        ],
                    },
                ]);
            Assert.True(NmrbCodec.TryDecode(body, 2_097_152, out var batch, out var error), error);
            Assert.NotNull(batch);
            Assert.Equal(1UL, batch.Records[0].Memberships[0].ArticleNumber);
            Assert.Equal("alt.test"u8.ToArray(), batch.Records[0].Memberships[0].GroupOctets);
        }

        /// <summary>NMOB encode rejects article number 0, which is a watermark value and is never allocated.</summary>
        [Fact]
        public void Nmob_RejectsArticleNumberZero()
        {
            Assert.Throws<InvalidOperationException>(() => NmobCodec.Encode(
                1,
                [
                    new NmobRecord
                    {
                        OwnerGeneration = 1,
                        AllocationGeneration = 1,
                        ArticleNumber = 0,
                        GroupHash = new byte[32],
                        MessageIdHash = new byte[32],
                        GroupOctets = "alt.test"u8.ToArray(),
                        OverviewPayload = NumberingTestSupport.EncodeOverview("<zero@example.test>", 1, "alt.test"),
                    },
                ]));
        }

        /// <summary>NMCB round-trips a duplicate-identity callback and the stored article number.</summary>
        [Fact]
        public void Nmcb_RoundTripsDuplicateIdentity()
        {
            var frame = new NmcbFrame
            {
                EventKind = NmcbEventKind.DuplicateIdentity,
                Flags = 1,
                AvailabilityVersion = 1,
                OwnerGeneration = 1,
                AllocationGeneration = 2,
                ArticleNumber = 7,
                PreviousAllocationGeneration = 0,
                StoredGeneration = 1,
                AvailableHigh = 7,
                GroupHash = new byte[32],
                MessageIdHash = new byte[32],
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = new byte[32],
                GroupOctets = "alt.test"u8.ToArray(),
                MessageIdOctets = "<dup@example.test>"u8.ToArray(),
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = "<dup@example.test>"u8.ToArray(),
            };
            var body = NmcbCodec.Encode(1, [frame]);
            Assert.True(NmcbCodec.TryDecode(body, 2_097_152, out var batch, out var error), error);
            Assert.NotNull(batch);
            Assert.Equal(NmcbEventKind.DuplicateIdentity, batch.Records[0].EventKind);
            Assert.Equal(7UL, batch.Records[0].ArticleNumber);
        }
    }
}
