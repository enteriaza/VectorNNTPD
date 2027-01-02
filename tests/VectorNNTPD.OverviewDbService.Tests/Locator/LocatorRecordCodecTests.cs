using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorRecordCodecTests
    {
        [Fact]
        public void RoundTrip_PreservesEveryFieldIncludingCaseAndUnsignedBoundaries()
        {
            var messageId = "<Phase1@Example.COM>"u8.ToArray();
            var newsgroup = "alt.test"u8.ToArray();
            var reference = new LocatorMembershipReference(messageId, newsgroup, ulong.MaxValue, (ulong)long.MaxValue + 1);
            Span<byte> payload = stackalloc byte[LocatorLimits.MaxPayloadBytes];
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryEncodePayload(reference, payload, out var payloadBytes));
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryDecodePayload(payload[..payloadBytes], out var decoded));
            Assert.NotNull(decoded);
            Assert.Equal(messageId, decoded.MessageId);
            Assert.Equal(newsgroup, decoded.Newsgroup);
            Assert.Equal(ulong.MaxValue, decoded.PartitionId);
            Assert.Equal((ulong)long.MaxValue + 1, decoded.ArticleNumber);

            var maxArticle = new LocatorMembershipReference(messageId, newsgroup, 3, ulong.MaxValue);
            Span<byte> frame = stackalloc byte[LocatorLimits.FramePrefixBytes + LocatorLimits.MaxPayloadBytes];
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryEncodeFrame(maxArticle, frame, out var frameBytes));
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryDecodeFrame(frame[..frameBytes], out var framed));
            Assert.NotNull(framed);
            Assert.Equal(ulong.MaxValue, framed.ArticleNumber);
            Assert.Equal("<Phase1@Example.COM>"u8.ToArray(), framed.MessageId);
        }

        [Fact]
        public void MinimumAndMaximumLengths_RoundTrip()
        {
            var minMessageId = "<a@b>"u8.ToArray();
            var minGroup = "a"u8.ToArray();
            Assert.Equal(5, minMessageId.Length);
            var min = new LocatorMembershipReference(minMessageId, minGroup, 1, 1);
            RoundTrip(min);

            var maxMessageId = new byte[OverviewDbLimits.MaxMessageIdLength];
            maxMessageId[0] = (byte)'<';
            maxMessageId[^1] = (byte)'>';
            for (var i = 1; i < maxMessageId.Length - 1; i++)
            {
                maxMessageId[i] = (byte)'a';
            }

            var maxGroup = new byte[OverviewDbLimits.MaxNewsgroupNameLength];
            Array.Fill(maxGroup, (byte)'a');
            RoundTrip(new LocatorMembershipReference(maxMessageId, maxGroup, 1, ulong.MaxValue));
        }

        [Fact]
        public void InvalidLengthsVersionsKindsAndCrc_AreRejected()
        {
            Assert.Equal(ContractError.InvalidField, LocatorRecordCodec.Validate("<ab>"u8, "alt.test"u8, 1, 1));
            Assert.Equal(ContractError.InvalidField, LocatorRecordCodec.Validate("<ok@example.com>"u8, "Alt.Test"u8, 1, 1));
            Assert.Equal(ContractError.InvalidField, LocatorRecordCodec.Validate("<ok@example.com>"u8, "alt.test"u8, 0, 1));
            Assert.Equal(ContractError.InvalidField, LocatorRecordCodec.Validate("<ok@example.com>"u8, "alt.test"u8, 1, 0));

            var reference = new LocatorMembershipReference("<ok@example.com>"u8.ToArray(), "alt.test"u8.ToArray(), 3, 10);
            var frame = new byte[LocatorLimits.FramePrefixBytes + LocatorLimits.MaxPayloadBytes];
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryEncodeFrame(reference, frame, out var written));

            Assert.Equal(ContractError.Truncated, LocatorRecordCodec.TryDecodeFrame(frame.AsSpan(0, 3), out _));
            Assert.Equal(ContractError.Truncated, LocatorRecordCodec.TryDecodePayload(frame.AsSpan(LocatorLimits.FramePrefixBytes, 10), out _));

            var badCrc = frame.AsSpan(0, written).ToArray();
            badCrc[^1] ^= 0xFF;
            Assert.Equal(ContractError.ChecksumMismatch, LocatorRecordCodec.TryDecodeFrame(badCrc, out _));

            var badVersion = frame.AsSpan(0, written).ToArray();
            badVersion[LocatorLimits.FramePrefixBytes] = 2;
            RewriteCrc(badVersion);
            Assert.Equal(ContractError.UnsupportedVersion, LocatorRecordCodec.TryDecodeFrame(badVersion, out _));

            var badKind = frame.AsSpan(0, written).ToArray();
            badKind[LocatorLimits.FramePrefixBytes + 2] = LocatorLimits.MembershipReferenceReplacedKind;
            RewriteCrc(badKind);
            Assert.Equal(ContractError.InvalidField, LocatorRecordCodec.TryDecodeFrame(badKind, out _));

            var badLength = frame.AsSpan(0, written).ToArray();
            badLength[LocatorLimits.FramePrefixBytes + 3] = 4;
            RewriteCrc(badLength);
            Assert.Equal(ContractError.InvalidLength, LocatorRecordCodec.TryDecodeFrame(badLength, out _));
        }

        private static void RoundTrip(LocatorMembershipReference reference)
        {
            Span<byte> frame = stackalloc byte[LocatorLimits.FramePrefixBytes + LocatorLimits.MaxPayloadBytes];
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryEncodeFrame(reference, frame, out var written));
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryDecodeFrame(frame[..written], out var decoded));
            Assert.NotNull(decoded);
            Assert.True(reference.Equals(decoded));
        }

        private static void RewriteCrc(byte[] frame)
        {
            var payloadLength = BitConverter.ToUInt32(frame, 0);
            var crc = Crc32C.Compute(frame.AsSpan(LocatorLimits.FramePrefixBytes, (int)payloadLength));
            BitConverter.TryWriteBytes(frame.AsSpan(4, 4), crc);
        }
    }
}
