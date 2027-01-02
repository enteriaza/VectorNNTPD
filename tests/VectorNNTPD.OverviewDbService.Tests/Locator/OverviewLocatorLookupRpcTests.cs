using System.Buffers.Binary;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorLookupRpcTests
    {
        [Fact]
        public void LookupRequest_RoundTripsExactMessageIdOctets()
        {
            var messageId = "<lookup-id@example.com>"u8.ToArray();
            var encoded = OverviewLocatorRpc.EncodeLookup(CreateRequest(messageId));
            var decoded = OverviewLocatorRpc.DecodeLookupRequest(encoded);
            Assert.Equal(OverviewLocatorRpc.OperationLookupMessageId, decoded.Operation);
            Assert.True(messageId.AsSpan().SequenceEqual(decoded.MessageId));
            Assert.Equal(OverviewLocatorRpc.OperationLookupMessageId, OverviewLocatorRpc.PeekOperation(encoded));
        }

        [Fact]
        public void LookupResponse_RoundTripsEmptyAndMultipleMemberships()
        {
            var messageId = "<lookup-found@example.com>"u8.ToArray();
            var empty = OverviewLocatorRpc.EncodeLookupResponse(new OverviewLocatorLookupResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.NotFound,
                ShardId = 3,
                Generation = 2,
                MessageId = messageId,
            });
            var decodedEmpty = OverviewLocatorRpc.DecodeLookupResponse(empty);
            Assert.Equal((byte)OverviewLocatorRpcStatus.NotFound, decodedEmpty.Status);
            Assert.Empty(decodedEmpty.Memberships);

            var found = OverviewLocatorRpc.EncodeLookupResponse(new OverviewLocatorLookupResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.Found,
                ShardId = 3,
                Generation = 2,
                MessageId = messageId,
                Memberships =
                [
                    new OverviewLocatorLookupMembership
                    {
                        Newsgroup = "alt.test"u8.ToArray(),
                        PartitionId = 21,
                        ArticleNumber = 4,
                    },
                    new OverviewLocatorLookupMembership
                    {
                        Newsgroup = "alt.binaries"u8.ToArray(),
                        PartitionId = 22,
                        ArticleNumber = 9,
                    },
                ],
            });
            var decodedFound = OverviewLocatorRpc.DecodeLookupResponse(found);
            Assert.Equal(2, decodedFound.Memberships.Length);
            Assert.Equal(9UL, decodedFound.Memberships[1].ArticleNumber);
            Assert.True(messageId.AsSpan().SequenceEqual(decodedFound.MessageId));
        }

        [Theory]
        [InlineData(OverviewDbLimits.MinMessageIdLength)]
        [InlineData(OverviewDbLimits.MaxMessageIdLength)]
        public void BoundaryMessageIdLengths_RoundTrip(int length)
        {
            var messageId = CreateMessageId(length);
            var decoded = OverviewLocatorRpc.DecodeLookupRequest(OverviewLocatorRpc.EncodeLookup(CreateRequest(messageId)));
            Assert.Equal(length, decoded.MessageId.Length);
        }

        [Fact]
        public void MaximumMembershipCount_RoundTrips()
        {
            var memberships = new OverviewLocatorLookupMembership[OverviewLocatorRpc.MaxLookupMemberships];
            for (var i = 0; i < memberships.Length; i++)
            {
                memberships[i] = new OverviewLocatorLookupMembership
                {
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes("alt.g" + i.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                    PartitionId = (ulong)(i + 1),
                    ArticleNumber = (ulong)(i + 1),
                };
            }

            var encoded = OverviewLocatorRpc.EncodeLookupResponse(new OverviewLocatorLookupResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.Found,
                ShardId = 1,
                Generation = 1,
                MessageId = "<max@example.com>"u8.ToArray(),
                Memberships = memberships,
            });
            Assert.Equal(OverviewLocatorRpc.MaxLookupMemberships, OverviewLocatorRpc.DecodeLookupResponse(encoded).Memberships.Length);
        }

        [Fact]
        public void OversizedMembershipCount_IsRejectedWithoutUnboundedAllocation()
        {
            var encoded = OverviewLocatorRpc.EncodeLookupResponse(new OverviewLocatorLookupResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.Found,
                ShardId = 1,
                Generation = 1,
                MessageId = "<count@example.com>"u8.ToArray(),
                Memberships =
                [
                    new OverviewLocatorLookupMembership
                    {
                        Newsgroup = "alt.test"u8.ToArray(),
                        PartitionId = 21,
                        ArticleNumber = 4,
                    },
                ],
            });
            var countOffset = FindMembershipCountOffset(encoded);
            BinaryPrimitives.WriteUInt16LittleEndian(encoded.AsSpan(countOffset, 2), (ushort)(OverviewLocatorRpc.MaxLookupMemberships + 1));
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeLookupResponse(encoded));
        }

        [Fact]
        public void UnsupportedOperationAndVersion_AreRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeLookup(CreateRequest("<op@example.com>"u8.ToArray()));
            encoded[6] = 3;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeLookupRequest(encoded));
            encoded[6] = OverviewLocatorRpc.OperationLookupMessageId;
            encoded[4] = 2;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.PeekOperation(encoded));
        }

        [Fact]
        public void TruncatedTrailingAndMalformedLookupFrames_AreRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeLookup(CreateRequest("<trunc@example.com>"u8.ToArray()));
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeLookupRequest(encoded.AsSpan(0, encoded.Length - 2).ToArray()));
            var trailing = new byte[encoded.Length + 1];
            encoded.CopyTo(trailing, 0);
            trailing[^1] = 1;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeLookupRequest(trailing));
            encoded[0] ^= 0xFF;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeLookupRequest(encoded));
        }

        [Fact]
        public void FoundWithoutMemberships_IsRejected()
        {
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.EncodeLookupResponse(new OverviewLocatorLookupResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.Found,
                ShardId = 1,
                Generation = 1,
                MessageId = "<empty-found@example.com>"u8.ToArray(),
            }));
        }

        private static OverviewLocatorLookupRequest CreateRequest(byte[] messageId) =>
            new()
            {
                Operation = OverviewLocatorRpc.OperationLookupMessageId,
                ShardId = 3,
                ServerId = 1,
                Generation = 1,
                BucketId = LocatorHash.BucketId(messageId),
                MessageId = messageId,
            };

        private static byte[] CreateMessageId(int length)
        {
            var inner = new string('a', length - 2);
            return System.Text.Encoding.ASCII.GetBytes("<" + inner + ">");
        }

        private static int FindMembershipCountOffset(byte[] encoded)
        {
            var offset = 4 + 2 + 1 + 8 + 8;
            var messageIdLength = BinaryPrimitives.ReadUInt32LittleEndian(encoded.AsSpan(offset, 4));
            return offset + 4 + (int)messageIdLength;
        }
    }
}
