using System.Buffers.Binary;
using System.Net.Sockets;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorRpcTests
    {
        [Fact]
        public void UpsertConfirm_RoundTripsExactIdentityOctets()
        {
            var messageId = "<rpc-id@example.com>"u8.ToArray();
            var newsgroup = "alt.test"u8.ToArray();
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest(messageId, newsgroup));
            var decoded = OverviewLocatorRpc.DecodeRequest(encoded);
            Assert.Equal(OverviewLocatorRpc.OperationUpsertConfirm, decoded.Operation);
            Assert.True(messageId.AsSpan().SequenceEqual(decoded.MessageId));
            Assert.True(newsgroup.AsSpan().SequenceEqual(decoded.Newsgroup));
            Assert.Equal(21UL, decoded.PartitionId);
            Assert.Equal(4UL, decoded.ArticleNumber);
        }

        [Fact]
        public void Response_RoundTripsClassifiedStatus()
        {
            var encoded = OverviewLocatorRpc.EncodeResponse(new OverviewLocatorRpcResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.AlreadyPresent,
                ShardId = 3,
                Generation = 2,
                PartitionId = 21,
                ArticleNumber = 9,
            });
            var decoded = OverviewLocatorRpc.DecodeResponse(encoded);
            Assert.Equal((byte)OverviewLocatorRpcStatus.AlreadyPresent, decoded.Status);
            Assert.Equal(9UL, decoded.ArticleNumber);
        }

        [Theory]
        [InlineData(OverviewDbLimits.MinMessageIdLength)]
        [InlineData(OverviewDbLimits.MaxMessageIdLength)]
        public void BoundaryMessageIdLengths_RoundTrip(int length)
        {
            var messageId = CreateMessageId(length);
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest(messageId, "alt.test"u8.ToArray()));
            var decoded = OverviewLocatorRpc.DecodeRequest(encoded);
            Assert.Equal(length, decoded.MessageId.Length);
            Assert.True(messageId.AsSpan().SequenceEqual(decoded.MessageId));
        }

        [Fact]
        public void BoundaryNewsgroupLength_RoundTrips()
        {
            var newsgroup = CreateNewsgroup(OverviewDbLimits.MaxNewsgroupNameLength);
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<bound@example.com>"u8.ToArray(), newsgroup));
            var decoded = OverviewLocatorRpc.DecodeRequest(encoded);
            Assert.Equal(OverviewDbLimits.MaxNewsgroupNameLength, decoded.Newsgroup.Length);
        }

        [Fact]
        public void InvalidMagic_IsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<magic@example.com>"u8.ToArray(), "alt.test"u8.ToArray()));
            encoded[0] ^= 0xFF;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeRequest(encoded));
        }

        [Fact]
        public void InvalidVersion_IsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<ver@example.com>"u8.ToArray(), "alt.test"u8.ToArray()));
            encoded[4] = 2;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeRequest(encoded));
        }

        [Fact]
        public void UnsupportedOperation_IsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<op@example.com>"u8.ToArray(), "alt.test"u8.ToArray()));
            encoded[6] = OverviewLocatorRpc.OperationLookupMessageId;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeRequest(encoded));
        }

        [Fact]
        public void TruncatedFrame_IsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<trunc@example.com>"u8.ToArray(), "alt.test"u8.ToArray()));
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeRequest(encoded.AsSpan(0, encoded.Length - 3).ToArray()));
        }

        [Fact]
        public void TrailingBytes_AreRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<trail@example.com>"u8.ToArray(), "alt.test"u8.ToArray()));
            var trailing = new byte[encoded.Length + 1];
            encoded.CopyTo(trailing, 0);
            trailing[^1] = 1;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeRequest(trailing));
        }

        [Fact]
        public void OversizedMessageIdField_IsRejectedWithoutUnboundedAllocation()
        {
            var encoded = OverviewLocatorRpc.EncodeUpsertConfirm(CreateRequest("<size@example.com>"u8.ToArray(), "alt.test"u8.ToArray()));
            var oversized = (byte[])encoded.Clone();
            var lengthOffset = FindMessageIdLengthOffset(encoded);
            BinaryPrimitives.WriteUInt32LittleEndian(oversized.AsSpan(lengthOffset, 4), (uint)OverviewDbLimits.MaxMessageIdLength + 1);
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeRequest(oversized));
        }

        [Fact]
        public void InvalidResponseStatus_IsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeResponse(new OverviewLocatorRpcResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.Durable,
                ShardId = 1,
                Generation = 1,
                PartitionId = 21,
                ArticleNumber = 1,
            });
            encoded[6] = 99;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeResponse(encoded));
        }

        [Fact]
        public async Task ReadFrame_RejectsOversizedLengthPrefix()
        {
            await using var stream = new MemoryStream();
            var prefix = new byte[4];
            BinaryPrimitives.WriteUInt32LittleEndian(prefix, (uint)OverviewLocatorRpc.MaxFrameBytes + 1);
            await stream.WriteAsync(prefix);
            stream.Position = 0;
            await Assert.ThrowsAsync<InvalidOperationException>(
                () => OverviewLocatorRpc.ReadFrameAsync(stream, CancellationToken.None));
        }

        [Fact]
        public async Task ReadFrame_CancellationAndConnectionLoss_FailClosed()
        {
            await using var stream = new MemoryStream();
            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => OverviewLocatorRpc.ReadFrameAsync(stream, cts.Token));

            var listener = new TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            var accept = listener.AcceptTcpClientAsync();
            using var client = new TcpClient();
            await client.ConnectAsync(System.Net.IPAddress.Loopback, port);
            using var accepted = await accept;
            accepted.Close();
            await using var clientStream = client.GetStream();
            await Assert.ThrowsAsync<IOException>(
                () => OverviewLocatorRpc.ReadFrameAsync(clientStream, CancellationToken.None));
            listener.Stop();
        }

        private static OverviewLocatorRpcRequest CreateRequest(byte[] messageId, byte[] newsgroup) =>
            new()
            {
                Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                ShardId = 3,
                ServerId = 1,
                Generation = 1,
                BucketId = LocatorHash.BucketId(messageId),
                MessageId = messageId,
                Newsgroup = newsgroup,
                PartitionId = 21,
                ArticleNumber = 4,
            };

        private static byte[] CreateMessageId(int length)
        {
            var inner = new string('a', length - 2);
            return System.Text.Encoding.ASCII.GetBytes("<" + inner + ">");
        }

        private static byte[] CreateNewsgroup(int length)
        {
            var chars = new char[length];
            for (var i = 0; i < length; i++)
            {
                chars[i] = i % 16 == 15 && i != length - 1 ? '.' : 'a';
            }

            if (chars[^1] == '.')
            {
                chars[^1] = 'a';
            }

            return System.Text.Encoding.ASCII.GetBytes(chars);
        }

        private static int FindMessageIdLengthOffset(byte[] encoded)
        {
            var offset = 4 + 2 + 1 + 8 + 4 + 8 + 2;
            return offset;
        }
    }
}
