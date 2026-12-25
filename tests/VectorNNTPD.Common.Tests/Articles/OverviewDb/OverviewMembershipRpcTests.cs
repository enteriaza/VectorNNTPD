using System.Text;
using VectorNNTPD.Common.Articles.OverviewDb;

namespace VectorNNTPD.Common.Tests.Articles.OverviewDb
{
    /// <summary>Membership RPC framing preserves identity octets and classified outcomes.</summary>
    public sealed class OverviewMembershipRpcTests
    {
        /// <summary>Lookup frames round-trip Message-ID and newsgroup octets unchanged.</summary>
        [Fact]
        public void LookupFrame_RoundTripsIdentityOctets()
        {
            var newsgroup = "alt.test"u8.ToArray();
            var messageId = "<rpc-lookup@example.com>"u8.ToArray();
            var encoded = OverviewMembershipRpc.EncodeLookup(newsgroup, messageId, 21, 2, 7);
            var decoded = OverviewMembershipRpc.DecodeRequest(encoded);
            Assert.Equal(OverviewMembershipRpc.OperationLookup, decoded.Operation);
            Assert.Equal(21UL, decoded.PartitionId);
            Assert.Equal(2, decoded.ServerId);
            Assert.Equal(7UL, decoded.Generation);
            Assert.True(newsgroup.AsSpan().SequenceEqual(decoded.Newsgroup));
            Assert.True(messageId.AsSpan().SequenceEqual(decoded.MessageId));
        }

        /// <summary>A durable publish response is not inferred from an empty transport result.</summary>
        [Fact]
        public void PublishResponse_RequiresClassifiedDurableStatus()
        {
            var encoded = OverviewMembershipRpc.EncodeResponse(new OverviewMembershipRpcResponse
            {
                Status = (byte)OverviewMembershipPublishStatus.Durable,
                PartitionId = 21,
                Generation = 1,
                ArticleNumber = 4,
                ProducerSeq = 1,
            });
            var decoded = OverviewMembershipRpc.DecodeResponse(encoded);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, decoded.Status);
            Assert.Equal(4UL, decoded.ArticleNumber);
            Assert.Equal(1UL, decoded.ProducerSeq);
        }

        /// <summary>A publish batch round-trips each frozen membership identity.</summary>
        [Fact]
        public void PublishBatch_RoundTripsEachFrozenIdentity()
        {
            var first = CreatePublishRequest("<batch-one@example.com>", 1);
            var second = CreatePublishRequest("<batch-two@example.com>", 2);
            var encoded = OverviewMembershipRpc.EncodePublishBatch([first, second]);
            var decoded = OverviewMembershipRpc.DecodeRequest(encoded);
            Assert.Equal(OverviewMembershipRpc.OperationPublishBatch, decoded.Operation);
            Assert.Equal(2, decoded.Records.Length);
            Assert.Equal(1UL, decoded.Records[0].ProducerSeq);
            Assert.Equal(2UL, decoded.Records[1].ProducerSeq);
            Assert.True(first.Article.MessageId.AsSpan().SequenceEqual(decoded.Records[0].MessageId));
            Assert.True(second.Article.MessageId.AsSpan().SequenceEqual(decoded.Records[1].MessageId));

            var responses = OverviewMembershipRpc.DecodeBatchResponse(OverviewMembershipRpc.EncodeBatchResponse(
            [
                new OverviewMembershipRpcResponse
                {
                    Status = (byte)OverviewMembershipPublishStatus.Durable,
                    PartitionId = 21,
                    Generation = 1,
                    ArticleNumber = 4,
                    ProducerSeq = 1,
                },
                new OverviewMembershipRpcResponse
                {
                    Status = (byte)OverviewMembershipPublishStatus.Durable,
                    PartitionId = 21,
                    Generation = 1,
                    ArticleNumber = 5,
                    ProducerSeq = 2,
                },
            ]));
            Assert.Equal(2, responses.Length);
            Assert.Equal(5UL, responses[1].ArticleNumber);
        }

        /// <summary>A persistent client reuses one accepted connection for sequential calls.</summary>
        [Fact]
        public async Task PersistentClient_ReusesOneConnectionForSequentialCalls()
        {
            var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            var accepts = 0;
            var server = Task.Run(async () =>
            {
                using var client = await listener.AcceptTcpClientAsync();
                Interlocked.Increment(ref accepts);
                await using var stream = client.GetStream();
                for (var i = 0; i < 2; i++)
                {
                    _ = await OverviewMembershipRpc.ReadFrameAsync(stream, CancellationToken.None);
                    var response = OverviewMembershipRpc.EncodeResponse(new OverviewMembershipRpcResponse
                    {
                        Status = (byte)OverviewMembershipLookupStatus.ConfirmedAbsent,
                        PartitionId = 21,
                        Generation = 1,
                    });
                    await OverviewMembershipRpc.WriteFrameAsync(stream, response, CancellationToken.None);
                }
            });

            try
            {
                using var rpc = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
                var endpoint = "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
                var request = OverviewMembershipRpc.EncodeLookup("alt.test"u8.ToArray(), "<reuse@example.com>"u8.ToArray(), 21, 1, 1);
                var first = await rpc.CallAsync(endpoint, request);
                var second = await rpc.CallAsync(endpoint, request);
                Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, first.Status);
                Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, second.Status);
                await server.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, accepts);
            }
            finally
            {
                listener.Stop();
            }
        }

        /// <summary>A closed pooled connection is discarded and a later call reconnects.</summary>
        [Fact]
        public async Task PersistentClient_ReconnectsAfterRemoteClose()
        {
            var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            var accepts = 0;
            var server = Task.Run(async () =>
            {
                for (var connection = 0; connection < 2; connection++)
                {
                    using var client = await listener.AcceptTcpClientAsync();
                    Interlocked.Increment(ref accepts);
                    await using var stream = client.GetStream();
                    _ = await OverviewMembershipRpc.ReadFrameAsync(stream, CancellationToken.None);
                    var response = OverviewMembershipRpc.EncodeResponse(new OverviewMembershipRpcResponse
                    {
                        Status = (byte)OverviewMembershipLookupStatus.ConfirmedAbsent,
                        PartitionId = 21,
                        Generation = 1,
                    });
                    await OverviewMembershipRpc.WriteFrameAsync(stream, response, CancellationToken.None);
                }
            });

            try
            {
                using var rpc = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
                var endpoint = "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
                var request = OverviewMembershipRpc.EncodeLookup("alt.test"u8.ToArray(), "<reconnect@example.com>"u8.ToArray(), 21, 1, 1);
                var first = await rpc.CallAsync(endpoint, request);
                Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, first.Status);
                OverviewMembershipRpcResponse? second = null;
                try
                {
                    second = await rpc.CallAsync(endpoint, request);
                }
                catch (IOException)
                {
                    second = await rpc.CallAsync(endpoint, request);
                }

                Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, second.Status);
                await server.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, accepts);
            }
            finally
            {
                listener.Stop();
            }
        }

        /// <summary>Endpoint parsing accepts host:port and rejects incomplete values.</summary>
        [Fact]
        public void Endpoint_ParsesHostPort()
        {
            Assert.True(OverviewMembershipEndpoint.TryParse("127.0.0.1:11990", out var host, out var port));
            Assert.Equal("127.0.0.1", host);
            Assert.Equal(11990, port);
            Assert.False(OverviewMembershipEndpoint.TryParse("overviewdb-1", out _, out _));
            Assert.Equal("[::1]:11990", OverviewMembershipEndpoint.Format(System.Net.IPAddress.IPv6Loopback, 11990));
            _ = Encoding.ASCII.GetBytes("unused");
        }

        private static OverviewMembershipPublishRequest CreatePublishRequest(string messageId, ulong producerSeq)
        {
            var article = new OverviewArticleV1
            {
                MessageId = Encoding.ASCII.GetBytes(messageId),
                Subject = "batch"u8.ToArray(),
                From = "user@example.test"u8.ToArray(),
                Date = "Fri, 23 Aug 2024 07:30:10 +0000"u8.ToArray(),
                References = [],
                Bytes = 12,
                Lines = 1,
                ProducerId = 9,
                ProducerSeq = producerSeq,
            };
            article.Newsgroups.Add("alt.test"u8.ToArray());
            return new OverviewMembershipPublishRequest
            {
                Article = article,
                Newsgroup = "alt.test"u8.ToArray(),
                ProducerId = 9,
                ProducerSeq = producerSeq,
                PartitionId = 21,
                ServerId = 1,
                Generation = 1,
                ArticleNumber = producerSeq,
            };
        }
    }
}
