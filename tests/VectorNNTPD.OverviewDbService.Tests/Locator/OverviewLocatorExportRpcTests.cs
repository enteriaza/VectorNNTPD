using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorExportRpcTests
    {
        [Fact]
        public void ExportRequest_RoundTripsPartitionAndContinuation()
        {
            var encoded = OverviewLocatorRpc.EncodeExport(new OverviewLocatorExportRequest
            {
                PartitionId = 21,
                ServerId = 1,
                Generation = 3,
                ContinuationIndex = 7,
            });
            var decoded = OverviewLocatorRpc.DecodeExportRequest(encoded);
            Assert.Equal(OverviewLocatorRpc.OperationExportMemberships, decoded.Operation);
            Assert.Equal(21UL, decoded.PartitionId);
            Assert.Equal(7U, decoded.ContinuationIndex);
        }

        [Fact]
        public void ExportResponse_RoundTripsExactOctets()
        {
            var encoded = OverviewLocatorRpc.EncodeExportResponse(new OverviewLocatorExportResponse
            {
                Status = (byte)OverviewLocatorRpcStatus.ExportComplete,
                PartitionId = 21,
                Generation = 2,
                LastCommittedLogSeq = 4,
                NextContinuationIndex = 1,
                Memberships =
                [
                    new OverviewLocatorExportMembership
                    {
                        Newsgroup = "alt.test"u8.ToArray(),
                        MessageId = "<export@example.com>"u8.ToArray(),
                        ArticleNumber = ulong.MaxValue,
                    },
                ],
            });
            var decoded = OverviewLocatorRpc.DecodeExportResponse(encoded);
            Assert.Equal((byte)OverviewLocatorRpcStatus.ExportComplete, decoded.Status);
            Assert.Equal(ulong.MaxValue, decoded.Memberships[0].ArticleNumber);
            Assert.True(decoded.Memberships[0].MessageId.AsSpan().SequenceEqual("<export@example.com>"u8));
        }

        [Fact]
        public void CopyShard_RemainsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeExport(new OverviewLocatorExportRequest { PartitionId = 21 });
            encoded[6] = 4;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeExportRequest(encoded));
        }
    }
}
