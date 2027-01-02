using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorMoveRpcTests
    {
        [Fact]
        public void MoveApply_RoundTripsExactOctetsAndFullArticleNumber()
        {
            var encoded = OverviewLocatorRpc.EncodeMoveRequest(new OverviewLocatorMoveRpcRequest
            {
                Operation = OverviewLocatorRpc.OperationMoveApply,
                MovementId = 7,
                ShardId = 1,
                ServerId = 1,
                Generation = 1,
                Memberships =
                [
                    new OverviewLocatorMoveMembership
                    {
                        Newsgroup = "alt.test"u8.ToArray(),
                        MessageId = "<Case@Id@example.com>"u8.ToArray(),
                        PartitionId = 9,
                        ArticleNumber = ulong.MaxValue,
                    },
                ],
            });
            var decoded = OverviewLocatorRpc.DecodeMoveRequest(encoded);
            Assert.Equal(OverviewLocatorRpc.OperationMoveApply, decoded.Operation);
            Assert.Equal(ulong.MaxValue, decoded.Memberships[0].ArticleNumber);
            Assert.True(decoded.Memberships[0].MessageId.AsSpan().SequenceEqual("<Case@Id@example.com>"u8));
        }

        [Fact]
        public void CopyShard_OperationFour_RemainsRejected()
        {
            var encoded = OverviewLocatorRpc.EncodeMoveRequest(new OverviewLocatorMoveRpcRequest
            {
                Operation = OverviewLocatorRpc.OperationExportShard,
                MovementId = 1,
                ShardId = 1,
            });
            encoded[6] = OverviewLocatorRpc.OperationCopyShard;
            Assert.Throws<InvalidOperationException>(() => OverviewLocatorRpc.DecodeMoveRequest(encoded));
        }
    }
}
