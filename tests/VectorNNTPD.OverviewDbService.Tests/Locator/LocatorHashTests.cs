using System.IO.Hashing;
using System.Text;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Tests.Contracts;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorHashTests
    {
        [Fact]
        public void KnownXxHash3Vector_MatchesUnseededHashToUInt64()
        {
            Assert.Equal(0x72DCB18B67A17DFFul, XxHash3.HashToUInt64("123456789"u8));
            Assert.Equal(0x72DCB18B67A17DFFul, LocatorHash.ComputeFingerprint("123456789"u8));
        }

        [Fact]
        public void GoldenOverviewDbMessageId_UsesFingerprintAndLow16BitBucket()
        {
            var messageId = Encoding.ASCII.GetBytes(GoldenVectors.Text("message_id"));
            var expected = Convert.ToUInt64(GoldenVectors.Text("fingerprint"), 16);
            Assert.Equal(expected, Fingerprint.Compute(messageId));
            Assert.Equal(expected, LocatorHash.ComputeFingerprint(messageId));
            Assert.Equal((ushort)(expected & 0xFFFF), LocatorHash.BucketId(messageId));
            Assert.Equal(LocatorHash.BucketId(messageId), LocatorHash.BucketId(messageId));
            Assert.Equal(65_536, LocatorLimits.VirtualBucketCount);
        }

        [Fact]
        public async Task HashCollision_DoesNotMergeMessageIdIdentity()
        {
            var first = LocatorTestSupport.MessageId("collision-a");
            byte[]? second = null;
            var bucket = LocatorHash.BucketId(first);
            for (var i = 0; i < 200_000; i++)
            {
                var candidate = LocatorTestSupport.MessageId("collision-b-" + i);
                if (!first.AsSpan().SequenceEqual(candidate) && LocatorHash.BucketId(candidate) == bucket)
                {
                    second = candidate;
                    break;
                }
            }

            Assert.NotNull(second);
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(first, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(second, LocatorTestSupport.Group("alt.test"), 4, 11));
            Assert.Single(store.Lookup(first));
            Assert.Single(store.Lookup(second));
            Assert.Equal(10UL, store.Lookup(first)[0].ArticleNumber);
            Assert.Equal(11UL, store.Lookup(second)[0].ArticleNumber);
        }
    }
}
