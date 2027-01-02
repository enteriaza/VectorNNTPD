using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    internal static class LocatorTestSupport
    {
        internal const ulong ShardId = 7;

        internal static string CreateDataDirectory()
        {
            var path = Path.Combine(Path.GetTempPath(), "overviewdb-locator-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        internal static LocatorShardOptions Options(
            string dataDirectory,
            ulong shardId = ShardId,
            IDurableStorage? storage = null,
            long? maxSegmentBytes = null) =>
            new()
            {
                DataDirectory = dataDirectory,
                ShardId = shardId,
                Storage = storage ?? PlatformDurableStorage.Instance,
                MaxSegmentBytes = maxSegmentBytes ?? 256L * 1024 * 1024,
            };

        internal static long OneFrameSegmentBytes(ReadOnlySpan<byte> messageId, ReadOnlySpan<byte> newsgroup)
        {
            var reference = new LocatorMembershipReference(messageId, newsgroup, 3, 10);
            Assert.Equal(VectorNNTPD.OverviewDbService.Contracts.ContractError.None, LocatorRecordCodec.GetFrameSize(reference, out var frameBytes));
            return LocatorLimits.SegmentHeaderBytes + frameBytes;
        }

        internal static Dictionary<string, byte[]> SnapshotTree(string directory)
        {
            var snapshot = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            foreach (var path in Directory.GetFiles(directory, "*", SearchOption.AllDirectories))
            {
                snapshot[Path.GetRelativePath(directory, path)] = File.ReadAllBytes(path);
            }

            return snapshot;
        }

        internal static void AssertTreeUnchanged(string directory, Dictionary<string, byte[]> snapshot)
        {
            var current = SnapshotTree(directory);
            Assert.Equal(snapshot.Keys.OrderBy(static key => key, StringComparer.Ordinal), current.Keys.OrderBy(static key => key, StringComparer.Ordinal));
            foreach (var pair in snapshot)
            {
                Assert.Equal(pair.Value, current[pair.Key]);
            }
        }

        internal static void AssertSegmentHandlesReleased(string dataDirectory)
        {
            foreach (var path in Directory.GetFiles(Path.Combine(ShardDirectory(dataDirectory), "log")))
            {
                using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            }
        }

        internal static byte[] MessageId(string local) => System.Text.Encoding.ASCII.GetBytes("<" + local + "@example.com>");

        internal static byte[] Group(string name) => System.Text.Encoding.ASCII.GetBytes(name);

        internal static string ShardDirectory(string dataDirectory, ulong shardId = ShardId) =>
            LocatorShardStore.ShardDirectory(dataDirectory, shardId);

        internal static string[] SegmentPaths(string dataDirectory, ulong shardId = ShardId) =>
            Directory.GetFiles(Path.Combine(ShardDirectory(dataDirectory, shardId), "log"), "*.ovll");
    }
}
