using System.Diagnostics;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardWriterExclusivityTests
    {
        [Fact]
        public async Task FirstWriter_OpensSuccessfullyAndCreatesTheLockFile()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(LocatorTestSupport.MessageId("owner"), LocatorTestSupport.Group("alt.test"), 3, 10);
            Assert.True(File.Exists(Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), ExclusiveWriterLock.FileName)));
        }

        [Fact]
        public async Task SecondStoreInstance_CannotOpenTheSameShard()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var holder = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("Exclusive locator shard writer ownership", error.Message, StringComparison.Ordinal);
            Assert.Equal(0, holder.MembershipCount);
        }

        [Fact]
        public async Task SecondProcess_CannotOpenTheSameShardDirectory()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            using var child = StartKillLocator(dataDirectory);
            try
            {
                await WaitForDurableLocatorAsync(dataDirectory);
                var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
                Assert.Contains("Exclusive locator shard writer ownership", error.Message, StringComparison.Ordinal);
                Assert.False(child.HasExited);
            }
            finally
            {
                Kill(child);
            }
        }

        [Fact]
        public async Task Lock_IsRetainedThroughoutStoreLifetimeAndReleasedAfterDisposal()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(LocatorTestSupport.MessageId("held"), LocatorTestSupport.Group("alt.test"), 3, 10);
            await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            await store.DisposeAsync();

            var lockPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), ExclusiveWriterLock.FileName);
            Assert.True(File.Exists(lockPath));
            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(1, reopened.MembershipCount);
            Assert.True(File.Exists(lockPath));
        }

        [Fact]
        public async Task ProcessRestart_RecoversTheDurableMembership()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            using var child = StartKillLocator(dataDirectory);
            try
            {
                await WaitForDurableLocatorAsync(dataDirectory);
                Kill(child);
            }
            finally
            {
                Kill(child);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            var found = Assert.Single(reopened.Lookup("<kill-locator@example.com>"u8));
            Assert.Equal("alt.test"u8.ToArray(), found.Newsgroup);
            Assert.Equal(3UL, found.PartitionId);
            Assert.Equal(10UL, found.ArticleNumber);
        }

        private static Process StartKillLocator(string dataDirectory)
        {
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--kill-locator", dataDirectory, LocatorTestSupport.ShardId.ToString(System.Globalization.CultureInfo.InvariantCulture) },
                UseShellExecute = false,
            };
            return Process.Start(start)!;
        }

        private static async Task WaitForDurableLocatorAsync(string dataDirectory)
        {
            var progressPath = Path.Combine(dataDirectory, "progress.txt");
            var deadline = DateTime.UtcNow.AddSeconds(20);
            while (DateTime.UtcNow < deadline)
            {
                if (File.Exists(progressPath) && await ReadSharedTextAsync(progressPath) == "1")
                {
                    return;
                }

                await Task.Delay(20, TestContext.Current.CancellationToken);
            }

            Assert.Fail("Child process did not report a durable locator upsert.");
        }

        private static async Task<string> ReadSharedTextAsync(string path)
        {
            await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            using var reader = new StreamReader(stream);
            return await reader.ReadToEndAsync(TestContext.Current.CancellationToken);
        }

        private static void Kill(Process process)
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit();
            }
        }
    }
}
