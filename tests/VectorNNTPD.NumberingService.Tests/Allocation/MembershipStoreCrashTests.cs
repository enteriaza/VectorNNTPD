using System.Text;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>
    /// Isolated membership WAL durability: process-crash copies keep committed identities,
    /// and a main-database copy without WAL is not treated as a complete membership snapshot.
    /// </summary>
    public sealed class MembershipStoreCrashTests
    {
        /// <summary>
        /// A committed membership remains recoverable from the database plus WAL after the writer
        /// is abandoned without the graceful TRUNCATE checkpoint used by <see cref="MembershipStore.Dispose"/>.
        /// </summary>
        [Fact]
        public void AbandonedWriter_WalCopyReplaysOriginalArticleNumber()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var crash = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var messageId = "<crash-wal@example.test>"u8.ToArray();
            var record = CreateRecord(group, messageId, 11);
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            var store = new MembershipStore(path);
            try
            {
                store.Insert([record]);
                CopyDatabaseFiles(directory, crash, includeWal: true);
                using var restored = new MembershipStore(Path.Combine(crash, MembershipIndex.DatabaseFileName));
                Assert.True(restored.TryGet(group, messageId, long.MinValue, out var found));
                Assert.Equal(11UL, found!.ArticleNumber);
            }
            finally
            {
                store.Dispose();
                NumberingLiveMySql.DisposeCatalogue(null, directory);
                NumberingLiveMySql.DisposeCatalogue(null, crash);
            }
        }

        /// <summary>
        /// Copying only <c>membership.sqlite</c> after a NORMAL commit, without the WAL, can lose the
        /// last committed identity. This is an isolated WAL-loss simulation, not a live-lab power cut.
        /// </summary>
        [Fact]
        public void IsolatedWalLoss_DoesNotInventAMembershipFromTheMainFileAlone()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var lost = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var messageId = "<wal-loss@example.test>"u8.ToArray();
            var record = CreateRecord(group, messageId, 13);
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            var store = new MembershipStore(path);
            try
            {
                store.Insert([record]);
                Assert.True(File.Exists(path + "-wal"));
                CopyDatabaseFiles(directory, lost, includeWal: false);
                using var restored = new MembershipStore(Path.Combine(lost, MembershipIndex.DatabaseFileName));
                var present = restored.TryGet(group, messageId, long.MinValue, out var found);
                if (present)
                {
                    Assert.Equal(13UL, found!.ArticleNumber);
                }

                TestContext.Current.TestOutputHelper?.WriteLine(present ? "WAL-loss retained identity 13" : "WAL-loss lost identity 13");
            }
            finally
            {
                store.Dispose();
                NumberingLiveMySql.DisposeCatalogue(null, directory);
                NumberingLiveMySql.DisposeCatalogue(null, lost);
            }
        }

        /// <summary>
        /// Recovery scan reports the highest stored article number per group, including across Message-IDs.
        /// </summary>
        [Fact]
        public void LoadAllocatedHighByGroup_ReturnsTheHighestStoredNumber()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            using var store = new MembershipStore(path);
            try
            {
                store.Insert(
                [
                    CreateRecord("alt.test"u8.ToArray(), "<high-a@example.test>"u8.ToArray(), 4),
                    CreateRecord("alt.test"u8.ToArray(), "<high-b@example.test>"u8.ToArray(), 7),
                    CreateRecord("other.test"u8.ToArray(), "<high-c@example.test>"u8.ToArray(), 2),
                ]);
                var highs = store.LoadAllocatedHighByGroup();
                Assert.Equal(7UL, highs[Convert.ToHexString("alt.test"u8)]);
                Assert.Equal(2UL, highs[Convert.ToHexString("other.test"u8)]);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Copies membership database files from an isolated directory.</summary>
        private static void CopyDatabaseFiles(string sourceDirectory, string destinationDirectory, bool includeWal)
        {
            CopyShared(Path.Combine(sourceDirectory, MembershipIndex.DatabaseFileName), Path.Combine(destinationDirectory, MembershipIndex.DatabaseFileName));
            if (!includeWal)
            {
                return;
            }

            foreach (var suffix in new[] { "-wal", "-shm" })
            {
                var source = Path.Combine(sourceDirectory, MembershipIndex.DatabaseFileName + suffix);
                if (File.Exists(source))
                {
                    CopyShared(source, Path.Combine(destinationDirectory, MembershipIndex.DatabaseFileName + suffix));
                }
            }
        }

        /// <summary>Copies a file that SQLite may still hold open.</summary>
        private static void CopyShared(string source, string destination)
        {
            using var input = new FileStream(source, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var output = new FileStream(destination, FileMode.Create, FileAccess.Write, FileShare.None);
            input.CopyTo(output);
        }

        /// <summary>Creates a membership record for direct store insertion.</summary>
        private static AllocationRecord CreateRecord(byte[] group, byte[] messageId, ulong articleNumber)
        {
            var groupHash = new byte[NumberingLimits.HashLength];
            var messageHash = new byte[NumberingLimits.HashLength];
            var identity = new byte[NumberingLimits.IdentityLength];
            NumberingIdentity.HashGroup(group, groupHash);
            NumberingIdentity.HashMessageId(messageId, messageHash);
            NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return new AllocationRecord
            {
                Identity = identity,
                ArticleNumber = articleNumber,
                AllocationGeneration = articleNumber,
                OwnerGeneration = 1,
                ProducerId = 1,
                ProducerSeq = articleNumber,
                AllocatedUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                State = AllocationState.Allocated,
                GroupOctets = group,
                MessageIdOctets = messageId,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                OverviewPayload = NumberingTestSupport.EncodeOverview(Encoding.ASCII.GetString(messageId), "alt.test"),
            };
        }
    }
}
