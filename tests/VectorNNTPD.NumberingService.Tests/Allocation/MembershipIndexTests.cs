using System.Text;
using Microsoft.Data.Sqlite;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;
using VectorNNTPD.NumberingService.Tests.Publication;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>Exact membership identity, Bloom acceleration, restart recovery, and retention behaviour.</summary>
    public sealed class MembershipIndexTests
    {
        /// <summary>Permanent retention keeps the insert-maintained count across the cleanup tick.</summary>
        [Fact]
        public async Task PermanentRetention_ExpireKeepsInsertCount()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                await NumberingTestSupport.AllocateAsync(allocator, "<permanent-count@example.test>", 1, "alt.test");
                Assert.Equal(1, identities.Count);
                Assert.Equal(0, identities.Expire());
                Assert.Equal(1, identities.Count);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Membership writes use <c>synchronous=FULL</c> so a successful commit is fsynced before acknowledgement.</summary>
        [Fact]
        public void MembershipStore_OpensWithSynchronousFull()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using var store = new MembershipStore(Path.Combine(directory, MembershipIndex.DatabaseFileName));
            Assert.Equal(2, store.QuerySynchronous());
        }

        /// <summary>
        /// WAL autocheckpoint stays at the SQLite default, SHM observation reports remaining frames,
        /// PASSIVE checkpoint copies those frames, and dispose truncates the WAL for recovery.
        /// </summary>
        [Fact]
        public async Task MembershipWal_CheckpointProgressIsObservableAndSurvivesReopen()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var databasePath = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
                catalogue.AddGroup("wal.test");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, identities);
                allocator.SetLease(lease);

                for (var i = 1; i <= 32; i++)
                {
                    await NumberingTestSupport.AllocateAsync(allocator, "<wal-" + i + "@example.test>", (ulong)i, "wal.test");
                }

                Assert.True(SqliteWalIndexSnapshot.TryRead(databasePath, out var before), "Membership WAL index was not readable.");
                Assert.True(before.MxFrame > 0);
                var checkpoint = identities.CheckpointPassive();
                Assert.Equal(0, checkpoint.Busy);
                Assert.True(checkpoint.LogPages >= 0);
                Assert.Equal(checkpoint.LogPages, checkpoint.CheckpointedPages);
                Assert.True(SqliteWalIndexSnapshot.TryRead(databasePath, out var after), "Membership WAL index was not readable after checkpoint.");
                Assert.Equal(0u, after.RemainingFrames);
                Assert.Equal(32, identities.Count);
            }
            finally
            {
                identities.Dispose();
            }

            using (var store = new MembershipStore(databasePath))
            {
                Assert.Equal(2, store.QuerySynchronous());
                Assert.Equal(1000, store.QueryWalAutocheckpoint());
            }

            var walPath = databasePath + "-wal";
            Assert.True(!File.Exists(walPath) || new FileInfo(walPath).Length <= 32);

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.Equal(32, restored.Count);
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>A new identity is stored and a later lookup returns the original article number.</summary>
        [Fact]
        public async Task NewIdentity_IsInsertedAndLookedUpExactly()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<new@example.test>", 1, "alt.test");
                Assert.False(first.Duplicate);
                Assert.True(identities.TryGet(first.Allocations[0].Identity, first.Allocations[0].GroupOctets, first.Allocations[0].MessageIdOctets, out var stored));
                Assert.Equal(first.Allocations[0].ArticleNumber, stored!.ArticleNumber);
                Assert.True(identities.BloomComplete);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>The same Message-ID in different groups is two memberships with independent article numbers.</summary>
        [Fact]
        public async Task SameMessageId_InDifferentGroups_AreDistinctMemberships()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "rec.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<shared@example.test>", 1, "alt.test");
                var second = await NumberingTestSupport.AllocateAsync(allocator, "<shared@example.test>", 2, "rec.test");
                Assert.False(first.Duplicate);
                Assert.False(second.Duplicate);
                Assert.Equal(2, identities.Count);
                var replayFirst = await NumberingTestSupport.AllocateAsync(allocator, "<shared@example.test>", 3, "alt.test");
                var replaySecond = await NumberingTestSupport.AllocateAsync(allocator, "<shared@example.test>", 4, "rec.test");
                Assert.True(replayFirst.Duplicate);
                Assert.True(replaySecond.Duplicate);
                Assert.Equal(first.Allocations[0].ArticleNumber, replayFirst.Allocations[0].ArticleNumber);
                Assert.Equal(second.Allocations[0].ArticleNumber, replaySecond.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Different Message-IDs in the same group allocate distinct numbers.</summary>
        [Fact]
        public async Task DifferentMessageIds_InTheSameGroup_AreDistinct()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<one@example.test>", 1, "alt.test");
                var second = await NumberingTestSupport.AllocateAsync(allocator, "<two@example.test>", 2, "alt.test");
                Assert.NotEqual(first.Allocations[0].ArticleNumber, second.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Message-ID equality uses the complete original octets, including case.</summary>
        [Fact]
        public async Task MessageIdLookup_RequiresExactOctets()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<Case@example.test>", 1, "alt.test");
                Assert.False(identities.TryGet(first.Allocations[0].Identity, "alt.test"u8, "<case@example.test>"u8, out _));
                var other = await NumberingTestSupport.AllocateAsync(allocator, "<case@example.test>", 2, "alt.test");
                Assert.False(other.Duplicate);
                Assert.NotEqual(first.Allocations[0].ArticleNumber, other.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A Bloom positive with no SQLite match does not discard a legitimate new identity.</summary>
        [Fact]
        public async Task BloomFalsePositive_DoesNotDiscardNewIdentity()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, bloomMemoryBytes: 64);
            try
            {
                var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, identities);
                allocator.SetLease(lease);

                identities.Bloom.Add(HashIdentity("alt.test", "<absent@example.test>"));
                Assert.True(identities.Bloom.MayContain(HashIdentity("alt.test", "<absent@example.test>")));
                Assert.False(identities.TryGet(HashIdentity("alt.test", "<absent@example.test>"), "alt.test"u8, "<absent@example.test>"u8, out _));

                var allocated = await NumberingTestSupport.AllocateAsync(allocator, "<absent@example.test>", 1, "alt.test");
                Assert.False(allocated.Rejected);
                Assert.False(allocated.Duplicate);
                Assert.Equal(1UL, allocated.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A Bloom negative is definite only after rebuild and skips a SQLite miss without allocating incorrectly.</summary>
        [Fact]
        public void BloomNegative_IsDefiniteWhenComplete()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory());
            try
            {
                Assert.True(identities.BloomComplete);
                Assert.False(identities.Bloom.MayContain(HashIdentity("alt.test", "<missing@example.test>")));
                Assert.False(identities.TryGet(HashIdentity("alt.test", "<missing@example.test>"), "alt.test"u8, "<missing@example.test>"u8, out _));
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Committed identities survive process-style dispose and reopen, and Bloom rebuilds from SQLite.</summary>
        [Fact]
        public async Task Restart_RebuildsBloomFromSqliteAndReplaysOriginalNumber()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            ulong articleNumber;
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, identities);
                allocator.SetLease(lease);
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<restart@example.test>", 1, "alt.test");
                articleNumber = first.Allocations[0].ArticleNumber;
            }
            finally
            {
                identities.Dispose();
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.True(restored.BloomComplete);
                Assert.True(restored.TryGet(HashIdentity("alt.test", "<restart@example.test>"), "alt.test"u8, "<restart@example.test>"u8, out var record));
                Assert.Equal(articleNumber, record!.ArticleNumber);
                Assert.True(restored.Bloom.MayContain(HashIdentity("alt.test", "<restart@example.test>")));
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>Concurrent duplicate delivery returns one article number.</summary>
        [Fact]
        public async Task ConcurrentDuplicateDelivery_ReturnsOneArticleNumber()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var tasks = Enumerable.Range(0, 16)
                    .Select(i => NumberingTestSupport.AllocateAsync(allocator, "<same@example.test>", (ulong)i + 1, "alt.test"))
                    .ToArray();
                var results = await Task.WhenAll(tasks);
                var numbers = results.Select(static result => result.Allocations[0].ArticleNumber).Distinct().ToArray();
                Assert.Single(numbers);
                Assert.Equal(1, identities.Count);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>After expiry a replay allocates a new article number.</summary>
        [Fact]
        public async Task ReplayAfterExpiry_AllocatesANewNumber()
        {
            var clock = new ManualTimeProvider();
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), TimeSpan.FromSeconds(5), clock);
            try
            {
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), clock, identities);
                allocator.SetLease(lease);
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<expire-replay@example.test>", 1, "alt.test");
                clock.Advance(TimeSpan.FromSeconds(6));
                identities.Expire();
                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<expire-replay@example.test>", 2, "alt.test");
                Assert.False(replay.Duplicate);
                Assert.True(replay.Allocations[0].ArticleNumber > first.Allocations[0].ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A replay after retention expiry allocates a new number even before physical cleanup deletes the expired row.</summary>
        [Fact]
        public async Task ReplayAfterExpiry_BeforePhysicalCleanup_AllocatesANewNumber()
        {
            var clock = new ManualTimeProvider();
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), TimeSpan.FromSeconds(5), clock);
            try
            {
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), clock, identities);
                allocator.SetLease(lease);
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<expire-replay-pending@example.test>", 1, "alt.test");
                clock.Advance(TimeSpan.FromSeconds(6));
                Assert.False(identities.TryGet(first.Allocations[0].Identity, first.Allocations[0].GroupOctets, first.Allocations[0].MessageIdOctets, out _));
                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<expire-replay-pending@example.test>", 2, "alt.test");
                Assert.False(replay.Duplicate);
                Assert.True(replay.Allocations[0].ArticleNumber > first.Allocations[0].ArticleNumber);
                Assert.True(identities.TryGet(replay.Allocations[0].Identity, replay.Allocations[0].GroupOctets, replay.Allocations[0].MessageIdOctets, out var found));
                Assert.Equal(replay.Allocations[0].ArticleNumber, found!.ArticleNumber);
                Assert.Equal(1, identities.Count);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A corrupt membership database fails closed on open.</summary>
        [Fact]
        public void CorruptDatabase_FailsClosed()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            File.WriteAllBytes(path, "not-a-sqlite-database"u8.ToArray());
            Assert.Throws<InvalidOperationException>(() => NumberingTestSupport.OpenMembershipIndex(directory));
        }

        /// <summary>An identity inserted into SQLite is present in the Bloom filter after rebuild, so committed rows have no false negatives.</summary>
        [Fact]
        public async Task Rebuild_HasNoFalseNegativesForCommittedIdentities()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(1_000, "alt.test");
            try
            {
                for (var i = 0; i < 200; i++)
                {
                    var batch = await NumberingTestSupport.AllocateAsync(allocator, $"<bloom{i}@example.test>", (ulong)i + 1, "alt.test");
                    Assert.False(batch.Rejected);
                }

                identities.RebuildBloom();
                for (var i = 0; i < 200; i++)
                {
                    var identity = HashIdentity("alt.test", $"<bloom{i}@example.test>");
                    Assert.True(identities.Bloom.MayContain(identity));
                    Assert.True(identities.TryGet(identity, "alt.test"u8, Encoding.ASCII.GetBytes($"<bloom{i}@example.test>"), out _));
                }
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Conflicting article-number association is rejected by the durable insert path.</summary>
        [Fact]
        public void ConflictingArticleNumber_IsRejected()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory());
            try
            {
                var first = CreateRecord("<conflict@example.test>", 1, 1);
                identities.Insert([first]);
                var conflict = CreateRecord("<conflict@example.test>", 2, 2);
                Assert.Throws<InvalidOperationException>(() => identities.Insert([conflict]));
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A matching Bloom key cannot establish identity when Message-ID octets differ.</summary>
        [Fact]
        public void FingerprintCollision_RequiresExactMessageIdOctets()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory());
            try
            {
                var stored = CreateRecord("<stored@example.test>", 1, 1);
                identities.Insert([stored]);
                Assert.False(identities.TryGet(stored.Identity, stored.GroupOctets, "<other@example.test>"u8, out _));
                Assert.True(identities.TryGet(stored.Identity, stored.GroupOctets, stored.MessageIdOctets, out var found));
                Assert.Equal(1UL, found!.ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>The shipped 512 MiB Bloom budget can add and query identities without overflowing bit indices.</summary>
        [Fact]
        public void ProductionBloomBudget_AddsAndQueriesWithoutOverflow()
        {
            var bloom = new BloomFilter(536_870_912, 0.01);
            Assert.Equal(536_870_912, bloom.MemoryBytes);
            Assert.Equal(1L << 32, bloom.BitCount);
            var identity = HashIdentity("alt.test", "<budget@example.test>");
            Assert.False(bloom.MayContain(identity));
            bloom.Add(identity);
            Assert.True(bloom.MayContain(identity));
        }

        /// <summary>SQLite insert without a Bloom update is recovered by rebuild, and the original number is replayed.</summary>
        [Fact]
        public void CrashAfterInsertBeforeBloomUpdate_RebuildReplaysOriginalNumber()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var record = CreateRecord("<crash-insert@example.test>", 7, 3);
            using (var store = new MembershipStore(Path.Combine(directory, MembershipIndex.DatabaseFileName)))
            {
                store.Insert([record]);
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.True(restored.BloomComplete);
                Assert.True(restored.Bloom.MayContain(record.Identity));
                Assert.True(restored.TryGet(record.Identity, record.GroupOctets, record.MessageIdOctets, out var found));
                Assert.Equal(7UL, found!.ArticleNumber);
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>A Bloom bit without a durable SQLite row does not survive restart and does not allocate as a duplicate.</summary>
        [Fact]
        public async Task CrashBeforeMembershipInsert_DoesNotReplayAMissingIdentity()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                identities.Bloom.Add(HashIdentity("alt.test", "<crash-before@example.test>"));
            }
            finally
            {
                identities.Dispose();
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, restored);
                allocator.SetLease(lease);
                var allocated = await NumberingTestSupport.AllocateAsync(allocator, "<crash-before@example.test>", 1, "alt.test");
                Assert.False(allocated.Duplicate);
                Assert.Equal(1UL, allocated.Allocations[0].ArticleNumber);
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>An incomplete membership schema fails closed on open.</summary>
        [Fact]
        public void IncompleteSchema_FailsClosed()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            SQLitePCL.Batteries_V2.Init();
            using (var connection = new SqliteConnection("Data Source=" + path))
            {
                connection.Open();
                using var command = connection.CreateCommand();
                command.CommandText =
                    """
                    CREATE TABLE membership_schema (
                      schema_name TEXT NOT NULL PRIMARY KEY,
                      schema_version INTEGER NOT NULL
                    );
                    INSERT INTO membership_schema(schema_name, schema_version) VALUES ('membership', 2);
                    CREATE TABLE memberships (
                      group_octets BLOB NOT NULL,
                      message_id_octets BLOB NOT NULL,
                      PRIMARY KEY (group_octets, message_id_octets)
                    ) WITHOUT ROWID;
                    """;
                command.ExecuteNonQuery();
            }

            var thrown = Assert.Throws<InvalidOperationException>(() => NumberingTestSupport.OpenMembershipIndex(directory));
            Assert.Contains("incomplete", thrown.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Concurrent lookups observe a committed identity and do not allocate a second number.</summary>
        [Fact]
        public async Task ConcurrentInsertAndLookup_PreserveTheOriginalNumber()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<concurrent@example.test>", 1, "alt.test");
                var lookups = Enumerable.Range(0, 16)
                    .Select(_ => Task.Run(() =>
                    {
                        Assert.True(identities.TryGet(first.Allocations[0].Identity, first.Allocations[0].GroupOctets, first.Allocations[0].MessageIdOctets, out var found));
                        return found!.ArticleNumber;
                    }))
                    .ToArray();
                var numbers = await Task.WhenAll(lookups);
                Assert.All(numbers, number => Assert.Equal(first.Allocations[0].ArticleNumber, number));
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Interrupted cleanup leaves remaining expired rows for a later pass and restart.</summary>
        [Fact]
        public void InterruptedCleanup_LeavesRemainingExpiredRowsForRestart()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var clock = new ManualTimeProvider();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, TimeSpan.FromSeconds(5), clock);
            try
            {
                for (var i = 0; i < 5; i++)
                {
                    identities.Insert([CreateRecord($"<cleanup{i}@example.test>", (ulong)i + 1, (ulong)i + 1, clock.GetUtcNow().ToUnixTimeMilliseconds())]);
                }

                clock.Advance(TimeSpan.FromSeconds(6));
            }
            finally
            {
                identities.Dispose();
            }

            using (var store = new MembershipStore(Path.Combine(directory, MembershipIndex.DatabaseFileName)))
            {
                var cutoff = clock.GetUtcNow().ToUnixTimeMilliseconds() - 5_000;
                Assert.Equal(2, store.DeleteExpired(cutoff, 2));
                Assert.Equal(3, store.CountUnexpired(long.MinValue));
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory, TimeSpan.FromSeconds(5), clock);
            try
            {
                Assert.Equal(0, restored.Count);
                Assert.Equal(3, restored.Expire());
                Assert.Equal(0, restored.Count);
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>Inserts that overlap a Bloom rebuild remain visible after the replacement filter is swapped in.</summary>
        [Fact]
        public async Task ConcurrentInsertDuringRebuild_HasNoFalseNegatives()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), bloomMemoryBytes: 8L * 1024 * 1024);
            try
            {
                for (var i = 0; i < 20_000; i++)
                {
                    identities.Insert([CreateRecord($"<seed{i}@example.test>", (ulong)i + 1, (ulong)i + 1)]);
                }

                var inserted = new AllocationRecord[64];
                var rebuild = Task.Run(() => identities.RebuildBloom());
                var inserts = Enumerable.Range(0, inserted.Length)
                    .Select(i => Task.Run(() =>
                    {
                        inserted[i] = CreateRecord($"<race{i}@example.test>", 50_000UL + (ulong)i, 50_000UL + (ulong)i);
                        identities.Insert([inserted[i]]);
                    }))
                    .ToArray();
                await Task.WhenAll(inserts.Append(rebuild));
                Assert.True(identities.BloomComplete);
                foreach (var record in inserted)
                {
                    Assert.True(identities.Bloom.MayContain(record.Identity));
                    Assert.True(identities.TryGet(record.Identity, record.GroupOctets, record.MessageIdOctets, out var found));
                    Assert.Equal(record.ArticleNumber, found!.ArticleNumber);
                }
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Reinserting the same identity with the original article number is idempotent.</summary>
        [Fact]
        public void DuplicateInsert_SameArticleNumber_IsIdempotent()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory());
            try
            {
                var record = CreateRecord("<idempotent@example.test>", 4, 2);
                identities.Insert([record]);
                identities.Insert([record]);
                identities.RebuildBloom();
                Assert.Equal(1, identities.Count);
                Assert.True(identities.TryGet(record.Identity, record.GroupOctets, record.MessageIdOctets, out var found));
                Assert.Equal(4UL, found!.ArticleNumber);
                Assert.Equal(1, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>An incomplete producer sequence cannot accept a different identity on insert.</summary>
        [Fact]
        public void IncompleteProducerSeq_InsertOfDifferentIdentity_FailsClosed()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory());
            try
            {
                var original = CreateRecord("<seq-store-original@example.test>", 4, 9);
                identities.Insert([original]);
                var reused = CreateRecord("<seq-store-reused@example.test>", 5, 9);
                var error = Assert.Throws<InvalidOperationException>(() => identities.Insert([reused]));
                Assert.Equal("Producer sequence is still incomplete.", error.Message);
                Assert.True(identities.TryGet(original.Identity, original.GroupOctets, original.MessageIdOctets, out var stored));
                Assert.Equal(4UL, stored!.ArticleNumber);
                Assert.False(identities.TryGet(reused.Identity, reused.GroupOctets, reused.MessageIdOctets, out _));
                Assert.Equal(1, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Builds the 64-byte numbering identity for one group and Message-ID.</summary>
        private static byte[] HashIdentity(string group, string messageId)
        {
            var groupHash = new byte[NumberingLimits.HashLength];
            var messageHash = new byte[NumberingLimits.HashLength];
            var identity = new byte[NumberingLimits.IdentityLength];
            NumberingIdentity.HashGroup(Encoding.UTF8.GetBytes(group), groupHash);
            NumberingIdentity.HashMessageId(Encoding.ASCII.GetBytes(messageId), messageHash);
            NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return identity;
        }

        /// <summary>Permanent retention keeps an identity replayable after a delay that would expire a finite window.</summary>
        [Fact]
        public void PermanentRetention_DoesNotExpireIdentities()
        {
            var clock = new ManualTimeProvider();
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), TimeSpan.Zero, clock);
            try
            {
                identities.Insert([CreateRecord("<keep@example.test>", 1, 1, clock.GetUtcNow().ToUnixTimeMilliseconds())]);
                clock.Advance(TimeSpan.FromDays(30));
                Assert.Equal(0, identities.Expire());
                Assert.True(identities.TryGet(
                    CreateRecord("<keep@example.test>", 1, 1).Identity,
                    "alt.test"u8,
                    "<keep@example.test>"u8,
                    out var stored));
                Assert.Equal(1UL, stored!.ArticleNumber);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Creates a membership record for direct index insertion.</summary>
        private static AllocationRecord CreateRecord(string messageId, ulong articleNumber, ulong generation, long? allocatedUnixMs = null)
        {
            var group = "alt.test"u8.ToArray();
            var messageIdOctets = Encoding.ASCII.GetBytes(messageId);
            var groupHash = new byte[NumberingLimits.HashLength];
            var messageHash = new byte[NumberingLimits.HashLength];
            var identity = new byte[NumberingLimits.IdentityLength];
            NumberingIdentity.HashGroup(group, groupHash);
            NumberingIdentity.HashMessageId(messageIdOctets, messageHash);
            NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return new AllocationRecord
            {
                Identity = identity,
                ArticleNumber = articleNumber,
                AllocationGeneration = generation,
                OwnerGeneration = 1,
                ProducerId = 1,
                ProducerSeq = generation,
                AllocatedUnixMs = allocatedUnixMs ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                State = AllocationState.Allocated,
                GroupOctets = group,
                MessageIdOctets = messageIdOctets,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                OverviewPayload = NumberingTestSupport.EncodeOverview(messageId, "alt.test"),
            };
        }
    }
}
