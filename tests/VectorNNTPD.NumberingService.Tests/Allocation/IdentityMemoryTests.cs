using System.Diagnostics;
using VectorNNTPD.NumberingService.Tests.Fixtures;
using VectorNNTPD.NumberingService.Tests.Publication;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>
    /// Membership retention, duplicate replay inside the window, and bounded Bloom memory measurements written under
    /// <c>.artifacts/numbering-bench</c>. Measurement tests are not a CI baseline.
    /// </summary>
    public sealed class IdentityMemoryTests
    {
        /// <summary>Identities older than the retention window are removed and can no longer be looked up.</summary>
        [Fact]
        public async Task Expire_ReclaimsIdentitiesOlderThanRetention()
        {
            var clock = new ManualTimeProvider();
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), TimeSpan.FromSeconds(5), clock);
            try
            {
                var allocator = new VectorNNTPD.NumberingService.Allocation.NumberingAllocator(
                    catalogue,
                    NumberingTestSupport.CreateAllocatorOptions(100),
                    clock,
                    identities);
                allocator.SetLease(lease);

                var first = await NumberingTestSupport.AllocateAsync(allocator, "<expire@example.test>", 1, "alt.test");
                Assert.Equal(1, identities.Count);
                Assert.True(identities.EstimatedBytes > 0);

                clock.Advance(TimeSpan.FromSeconds(6));
                Assert.Equal(1, identities.Expire());
                Assert.Equal(0, identities.Count);
                Assert.False(identities.TryGet(first.Allocations[0].Identity, first.Allocations[0].GroupOctets, first.Allocations[0].MessageIdOctets, out _));
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>An identity still inside the retention window remains available for duplicate replay.</summary>
        [Fact]
        public async Task RetentionWindow_KeepsIdentityAvailableForDuplicateReplay()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<keep@example.test>", 1, "alt.test");
                identities.Expire();
                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<keep@example.test>", 1, "alt.test");
                Assert.True(replay.Duplicate);
                Assert.Equal(first.Allocations[0].ArticleNumber, replay.Allocations[0].ArticleNumber);
                Assert.Equal(1, identities.Count);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// Allocates 20,000 identities, records local heap and working-set measurements, and asserts Bloom memory stays at the configured budget.
        /// </summary>
        [Fact]
        public async Task IdentityRetention_ReportsMeasuredBytesPerIdentity()
        {
            const int count = 20_000;
            var payload = NumberingTestSupport.EncodeOverview("<mem0@example.test>", 1, "alt.test");
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
            var workingBefore = Process.GetCurrentProcess().WorkingSet64;
            var allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);

            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), bloomMemoryBytes: 8L * 1024 * 1024);
            try
            {
                var allocator = new VectorNNTPD.NumberingService.Allocation.NumberingAllocator(
                    catalogue,
                    NumberingTestSupport.CreateAllocatorOptions(50_000),
                    TimeProvider.System,
                    identities);
                allocator.SetLease(lease);

                for (var i = 0; i < count; i++)
                {
                    var batch = await NumberingTestSupport.AllocateAsync(allocator, $"<mem{i}@example.test>", (ulong)i + 1, "alt.test");
                    Assert.False(batch.Rejected);
                }

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapAfter = GC.GetTotalMemory(forceFullCollection: true);
                var workingAfter = Process.GetCurrentProcess().WorkingSet64;
                var allocatedAfter = GC.GetTotalAllocatedBytes(precise: true);
                var info = GC.GetGCMemoryInfo();
                var heapDelta = heapAfter - heapBefore;
                var bytesPerIdentity = heapDelta / (double)count;
                var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
                Directory.CreateDirectory(reportDirectory);
                await File.WriteAllTextAsync(
                    Path.Combine(reportDirectory, "identity-memory.txt"),
                    $"count={count}{Environment.NewLine}" +
                    $"overview_payload_bytes={payload.Length}{Environment.NewLine}" +
                    $"identity_count={identities.Count}{Environment.NewLine}" +
                    $"estimated_bytes={identities.EstimatedBytes}{Environment.NewLine}" +
                    $"bloom_bytes={identities.Bloom.MemoryBytes}{Environment.NewLine}" +
                    $"database_bytes={identities.DatabaseBytes}{Environment.NewLine}" +
                    $"heap_before={heapBefore}{Environment.NewLine}" +
                    $"heap_after={heapAfter}{Environment.NewLine}" +
                    $"heap_delta={heapDelta}{Environment.NewLine}" +
                    $"heap_bytes_per_identity={bytesPerIdentity:F1}{Environment.NewLine}" +
                    $"working_set_before={workingBefore}{Environment.NewLine}" +
                    $"working_set_after={workingAfter}{Environment.NewLine}" +
                    $"allocated_bytes={allocatedAfter - allocatedBefore}{Environment.NewLine}" +
                    $"heap_size_bytes={info.HeapSizeBytes}{Environment.NewLine}" +
                    $"fragmented_bytes={info.FragmentedBytes}{Environment.NewLine}" +
                    $"total_committed_bytes={info.TotalCommittedBytes}{Environment.NewLine}" +
                    $"loh_size_bytes={info.GenerationInfo[3].SizeAfterBytes}{Environment.NewLine}" +
                    $"gen0={GC.CollectionCount(0)}{Environment.NewLine}" +
                    $"gen1={GC.CollectionCount(1)}{Environment.NewLine}" +
                    $"gen2={GC.CollectionCount(2)}{Environment.NewLine}");

                Assert.Equal(count, identities.Count);
                Assert.Equal(identities.Bloom.MemoryBytes, identities.EstimatedBytes);
                Assert.True(identities.DatabaseBytes > 0);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// Records local lookup, mixed, concurrent, and Bloom-rebuild timings against a populated membership database.
        /// The test asserts identity count and a complete Bloom filter; timings are local evidence, not a CI baseline.
        /// </summary>
        [Fact]
        public async Task MembershipIndex_ReportsLookupRebuildAndMixedWorkload()
        {
            const int count = 20_000;
            var directory = NumberingTestSupport.CreateTempDirectory();
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, bloomMemoryBytes: 8L * 1024 * 1024);
            try
            {
                var allocator = new VectorNNTPD.NumberingService.Allocation.NumberingAllocator(
                    catalogue,
                    NumberingTestSupport.CreateAllocatorOptions(50_000),
                    TimeProvider.System,
                    identities);
                allocator.SetLease(lease);

                for (var i = 0; i < count; i++)
                {
                    var batch = await NumberingTestSupport.AllocateAsync(allocator, $"<look{i}@example.test>", (ulong)i + 1, "alt.test");
                    Assert.False(batch.Rejected);
                }

                var group = "alt.test"u8.ToArray();
                var hitStart = Stopwatch.GetTimestamp();
                for (var i = 0; i < 1_000; i++)
                {
                    var messageId = System.Text.Encoding.ASCII.GetBytes($"<look{i}@example.test>");
                    var identity = HashIdentity(group, messageId);
                    Assert.True(identities.TryGet(identity, group, messageId, out _));
                }

                var bloomHitMs = Stopwatch.GetElapsedTime(hitStart).TotalMilliseconds;
                var missStart = Stopwatch.GetTimestamp();
                for (var i = 0; i < 1_000; i++)
                {
                    var messageId = System.Text.Encoding.ASCII.GetBytes($"<miss{i}@example.test>");
                    var identity = HashIdentity(group, messageId);
                    Assert.False(identities.TryGet(identity, group, messageId, out _));
                }

                var bloomMissMs = Stopwatch.GetElapsedTime(missStart).TotalMilliseconds;
                using var store = new VectorNNTPD.NumberingService.Allocation.MembershipStore(
                    Path.Combine(directory, VectorNNTPD.NumberingService.Allocation.MembershipIndex.DatabaseFileName));
                var sqliteHitStart = Stopwatch.GetTimestamp();
                for (var i = 0; i < 1_000; i++)
                {
                    var messageId = System.Text.Encoding.ASCII.GetBytes($"<look{i}@example.test>");
                    Assert.True(store.TryGet(group, messageId, 0, out _));
                }

                var sqliteHitMs = Stopwatch.GetElapsedTime(sqliteHitStart).TotalMilliseconds;
                var mixedStart = Stopwatch.GetTimestamp();
                for (var i = 0; i < 1_000; i++)
                {
                    if ((i & 1) == 0)
                    {
                        var replay = await NumberingTestSupport.AllocateAsync(allocator, $"<look{i}@example.test>", (ulong)i + 1, "alt.test");
                        Assert.True(replay.Duplicate);
                    }
                    else
                    {
                        var fresh = await NumberingTestSupport.AllocateAsync(allocator, $"<mix{i}@example.test>", (ulong)count + (ulong)i + 1, "alt.test");
                        Assert.False(fresh.Rejected);
                    }
                }

                var mixedMs = Stopwatch.GetElapsedTime(mixedStart).TotalMilliseconds;
                var concurrentStart = Stopwatch.GetTimestamp();
                var concurrent = Enumerable.Range(0, 8)
                    .Select(worker => Task.Run(async () =>
                    {
                        for (var i = 0; i < 250; i++)
                        {
                            var seq = (ulong)(worker * 250 + i + 1);
                            var batch = await NumberingTestSupport.AllocateAsync(allocator, $"<conc{worker}-{i}@example.test>", 100_000UL + seq, "alt.test");
                            Assert.False(batch.Rejected);
                        }
                    }))
                    .ToArray();
                await Task.WhenAll(concurrent);
                var concurrentMs = Stopwatch.GetElapsedTime(concurrentStart).TotalMilliseconds;
                var rebuildStart = Stopwatch.GetTimestamp();
                identities.RebuildBloom();
                var rebuildMs = Stopwatch.GetElapsedTime(rebuildStart).TotalMilliseconds;
                var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
                Directory.CreateDirectory(reportDirectory);
                await File.WriteAllTextAsync(
                    Path.Combine(reportDirectory, "membership-lookup.txt"),
                    $"count={count}{Environment.NewLine}" +
                    $"bloom_bytes={identities.Bloom.MemoryBytes}{Environment.NewLine}" +
                    $"database_bytes={identities.DatabaseBytes}{Environment.NewLine}" +
                    $"bloom_sqlite_hit_ms_per_1000={bloomHitMs:F3}{Environment.NewLine}" +
                    $"bloom_negative_ms_per_1000={bloomMissMs:F3}{Environment.NewLine}" +
                    $"sqlite_only_hit_ms_per_1000={sqliteHitMs:F3}{Environment.NewLine}" +
                    $"mixed_ops_per_sec={1000 / Math.Max(mixedMs / 1000d, 0.001):F1}{Environment.NewLine}" +
                    $"concurrent_new_ops_per_sec={2000 / Math.Max(concurrentMs / 1000d, 0.001):F1}{Environment.NewLine}" +
                    $"rebuild_ms={rebuildMs:F3}{Environment.NewLine}" +
                    $"identity_count={identities.Count}{Environment.NewLine}" +
                    $"bloom_complete={identities.BloomComplete}{Environment.NewLine}");

                Assert.True(identities.BloomComplete);
                Assert.True(identities.Count >= count);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Builds the 64-byte numbering identity for one group and Message-ID.</summary>
        private static byte[] HashIdentity(byte[] group, byte[] messageId)
        {
            var groupHash = new byte[NumberingLimits.HashLength];
            var messageHash = new byte[NumberingLimits.HashLength];
            var identity = new byte[NumberingLimits.IdentityLength];
            NumberingIdentity.HashGroup(group, groupHash);
            NumberingIdentity.HashMessageId(messageId, messageHash);
            NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return identity;
        }

        /// <summary>
        /// After the retention window, expire removes every identity and Bloom memory remains the configured budget.
        /// </summary>
        [Fact]
        public async Task IdentityRetention_ExpiresAndReclaimsHeapAfterRetentionWindow()
        {
            const int count = 20_000;
            var clock = new ManualTimeProvider();
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(
                NumberingTestSupport.CreateTempDirectory(),
                TimeSpan.FromSeconds(5),
                clock,
                8L * 1024 * 1024);
            try
            {
                var allocator = new VectorNNTPD.NumberingService.Allocation.NumberingAllocator(
                    catalogue,
                    NumberingTestSupport.CreateAllocatorOptions(50_000),
                    clock,
                    identities);
                allocator.SetLease(lease);

                for (var i = 0; i < count; i++)
                {
                    var batch = await NumberingTestSupport.AllocateAsync(allocator, $"<reclaim{i}@example.test>", (ulong)i + 1, "alt.test");
                    Assert.False(batch.Rejected);
                }

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapRetained = GC.GetTotalMemory(forceFullCollection: true);
                clock.Advance(TimeSpan.FromSeconds(6));
                var expireStart = Stopwatch.GetTimestamp();
                var removed = identities.Expire();
                var expireMs = Stopwatch.GetElapsedTime(expireStart).TotalMilliseconds;
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapAfterExpire = GC.GetTotalMemory(forceFullCollection: true);
                var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
                Directory.CreateDirectory(reportDirectory);
                await File.WriteAllTextAsync(
                    Path.Combine(reportDirectory, "identity-expire.txt"),
                    $"count={count}{Environment.NewLine}" +
                    $"removed={removed}{Environment.NewLine}" +
                    $"expire_ms={expireMs:F3}{Environment.NewLine}" +
                    $"heap_retained={heapRetained}{Environment.NewLine}" +
                    $"heap_after_expire={heapAfterExpire}{Environment.NewLine}" +
                    $"heap_reclaimed={heapRetained - heapAfterExpire}{Environment.NewLine}" +
                    $"identity_count={identities.Count}{Environment.NewLine}" +
                    $"estimated_bytes={identities.EstimatedBytes}{Environment.NewLine}" +
                    $"database_bytes={identities.DatabaseBytes}{Environment.NewLine}");

                Assert.Equal(count, removed);
                Assert.Equal(0, identities.Count);
                Assert.Equal(identities.Bloom.MemoryBytes, identities.EstimatedBytes);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// Heap cost and 1,000 duplicate lookups are recorded for increasing identity populations.
        /// The test asserts identity count and a fixed Bloom budget, not a heap slope.
        /// </summary>
        /// <param name="count">Identity population allocated in this theory case.</param>
        [Theory]
        [InlineData(20_000)]
        [InlineData(50_000)]
        [InlineData(100_000)]
        public async Task IdentityRetention_HeapGrowsLinearlyWithPopulation(int count)
        {
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory(), bloomMemoryBytes: 8L * 1024 * 1024);
            try
            {
                var allocator = new VectorNNTPD.NumberingService.Allocation.NumberingAllocator(
                    catalogue,
                    NumberingTestSupport.CreateAllocatorOptions(200_000),
                    TimeProvider.System,
                    identities);
                allocator.SetLease(lease);

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
                var allocateStart = Stopwatch.GetTimestamp();
                for (var i = 0; i < count; i++)
                {
                    var batch = await NumberingTestSupport.AllocateAsync(allocator, $"<scale{count}-{i}@example.test>", (ulong)i + 1, "alt.test");
                    Assert.False(batch.Rejected);
                }

                var allocateMs = Stopwatch.GetElapsedTime(allocateStart).TotalMilliseconds;
                var lookupStart = Stopwatch.GetTimestamp();
                for (var i = 0; i < 1_000; i++)
                {
                    var replay = await NumberingTestSupport.AllocateAsync(allocator, $"<scale{count}-{i}@example.test>", (ulong)i + 1, "alt.test");
                    Assert.True(replay.Duplicate);
                }

                var lookupMs = Stopwatch.GetElapsedTime(lookupStart).TotalMilliseconds;
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapAfter = GC.GetTotalMemory(forceFullCollection: true);
                var info = GC.GetGCMemoryInfo();
                var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
                Directory.CreateDirectory(reportDirectory);
                await File.AppendAllTextAsync(
                    Path.Combine(reportDirectory, "identity-scale.txt"),
                    $"count={count} heap_bytes_per_identity={(heapAfter - heapBefore) / (double)count:F1} allocate_ops_per_sec={count / Math.Max(allocateMs / 1000d, 0.001):F1} lookup_ms_per_1000={lookupMs:F3} gen2={GC.CollectionCount(2)} loh={info.GenerationInfo[3].SizeAfterBytes} estimated={identities.EstimatedBytes} database={identities.DatabaseBytes}{Environment.NewLine}");

                Assert.Equal(count, identities.Count);
                Assert.Equal(8L * 1024 * 1024, identities.Bloom.MemoryBytes);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// Measures retained managed memory for the membership index and the in-process OverviewDB simulator.
        /// Skips unless <c>VECTORNNTP_NUMBERING_MEMORY=1</c>. Writes local evidence under <c>.artifacts/numbering-bench</c>.
        /// </summary>
        [Fact]
        public void MembershipAndSimulatorMemory_ReportsRetainedBytesByComponent()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_MEMORY"), "1", StringComparison.Ordinal))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_MEMORY=1 to run membership and simulator memory measurements.");
            }

            const int count = 200_000;
            var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
            Directory.CreateDirectory(reportDirectory);
            var membership = MeasureMembershipIndexMemory(count);
            var simulator = MeasureSimulatorMemory(count);
            File.WriteAllText(
                Path.Combine(reportDirectory, "memory-breakdown.txt"),
                membership + Environment.NewLine + simulator + Environment.NewLine);
        }

        /// <summary>Inserts memberships and records managed heap, working set, SQLite cache, and database bytes.</summary>
        private static string MeasureMembershipIndexMemory(int count)
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, bloomMemoryBytes: 8L * 1024 * 1024);
            try
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
                var workingBefore = Process.GetCurrentProcess().WorkingSet64;
                const int batchSize = 256;
                var batch = new List<VectorNNTPD.NumberingService.Allocation.AllocationRecord>(batchSize);
                var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                for (var i = 0; i < count; i++)
                {
                    batch.Add(CreateMemoryRecord(i, now));
                    if (batch.Count == batchSize)
                    {
                        identities.Insert(batch);
                        batch.Clear();
                    }
                }

                if (batch.Count > 0)
                {
                    identities.Insert(batch);
                }

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapAfter = GC.GetTotalMemory(forceFullCollection: true);
                var process = Process.GetCurrentProcess();
                process.Refresh();
                var sqlite = ReadMembershipSqliteMemory(identities.DatabasePath);
                return string.Join(
                    ';',
                    "component=membership_index",
                    $"count={identities.Count}",
                    $"bloom_bytes={identities.Bloom.MemoryBytes}",
                    $"database_bytes={identities.DatabaseBytes}",
                    $"bytes_per_identity_disk={identities.DatabaseBytes / (double)Math.Max(1, identities.Count):F1}",
                    $"heap_before={heapBefore}",
                    $"heap_after_forced={heapAfter}",
                    $"heap_delta={heapAfter - heapBefore}",
                    $"heap_bytes_per_identity={(heapAfter - heapBefore) / (double)count:F1}",
                    $"working_set_before={workingBefore}",
                    $"working_set_after={process.WorkingSet64}",
                    sqlite);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Commits simulator memberships and records retained managed heap per membership.</summary>
        private static string MeasureSimulatorMemory(int count)
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using var store = new VectorNNTPD.NumberingService.Simulator.SimulatorStore(directory);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
            var workingBefore = Process.GetCurrentProcess().WorkingSet64;
            for (var i = 0; i < count; i++)
            {
                store.Commit(CreateSimulatorNmob((ulong)i + 1, $"<sim{i}@example.test>"));
                if ((i + 1) % 1024 == 0)
                {
                    store.MarkDispatched(store.LoadPending(1024).ConvertAll(static row => row.Id));
                }
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var heapAfter = GC.GetTotalMemory(forceFullCollection: true);
            var process = Process.GetCurrentProcess();
            process.Refresh();
            var logBytes = new FileInfo(Path.Combine(directory, "simulator.log")).Length;
            return string.Join(
                ';',
                "component=overviewdb_simulator",
                $"count={store.MembershipCount}",
                $"log_bytes={logBytes}",
                $"heap_before={heapBefore}",
                $"heap_after_forced={heapAfter}",
                $"heap_delta={heapAfter - heapBefore}",
                $"heap_bytes_per_membership={(heapAfter - heapBefore) / (double)count:F1}",
                $"working_set_before={workingBefore}",
                $"working_set_after={process.WorkingSet64}");
        }

        /// <summary>Reads SQLite page and cache pragmas from the membership database.</summary>
        private static string ReadMembershipSqliteMemory(string databasePath)
        {
            using var connection = new Microsoft.Data.Sqlite.SqliteConnection(new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Mode = Microsoft.Data.Sqlite.SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            return string.Join(
                ';',
                $"sqlite_page_size={Scalar(connection, "PRAGMA page_size;")}",
                $"sqlite_page_count={Scalar(connection, "PRAGMA page_count;")}",
                $"sqlite_cache_size={Scalar(connection, "PRAGMA cache_size;")}",
                $"sqlite_mmap_size={Scalar(connection, "PRAGMA mmap_size;")}",
                $"sqlite_freelist_count={Scalar(connection, "PRAGMA freelist_count;")}");
        }

        /// <summary>Executes one scalar SQLite pragma.</summary>
        private static object Scalar(Microsoft.Data.Sqlite.SqliteConnection connection, string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            return command.ExecuteScalar() ?? 0;
        }

        /// <summary>Creates a membership record for the memory measurement.</summary>
        private static VectorNNTPD.NumberingService.Allocation.AllocationRecord CreateMemoryRecord(int index, long allocatedUnixMs)
        {
            var group = "alt.test"u8.ToArray();
            var messageIdOctets = System.Text.Encoding.ASCII.GetBytes($"<memcap{index}@example.test>");
            var groupHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
            var messageHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
            var identity = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.IdentityLength];
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashGroup(group, groupHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashMessageId(messageIdOctets, messageHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return new VectorNNTPD.NumberingService.Allocation.AllocationRecord
            {
                Identity = identity,
                ArticleNumber = (ulong)index + 1,
                AllocationGeneration = (ulong)index + 1,
                OwnerGeneration = 1,
                ProducerId = 1,
                ProducerSeq = (ulong)index + 1,
                AllocatedUnixMs = allocatedUnixMs,
                State = VectorNNTPD.NumberingService.Allocation.AllocationState.Allocated,
                GroupOctets = group,
                MessageIdOctets = messageIdOctets,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                OverviewPayload = NumberingTestSupport.EncodeOverview($"<memcap{index}@example.test>", "alt.test"),
            };
        }

        /// <summary>Builds one simulator NMOB record for <c>alt.test</c>.</summary>
        private static VectorNNTPD.Common.Messaging.Numbering.NmobRecord CreateSimulatorNmob(ulong article, string messageId)
        {
            var payload = NumberingTestSupport.EncodeOverview(messageId, article, "alt.test");
            var groupHash = new byte[32];
            var messageHash = new byte[32];
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashGroup("alt.test"u8, groupHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashMessageId(System.Text.Encoding.ASCII.GetBytes(messageId), messageHash);
            return new VectorNNTPD.Common.Messaging.Numbering.NmobRecord
            {
                OwnerGeneration = 1,
                AllocationGeneration = article,
                ArticleNumber = article,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                GroupOctets = "alt.test"u8.ToArray(),
                OverviewPayload = payload,
            };
        }

        /// <summary>Walks parents of the test output directory until <c>VectorNNTPD.slnx</c> is found.</summary>
        /// <returns>The repository root that contains <c>VectorNNTPD.slnx</c>.</returns>
        /// <exception cref="InvalidOperationException">The solution file was not found above the test output directory.</exception>
        private static string FindRepositoryRoot()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "VectorNNTPD.slnx")))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }

            throw new InvalidOperationException("VectorNNTPD.slnx was not found above the test output directory.");
        }
    }
}
