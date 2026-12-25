using System.Diagnostics;
using System.Text;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;
using VectorNNTPD.NumberingService.Tests.Publication;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>
    /// Opt-in membership-index capacity, rebuild, and cleanup measurements written under
    /// <c>.artifacts/numbering-bench</c>. These timings are local evidence, not a CI baseline.
    /// </summary>
    public sealed class IdentityCapacityTests
    {
        /// <summary>
        /// Inserts increasing identity populations, records database growth, Bloom rebuild cost,
        /// cleanup throughput, and whether deletion returns disk space.
        /// Skips unless <c>VECTORNNTP_NUMBERING_CAPACITY=1</c>.
        /// </summary>
        [Fact]
        public async Task MembershipCapacity_ReportsGrowthRebuildAndCleanup()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_CAPACITY"), "1", StringComparison.Ordinal))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_CAPACITY=1 to run membership capacity measurements.");
            }

            var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
            Directory.CreateDirectory(reportDirectory);
            var lines = new List<string>();
            foreach (var count in new[] { 20_000, 450_000, 1_000_000, 5_000_000 })
            {
                lines.Add(await MeasurePopulationAsync(count, 8L * 1024 * 1024));
                if (count <= 1_000_000)
                {
                    lines.Add(await MeasureRebuildOnlyAsync(count, 536_870_912));
                }
            }

            lines.Add(await MeasureCleanupAndDiskReturnAsync(100_000));
            await File.WriteAllLinesAsync(Path.Combine(reportDirectory, "membership-capacity.txt"), lines);
        }

        /// <summary>Inserts <paramref name="count"/> identities and records size, insert rate, and rebuild cost.</summary>
        private static async Task<string> MeasurePopulationAsync(int count, long bloomMemoryBytes)
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var process = Process.GetCurrentProcess();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
            process.Refresh();
            var workingBefore = process.WorkingSet64;
            var cpuBefore = process.TotalProcessorTime;
            var insertStart = Stopwatch.GetTimestamp();
            using (var store = new MembershipStore(Path.Combine(directory, MembershipIndex.DatabaseFileName)))
            {
                const int batchSize = 256;
                var batch = new List<AllocationRecord>(batchSize);
                for (var i = 0; i < count; i++)
                {
                    batch.Add(CreateRecord(i, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()));
                    if (batch.Count == batchSize)
                    {
                        store.Insert(batch);
                        batch.Clear();
                    }
                }

                if (batch.Count > 0)
                {
                    store.Insert(batch);
                }
            }

            var insertMs = Stopwatch.GetElapsedTime(insertStart).TotalMilliseconds;
            var databaseBytes = DatabaseBytes(directory);
            var rebuildStart = Stopwatch.GetTimestamp();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, bloomMemoryBytes: bloomMemoryBytes);
            try
            {
                var rebuildMs = Stopwatch.GetElapsedTime(rebuildStart).TotalMilliseconds;
                process.Refresh();
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                var heapAfter = GC.GetTotalMemory(forceFullCollection: true);
                var lookupStart = Stopwatch.GetTimestamp();
                var group = "alt.test"u8.ToArray();
                for (var i = 0; i < 1_000; i++)
                {
                    var messageId = Encoding.ASCII.GetBytes($"<cap{i}@example.test>");
                    Assert.True(identities.TryGet(HashIdentity(group, messageId), group, messageId, out _));
                }

                var lookupMs = Stopwatch.GetElapsedTime(lookupStart).TotalMilliseconds;
                return string.Join(
                    ';',
                    $"count={count}",
                    $"bloom_bytes={identities.Bloom.MemoryBytes}",
                    $"insert_ms={insertMs:F1}",
                    $"insert_ops_per_sec={count / Math.Max(insertMs / 1000d, 0.001):F1}",
                    $"database_bytes={databaseBytes}",
                    $"bytes_per_identity={databaseBytes / (double)count:F1}",
                    $"rebuild_ms={rebuildMs:F1}",
                    $"rebuild_ids_per_sec={count / Math.Max(rebuildMs / 1000d, 0.001):F1}",
                    $"cpu_ms={(process.TotalProcessorTime - cpuBefore).TotalMilliseconds:F1}",
                    $"working_set_before={workingBefore}",
                    $"working_set_after={process.WorkingSet64}",
                    $"heap_before={heapBefore}",
                    $"heap_after_forced={heapAfter}",
                    $"lookup_hit_ms_per_1000={lookupMs:F3}",
                    $"bloom_complete={identities.BloomComplete}",
                    $"identity_count={identities.Count}");
            }
            finally
            {
                identities.Dispose();
                TryDeleteDirectory(directory);
            }
        }

        /// <summary>Rebuilds a populated database with the requested Bloom budget without reinserting.</summary>
        private static async Task<string> MeasureRebuildOnlyAsync(int count, long bloomMemoryBytes)
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            using (var store = new MembershipStore(Path.Combine(directory, MembershipIndex.DatabaseFileName)))
            {
                const int batchSize = 256;
                var batch = new List<AllocationRecord>(batchSize);
                var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                for (var i = 0; i < count; i++)
                {
                    batch.Add(CreateRecord(i, now));
                    if (batch.Count == batchSize)
                    {
                        store.Insert(batch);
                        batch.Clear();
                    }
                }

                if (batch.Count > 0)
                {
                    store.Insert(batch);
                }
            }

            var process = Process.GetCurrentProcess();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
            process.Refresh();
            var workingBefore = process.WorkingSet64;
            var cpuBefore = process.TotalProcessorTime;
            var rebuildStart = Stopwatch.GetTimestamp();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, bloomMemoryBytes: bloomMemoryBytes);
            try
            {
                var rebuildMs = Stopwatch.GetElapsedTime(rebuildStart).TotalMilliseconds;
                process.Refresh();
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                await Task.CompletedTask;
                return string.Join(
                    ';',
                    $"rebuild_only_count={count}",
                    $"bloom_bytes={identities.Bloom.MemoryBytes}",
                    $"database_bytes={identities.DatabaseBytes}",
                    $"rebuild_ms={rebuildMs:F1}",
                    $"cpu_ms={(process.TotalProcessorTime - cpuBefore).TotalMilliseconds:F1}",
                    $"working_set_before={workingBefore}",
                    $"working_set_after={process.WorkingSet64}",
                    $"heap_before={heapBefore}",
                    $"heap_after_forced={GC.GetTotalMemory(forceFullCollection: true)}",
                    $"bloom_complete={identities.BloomComplete}");
            }
            finally
            {
                identities.Dispose();
                TryDeleteDirectory(directory);
            }
        }

        /// <summary>Expires a populated index and records cleanup rate and post-delete file size.</summary>
        private static async Task<string> MeasureCleanupAndDiskReturnAsync(int count)
        {
            var clock = new ManualTimeProvider();
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(
                directory,
                TimeSpan.FromSeconds(5),
                clock,
                8L * 1024 * 1024);
            try
            {
                var now = clock.GetUtcNow().ToUnixTimeMilliseconds();
                const int batchSize = 256;
                var batch = new List<AllocationRecord>(batchSize);
                for (var i = 0; i < count; i++)
                {
                    batch.Add(CreateRecord(i, now));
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

                var bytesBefore = identities.DatabaseBytes;
                clock.Advance(TimeSpan.FromSeconds(6));
                var expireStart = Stopwatch.GetTimestamp();
                var removed = identities.Expire();
                var expireMs = Stopwatch.GetElapsedTime(expireStart).TotalMilliseconds;
                var bytesAfterExpire = identities.DatabaseBytes;
                identities.Dispose();
                var bytesAfterDispose = DatabaseBytes(directory);
                await Task.CompletedTask;
                return string.Join(
                    ';',
                    $"cleanup_count={count}",
                    $"removed={removed}",
                    $"expire_ms={expireMs:F1}",
                    $"cleanup_rows_per_sec={removed / Math.Max(expireMs / 1000d, 0.001):F1}",
                    $"database_bytes_before={bytesBefore}",
                    $"database_bytes_after_expire={bytesAfterExpire}",
                    $"database_bytes_after_dispose={bytesAfterDispose}");
            }
            finally
            {
                identities.Dispose();
                TryDeleteDirectory(directory);
            }
        }

        /// <summary>Creates a membership record for capacity insertion.</summary>
        private static AllocationRecord CreateRecord(int index, long allocatedUnixMs)
        {
            var group = "alt.test"u8.ToArray();
            var messageIdOctets = Encoding.ASCII.GetBytes($"<cap{index}@example.test>");
            var groupHash = new byte[NumberingLimits.HashLength];
            var messageHash = new byte[NumberingLimits.HashLength];
            var identity = new byte[NumberingLimits.IdentityLength];
            NumberingIdentity.HashGroup(group, groupHash);
            NumberingIdentity.HashMessageId(messageIdOctets, messageHash);
            NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return new AllocationRecord
            {
                Identity = identity,
                ArticleNumber = (ulong)index + 1,
                AllocationGeneration = (ulong)index + 1,
                OwnerGeneration = 1,
                ProducerId = 1,
                ProducerSeq = (ulong)index + 1,
                AllocatedUnixMs = allocatedUnixMs,
                State = AllocationState.Allocated,
                GroupOctets = group,
                MessageIdOctets = messageIdOctets,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                OverviewPayload = NumberingTestSupport.EncodeOverview($"<cap{index}@example.test>", "alt.test"),
            };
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

        /// <summary>Gets membership database, WAL, and SHM bytes.</summary>
        private static long DatabaseBytes(string directory)
        {
            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            return FileLength(path) + FileLength(path + "-wal") + FileLength(path + "-shm");
        }

        /// <summary>Gets a file length, or 0 when the file is absent.</summary>
        private static long FileLength(string path) => File.Exists(path) ? new FileInfo(path).Length : 0;

        /// <summary>Deletes a measurement directory without failing the report.</summary>
        private static void TryDeleteDirectory(string directory)
        {
            try
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, recursive: true);
                }
            }
            catch (IOException)
            {
            }
        }

        /// <summary>Walks parents of the test output directory until <c>VectorNNTPD.slnx</c> is found.</summary>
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
