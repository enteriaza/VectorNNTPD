using System.Text;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>
    /// Membership-store failure paths: write refusal, disk exhaustion, cleanup, rebuild,
    /// and recovery of committed identities after storage becomes usable again.
    /// </summary>
    [Collection("MembershipStorageFailure")]
    public sealed class MembershipStorageFailureTests
    {
        /// <summary>
        /// A membership database that cannot be opened for write fails closed before allocation can insert.
        /// </summary>
        [Fact]
        public void UnwritableDatabase_FailsClosedOnOpen()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            var committed = CreateRecord("<readonly-committed@example.test>", 4, 1);
            try
            {
                identities.Insert([committed]);
            }
            finally
            {
                identities.Dispose();
            }

            var path = Path.Combine(directory, MembershipIndex.DatabaseFileName);
            SetWritable(directory, path, writable: false);
            try
            {
                Assert.Throws<InvalidOperationException>(() => NumberingTestSupport.OpenMembershipIndex(directory));
            }
            finally
            {
                SetWritable(directory, path, writable: true);
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.True(restored.TryGet(committed.Identity, committed.GroupOctets, committed.MessageIdOctets, out var found));
                Assert.Equal(4UL, found!.ArticleNumber);
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>
        /// Filling an isolated size-limited filesystem fails membership insertion closed, refuses later
        /// allocation, records cleanup and rebuild outcomes, and still replays the originally committed
        /// article number after space returns.
        /// </summary>
        [Fact]
        public async Task FullFilesystem_FailsInsertClosedAndRestartKeepsCommittedNumber()
        {
            var directory = CreateLimitedDirectoryOrSkip();
            var catalogue = new VectorNNTPD.NumberingService.Catalogue.InMemoryNumberingCatalogue();
            catalogue.AddGroup("alt.test");
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(10_000), TimeProvider.System, identities);
            allocator.SetLease(lease);
            AllocationBatch? first = null;
            var cleanupFailed = false;
            var rebuildFailed = false;
            try
            {
                first = await NumberingTestSupport.AllocateAsync(allocator, "<storage-first@example.test>", 1, "alt.test");
                Assert.False(first.Duplicate);

                FillUntilWriteFails(Path.Combine(directory, "filler.bin"));

                var failedClosed = false;
                for (var i = 0; i < 4_000; i++)
                {
                    try
                    {
                        var batch = await NumberingTestSupport.AllocateAsync(
                            allocator,
                            "<storage-fill-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.test>",
                            (ulong)(i + 2),
                            "alt.test");
                        if (batch.Unsettled)
                        {
                            failedClosed = true;
                            break;
                        }
                    }
                    catch (InvalidOperationException)
                    {
                        failedClosed = true;
                        break;
                    }
                }

                Assert.True(failedClosed);
                Assert.True(identities.IsExhausted);
                var refused = await NumberingTestSupport.AllocateAsync(allocator, "<storage-after@example.test>", 9_000, "alt.test");
                Assert.True(refused.Unsettled);

                try
                {
                    identities.Expire();
                }
                catch (Exception)
                {
                    cleanupFailed = true;
                }

                try
                {
                    identities.RebuildBloom();
                    Assert.False(identities.BloomComplete && rebuildFailed);
                }
                catch (Exception)
                {
                    rebuildFailed = true;
                    Assert.False(identities.BloomComplete);
                }
            }
            finally
            {
                identities.Dispose();
            }

            DeleteFiller(directory);
            var limitedRoot = Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_STORAGE_FAILURE_DIR");
            if (!string.IsNullOrWhiteSpace(limitedRoot))
            {
                File.WriteAllText(
                    Path.Combine(limitedRoot, "storage-failure-results.txt"),
                    "cleanup_failed=" + cleanupFailed + Environment.NewLine
                    + "rebuild_failed=" + rebuildFailed + Environment.NewLine);
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.True(restored.BloomComplete);
                var replayAllocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(10_000), TimeProvider.System, restored);
                replayAllocator.SetLease(lease);
                var replay = await NumberingTestSupport.AllocateAsync(replayAllocator, "<storage-first@example.test>", 9_001, "alt.test");
                Assert.True(replay.Duplicate);
                Assert.Equal(first!.Allocations[0].ArticleNumber, replay.Allocations[0].ArticleNumber);
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>Creates a unique directory on the isolated size-limited filesystem, or skips.</summary>
        private static string CreateLimitedDirectoryOrSkip()
        {
            var limitedRoot = Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_STORAGE_FAILURE_DIR");
            if (string.IsNullOrWhiteSpace(limitedRoot))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_STORAGE_FAILURE_DIR to an isolated size-limited directory to run disk-full membership tests.");
            }

            var directory = Path.Combine(limitedRoot, "vectornntp-numbering-full-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(directory);
            return directory;
        }

        /// <summary>Deletes the filler file used to exhaust the isolated filesystem.</summary>
        private static void DeleteFiller(string directory)
        {
            var filler = Path.Combine(directory, "filler.bin");
            if (File.Exists(filler))
            {
                File.Delete(filler);
            }
        }

        /// <summary>Makes membership database files and their directory writable or not.</summary>
        private static void SetWritable(string directory, string databasePath, bool writable)
        {
            if (OperatingSystem.IsWindows())
            {
                TryWindowsAcl(directory, writable);
                if (writable)
                {
                    foreach (var path in ExistingMembershipFiles(databasePath))
                    {
                        File.SetAttributes(path, FileAttributes.Normal);
                    }
                }

                return;
            }

            var fileMode = writable
                ? UnixFileMode.UserRead | UnixFileMode.UserWrite
                : UnixFileMode.UserRead | UnixFileMode.GroupRead;
            foreach (var path in ExistingMembershipFiles(databasePath))
            {
                File.SetUnixFileMode(path, fileMode);
            }

            var directoryMode = writable
                ? UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute
                    | UnixFileMode.GroupRead | UnixFileMode.GroupExecute
                : UnixFileMode.UserRead | UnixFileMode.UserExecute
                    | UnixFileMode.GroupRead | UnixFileMode.GroupExecute;
            File.SetUnixFileMode(directory, directoryMode);
        }

        /// <summary>Applies or removes a Windows deny-write ACL for the current user.</summary>
        private static void TryWindowsAcl(string directory, bool writable)
        {
            var identity = Environment.UserDomainName + "\\" + Environment.UserName;
            if (writable)
            {
                _ = RunHidden("icacls", "\"" + directory + "\" /remove:d \"" + identity + "\"");
                _ = RunHidden("icacls", "\"" + directory + "\" /grant \"" + identity + "\":(OI)(CI)F");
                return;
            }

            _ = RunHidden("icacls", "\"" + directory + "\" /deny \"" + identity + "\":(OI)(CI)W");
        }

        /// <summary>Runs a helper process used to change Windows ACLs.</summary>
        private static int RunHidden(string fileName, string arguments)
        {
            using var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo
            {
                FileName = fileName,
                Arguments = arguments,
                UseShellExecute = false,
                CreateNoWindow = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            });
            process?.WaitForExit(10_000);
            return process?.ExitCode ?? -1;
        }

        /// <summary>Returns existing membership database, WAL, and SHM paths.</summary>
        private static IEnumerable<string> ExistingMembershipFiles(string databasePath)
        {
            foreach (var path in new[] { databasePath, databasePath + "-wal", databasePath + "-shm" })
            {
                if (File.Exists(path))
                {
                    yield return path;
                }
            }
        }

        /// <summary>Writes a filler file until the isolated filesystem refuses more bytes.</summary>
        private static void FillUntilWriteFails(string path)
        {
            var buffer = new byte[64 * 1024];
            try
            {
                using var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None);
                while (true)
                {
                    stream.Write(buffer);
                    stream.Flush(flushToDisk: true);
                }
            }
            catch (IOException)
            {
            }
        }

        /// <summary>Creates a membership record for direct index insertion.</summary>
        private static AllocationRecord CreateRecord(string messageId, ulong articleNumber, ulong generation)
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
                AllocatedUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                State = AllocationState.Allocated,
                GroupOctets = group,
                MessageIdOctets = messageIdOctets,
                GroupHash = groupHash,
                MessageIdHash = messageHash,
                OverviewPayload = NumberingTestSupport.EncodeOverview(messageId, "alt.test"),
            };
        }
    }

    /// <summary>Serializes isolated membership storage-failure tests that share a size-limited filesystem.</summary>
    [CollectionDefinition("MembershipStorageFailure", DisableParallelization = true)]
    public sealed class MembershipStorageFailureCollection
    {
    }
}
