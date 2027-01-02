using System.Diagnostics;
using System.Security.Cryptography;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Log;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class PartitionWriterExclusivityTests
    {
        [Fact]
        public async Task FirstOpen_AcquiresPartitionWriterOwnership()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<owner@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            Assert.Equal(1, partition.RecordCount);
            Assert.True(File.Exists(Path.Combine(directory, ExclusiveWriterLock.FileName)));
            Assert.True(File.Exists(Path.Combine(directory, "log", ExclusiveWriterLock.FileName)));
        }

        [Fact]
        public async Task SecondProcess_CannotOpenTheSamePartitionConcurrently()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            using var child = StartKillIngest(directory);
            try
            {
                await WaitForDurableIngestAsync(directory, 5);
                var error = await Assert.ThrowsAsync<OverviewStoreException>(
                    () => OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)));
                Assert.Contains("Exclusive partition writer ownership", error.Message, StringComparison.Ordinal);
                Assert.False(child.HasExited);
            }
            finally
            {
                Kill(child);
            }
        }

        [Fact]
        public async Task Ownership_IsAvailableAfterCleanDispose()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(
                    PartitionTestSupport.Batch(1, 1, ("<dispose@example.com>", "alt.test", 10)),
                    TestContext.Current.CancellationToken);
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.Equal(1, reopened.RecordCount);
            Assert.True(File.Exists(Path.Combine(directory, ExclusiveWriterLock.FileName)));
        }

        [Fact]
        public async Task Ownership_IsAvailableAfterProcessTermination()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            using var child = StartKillIngest(directory);
            try
            {
                await WaitForDurableIngestAsync(directory, 5);
                Kill(child);
            }
            finally
            {
                Kill(child);
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.True(reopened.RecordCount >= 5);
        }

        [Fact]
        public async Task FailedAcquisition_DoesNotOpenOrModifyThePartitionLog()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var holder = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await holder.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<held@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            var before = SnapshotDurableFiles(directory);

            using var child = StartKillIngest(directory);
            try
            {
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (!child.HasExited && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(20, TestContext.Current.CancellationToken);
                }

                Assert.True(child.HasExited, "The second writer process did not fail closed.");
                Assert.NotEqual(0, child.ExitCode);
            }
            finally
            {
                Kill(child);
            }

            var after = SnapshotDurableFiles(directory);
            Assert.Equal(before.Count, after.Count);
            foreach (var pair in before)
            {
                Assert.True(after.TryGetValue(pair.Key, out var hash), pair.Key);
                Assert.Equal(pair.Value, hash);
            }

            Assert.Equal(1, holder.RecordCount);
        }

        [Fact]
        public async Task DifferentPartitions_CanBeOpenedConcurrentlyBySeparateProcesses()
        {
            var first = PartitionTestSupport.CreateDirectory();
            var second = PartitionTestSupport.CreateDirectory();
            using var childA = StartKillIngest(first);
            using var childB = StartKillIngest(second);
            try
            {
                await WaitForDurableIngestAsync(first, 5);
                await WaitForDurableIngestAsync(second, 5);
                Assert.False(childA.HasExited);
                Assert.False(childB.HasExited);
            }
            finally
            {
                Kill(childA);
                Kill(childB);
            }
        }

        [Fact]
        public async Task SameServerIdentity_DoesNotPermitDuplicateProcessOwnership()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.CreateNewsgroupWithTailAsync(3, "alt.test"u8.ToArray(), 3, 16);
            var options = PartitionTestSupport.Options(directory);
            options = new PartitionOptions
            {
                Directory = options.Directory,
                PartitionId = options.PartitionId,
                MaxPendingRecords = options.MaxPendingRecords,
                CommitInterval = options.CommitInterval,
                MaxSegmentBytes = options.MaxSegmentBytes,
                Placement = catalogue,
            };

            await using var holder = await OverviewPartition.OpenAsync(options);
            using var child = StartKillIngest(directory);
            try
            {
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (!child.HasExited && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(20, TestContext.Current.CancellationToken);
                }

                Assert.True(child.HasExited, "A second process opened a partition already owned by this server identity.");
                Assert.NotEqual(0, child.ExitCode);
                var error = await Assert.ThrowsAsync<OverviewStoreException>(() => OverviewPartition.OpenAsync(options));
                Assert.Contains("Exclusive partition writer ownership", error.Message, StringComparison.Ordinal);
            }
            finally
            {
                Kill(child);
            }

            Assert.Equal(0, holder.RecordCount);
        }

        [Fact]
        public async Task StaleGeneration_RemainsFencedAfterWriterLock()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.CreateNewsgroupWithTailAsync(3, "alt.test"u8.ToArray(), 3, 16);
            var options = new PartitionOptions
            {
                Directory = directory,
                PartitionId = 3,
                MaxPendingRecords = 1,
                CommitInterval = TimeSpan.Zero,
                Placement = catalogue,
            };

            await using var partition = await OverviewPartition.OpenAsync(options);
            await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<gen@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            await catalogue.TransitionOwnershipAsync(3, 1, 1, OverviewDbPartitionState.Open);
            var error = await Assert.ThrowsAsync<OverviewStoreException>(
                () => partition.IngestAsync(
                    PartitionTestSupport.Batch(1, 2, ("<stale@example.com>", "alt.test", 11)),
                    TestContext.Current.CancellationToken));
            Assert.Contains("generation", error.ToString(), StringComparison.OrdinalIgnoreCase);
            Assert.Equal(1, partition.RecordCount);
        }

        [Fact]
        public async Task LostFence_DoesNotAcknowledgeTheAppend()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var inner = new InMemoryOverviewDbPlacementCatalogue(1);
            await inner.CreateNewsgroupWithTailAsync(3, "alt.test"u8.ToArray(), 3, 16);
            var catalogue = new ConfirmFailingCatalogue(inner);
            var options = new PartitionOptions
            {
                Directory = directory,
                PartitionId = 3,
                MaxPendingRecords = 1,
                CommitInterval = TimeSpan.Zero,
                Placement = catalogue,
            };

            await using var partition = await OverviewPartition.OpenAsync(options);
            catalogue.FailConfirm = true;
            var error = await Assert.ThrowsAsync<OverviewStoreException>(
                () => partition.IngestAsync(
                    PartitionTestSupport.Batch(1, 1, ("<fence@example.com>", "alt.test", 10)),
                    TestContext.Current.CancellationToken));
            Assert.Contains("fence", error.ToString(), StringComparison.OrdinalIgnoreCase);
            Assert.Equal(0, partition.RecordCount);
        }

        [Fact]
        public async Task ShutdownStartupOverlap_SecondOpenFailsUntilTheFirstWriterReleases()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            using var child = StartKillIngest(directory);
            try
            {
                await WaitForDurableIngestAsync(directory, 5);
                await Assert.ThrowsAsync<OverviewStoreException>(
                    () => OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)));
                Kill(child);
            }
            finally
            {
                Kill(child);
            }

            await using var replacement = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.True(replacement.RecordCount >= 5);
        }

        [Fact]
        public async Task SecondProcess_CannotOpenTheSameLogDirectoryConcurrently()
        {
            var directory = LogTestSupport.CreateDirectory();
            using var child = StartKillHost(directory);
            try
            {
                await WaitForDurableLogAsync(directory, 5);
                var error = await Assert.ThrowsAsync<AppendLogException>(
                    () => DurableAppendLog.OpenAsync(LogTestSupport.Options(directory)));
                Assert.Contains("Exclusive log writer ownership", error.Message, StringComparison.Ordinal);
                Assert.False(child.HasExited);
            }
            finally
            {
                Kill(child);
            }
        }

        private static Process StartKillIngest(string directory)
        {
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--kill-ingest", directory, "3" },
                UseShellExecute = false,
            };
            return Process.Start(start)!;
        }

        private static Process StartKillHost(string directory)
        {
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--kill-host", directory, "3" },
                UseShellExecute = false,
            };
            return Process.Start(start)!;
        }

        private static async Task WaitForDurableIngestAsync(string directory, int minimum)
        {
            var progressPath = Path.Combine(directory, "progress.txt");
            var deadline = DateTime.UtcNow.AddSeconds(20);
            var durable = 0;
            while (DateTime.UtcNow < deadline)
            {
                if (File.Exists(progressPath) && int.TryParse(await ReadSharedTextAsync(progressPath), out durable) && durable >= minimum)
                {
                    return;
                }

                await Task.Delay(20, TestContext.Current.CancellationToken);
            }

            Assert.Fail("Child process did not report a durable ingest.");
        }

        private static async Task WaitForDurableLogAsync(string directory, ulong minimum)
        {
            var progressPath = Path.Combine(directory, "progress.txt");
            var deadline = DateTime.UtcNow.AddSeconds(20);
            ulong durable = 0;
            while (DateTime.UtcNow < deadline)
            {
                if (File.Exists(progressPath) && ulong.TryParse(await ReadSharedTextAsync(progressPath), out durable) && durable >= minimum)
                {
                    return;
                }

                await Task.Delay(20, TestContext.Current.CancellationToken);
            }

            Assert.Fail("Child process did not report a durable append.");
        }

        private static async Task<string> ReadSharedTextAsync(string path)
        {
            await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            using var reader = new StreamReader(stream);
            return await reader.ReadToEndAsync(TestContext.Current.CancellationToken);
        }

        private static Dictionary<string, string> SnapshotDurableFiles(string directory)
        {
            var snapshot = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var path in Directory.GetFiles(directory, "*", SearchOption.AllDirectories))
            {
                var name = Path.GetFileName(path);
                if (string.Equals(name, ExclusiveWriterLock.FileName, StringComparison.OrdinalIgnoreCase)
                    || string.Equals(name, "progress.txt", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                snapshot[Path.GetRelativePath(directory, path)] = Convert.ToHexString(SHA256.HashData(stream));
            }

            return snapshot;
        }

        private static void Kill(Process process)
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit();
            }
        }

        private sealed class ConfirmFailingCatalogue : IOverviewDbPlacementCatalogue
        {
            private readonly IOverviewDbPlacementCatalogue _inner;

            public ConfirmFailingCatalogue(IOverviewDbPlacementCatalogue inner) => _inner = inner;

            public bool FailConfirm { get; set; }

            public int LocalServerId => _inner.LocalServerId;

            public Task VerifySchemaAsync(CancellationToken cancellationToken = default) =>
                _inner.VerifySchemaAsync(cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(string endpoint, CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, cancellationToken);

            public Task<OverviewDbServerRecord> GetServerAsync(int serverId, CancellationToken cancellationToken = default) =>
                _inner.GetServerAsync(serverId, cancellationToken);

            public Task<OverviewDbPartitionRecord> GetPartitionAsync(ulong partitionId, CancellationToken cancellationToken = default) =>
                _inner.GetPartitionAsync(partitionId, cancellationToken);

            public Task<OverviewDbNewsgroupRecord> GetNewsgroupAsync(ulong newsgroupId, CancellationToken cancellationToken = default) =>
                _inner.GetNewsgroupAsync(newsgroupId, cancellationToken);

            public Task<OverviewDbNewsgroupRecord> GetNewsgroupByNameAsync(ReadOnlyMemory<byte> name, CancellationToken cancellationToken = default) =>
                _inner.GetNewsgroupByNameAsync(name, cancellationToken);

            public Task<OverviewDbPartitionRecord> CreateNewsgroupWithTailAsync(
                ulong newsgroupId,
                ReadOnlyMemory<byte> name,
                ulong partitionId,
                ulong grantSize,
                CancellationToken cancellationToken = default) =>
                _inner.CreateNewsgroupWithTailAsync(newsgroupId, name, partitionId, grantSize, cancellationToken);

            public Task<OverviewDbPartitionRecord> EnsureLocalOwnerAsync(ulong partitionId, CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalOwnerAsync(partitionId, cancellationToken);

            public async Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
                ulong partitionId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default)
            {
                var fence = await _inner.AcquireAppendFenceAsync(partitionId, expectedGeneration, cancellationToken)
                    .ConfigureAwait(false);
                return new ConfirmFailingFence(fence, this);
            }

            public Task<OverviewDbGrantRecord> EnsureGrantAsync(
                ulong newsgroupId,
                ulong partitionId,
                ulong generation,
                CancellationToken cancellationToken = default) =>
                _inner.EnsureGrantAsync(newsgroupId, partitionId, generation, cancellationToken);

            public Task PersistNextArticleNumberAsync(
                ulong partitionId,
                ulong generation,
                ulong nextArticleNumber,
                CancellationToken cancellationToken = default) =>
                _inner.PersistNextArticleNumberAsync(partitionId, generation, nextArticleNumber, cancellationToken);

            public Task<OverviewDbPartitionRecord> TransitionOwnershipAsync(
                ulong partitionId,
                ulong expectedGeneration,
                int newServerId,
                OverviewDbPartitionState newState,
                CancellationToken cancellationToken = default) =>
                _inner.TransitionOwnershipAsync(partitionId, expectedGeneration, newServerId, newState, cancellationToken);

            public Task<ulong> AssignProducerSequenceAsync(
                ulong partitionId,
                ulong producerId,
                ulong producerSeq,
                ulong generation,
                CancellationToken cancellationToken = default) =>
                _inner.AssignProducerSequenceAsync(partitionId, producerId, producerSeq, generation, cancellationToken);

            public Task<OverviewDbProducerStreamRecord[]> GetProducerStreamsAsync(
                ulong partitionId,
                CancellationToken cancellationToken = default) =>
                _inner.GetProducerStreamsAsync(partitionId, cancellationToken);

            public Task<OverviewDbPartitionRecord> TryCompleteDrainAsync(
                ulong partitionId,
                ulong generation,
                CancellationToken cancellationToken = default) =>
                _inner.TryCompleteDrainAsync(partitionId, generation, cancellationToken);

            public Task<OverviewDbPartitionRecord> MarkDrainCompleteAsync(
                ulong partitionId,
                ulong generation,
                CancellationToken cancellationToken = default) =>
                _inner.MarkDrainCompleteAsync(partitionId, generation, cancellationToken);

            public Task<OverviewDbPartitionRecord> BeginReplacementTailAsync(
                ulong newsgroupId,
                ulong previousPartitionId,
                int ownerServerId,
                CancellationToken cancellationToken = default) =>
                _inner.BeginReplacementTailAsync(newsgroupId, previousPartitionId, ownerServerId, cancellationToken);

            public Task<OverviewDbPartitionRecord> CompleteReplacementTailAsync(
                ulong previousPartitionId,
                CancellationToken cancellationToken = default) =>
                _inner.CompleteReplacementTailAsync(previousPartitionId, cancellationToken);

            public Task<OverviewDbPartitionRecord?> TryGetReplacementTailAsync(
                ulong previousPartitionId,
                CancellationToken cancellationToken = default) =>
                _inner.TryGetReplacementTailAsync(previousPartitionId, cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
                string endpoint,
                string locatorEndpoint,
                CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, locatorEndpoint, cancellationToken);

            public Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default) =>
                _inner.ListPartitionsAsync(cancellationToken);

            public Task<OverviewDbLocatorShardRecord[]> ListLocatorShardsAsync(CancellationToken cancellationToken = default) =>
                _inner.ListLocatorShardsAsync(cancellationToken);

            public Task<OverviewDbLocatorShardRecord[]> ListLocallyOwnedLocatorShardsAsync(
                CancellationToken cancellationToken = default) =>
                _inner.ListLocallyOwnedLocatorShardsAsync(cancellationToken);

            public Task<OverviewDbLocatorShardRecord> GetLocatorShardAsync(
                ulong shardId,
                CancellationToken cancellationToken = default) =>
                _inner.GetLocatorShardAsync(shardId, cancellationToken);

            public Task<ulong> GetLocatorBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default) =>
                _inner.GetLocatorBucketShardAsync(bucketId, cancellationToken);

            public Task<IOverviewDbShardFence> AcquireShardFenceAsync(
                ulong shardId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.AcquireShardFenceAsync(shardId, expectedGeneration, cancellationToken);

            public Task<IOverviewDbShardFence> AcquireShardControlFenceAsync(
                ulong shardId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken);

            public Task<OverviewDbLocatorShardRecord> MarkLocatorShardStoreInitializedAsync(
                ulong shardId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.MarkLocatorShardStoreInitializedAsync(shardId, expectedGeneration, cancellationToken);

            public Task<OverviewDbLocatorShardRecord> MarkLocatorShardUnavailableAsync(
                ulong shardId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.MarkLocatorShardUnavailableAsync(shardId, expectedGeneration, cancellationToken);

            public Task<OverviewDbLocatorMovementRecord?> GetLocatorMovementAsync(
                ulong shardId,
                CancellationToken cancellationToken = default) =>
                _inner.GetLocatorMovementAsync(shardId, cancellationToken);

            public Task<OverviewDbLocatorMovementRecord> BeginLocatorMovementAsync(
                ulong shardId,
                int destinationServerId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.BeginLocatorMovementAsync(shardId, destinationServerId, expectedGeneration, cancellationToken);

            public Task<OverviewDbLocatorMovementRecord> UpdateLocatorMovementAsync(
                ulong movementId,
                OverviewDbLocatorMovementPhase phase,
                ulong sourceLogSeq,
                ulong destinationLogSeq,
                int recordCount,
                CancellationToken cancellationToken = default) =>
                _inner.UpdateLocatorMovementAsync(movementId, phase, sourceLogSeq, destinationLogSeq, recordCount, cancellationToken);

            public Task<OverviewDbLocatorShardRecord> SwitchLocatorMovementAsync(
                ulong movementId,
                CancellationToken cancellationToken = default) =>
                _inner.SwitchLocatorMovementAsync(movementId, cancellationToken);

            public Task<OverviewDbLocatorMovementRecord> CancelLocatorMovementAsync(
                ulong movementId,
                CancellationToken cancellationToken = default) =>
                _inner.CancelLocatorMovementAsync(movementId, cancellationToken);

            public Task<OverviewDbLocatorMovementRecord> CompleteLocatorMovementAsync(
                ulong movementId,
                CancellationToken cancellationToken = default) =>
                _inner.CompleteLocatorMovementAsync(movementId, cancellationToken);

            private sealed class ConfirmFailingFence : IOverviewDbAppendFence
            {
                private readonly IOverviewDbAppendFence _inner;
                private readonly ConfirmFailingCatalogue _catalogue;

                public ConfirmFailingFence(IOverviewDbAppendFence inner, ConfirmFailingCatalogue catalogue)
                {
                    _inner = inner;
                    _catalogue = catalogue;
                }

                public ulong PartitionId => _inner.PartitionId;

                public ulong Generation => _inner.Generation;

                public int ServerId => _inner.ServerId;

                public Task ConfirmHeldAsync(CancellationToken cancellationToken = default)
                {
                    if (_catalogue.FailConfirm)
                    {
                        throw new OverviewDbPlacementException("Append fence connection was lost. Writes fail closed.");
                    }

                    return _inner.ConfirmHeldAsync(cancellationToken);
                }

                public ValueTask DisposeAsync() => _inner.DisposeAsync();
            }
        }
    }
}
