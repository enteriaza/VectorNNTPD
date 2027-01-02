using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewLocatorMovementTests
    {
        [Fact]
        public async Task Move_PublishesDestinationOwner_AndPreservesMembership()
        {
            await using var harness = await MoveHarness.CreateAsync();
            var messageId = "<move-one@example.com>"u8.ToArray();
            var shardId = await harness.Source.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
            await harness.SourceHost.GetShard(shardId).UpsertAsync(messageId, "alt.test"u8.ToArray(), 11, ulong.MaxValue);
            var otherId = FindOtherShardMessage(shardId);
            var otherShard = await harness.Source.GetLocatorBucketShardAsync(LocatorHash.BucketId(otherId));
            await harness.SourceHost.GetShard(otherShard).UpsertAsync(otherId, "alt.test"u8.ToArray(), 11, 3);

            var result = await harness.SourceMovement.MoveAsync(shardId, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Completed, result.Status);
            var live = await harness.Source.GetLocatorShardAsync(shardId);
            Assert.Equal(2, live.ServerId);
            Assert.Equal(2UL, live.Generation);
            Assert.Equal(OverviewDbLocatorShardState.Open, live.State);

            var found = await harness.DestHost.GetShard(shardId).LookupAsync(messageId);
            Assert.Single(found);
            Assert.Equal(ulong.MaxValue, found[0].ArticleNumber);
            Assert.True(found[0].MessageId.AsSpan().SequenceEqual(messageId));

            var other = await harness.SourceHost.GetShard(otherShard).LookupAsync(otherId);
            Assert.Single(other);

            var stale = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.SourceHost.GetShard(shardId).UpsertAsync(messageId, "alt.test"u8.ToArray(), 11, ulong.MaxValue));
            Assert.Contains("not open", stale.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task EmptyShard_MovesSuccessfully()
        {
            await using var harness = await MoveHarness.CreateAsync();
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Completed, result.Status);
            Assert.Equal(2, (await harness.Source.GetLocatorShardAsync(1)).ServerId);
            Assert.True(harness.DestHost.TryGetShard(1, out _));
        }

        [Fact]
        public async Task Writes_AreRejectedAfterQuiesce()
        {
            await using var harness = await MoveHarness.CreateAsync();
            var shard = harness.SourceHost.GetShard(1);
            await shard.QuiesceWritesAsync();
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => shard.UpsertAsync("<q@example.com>"u8.ToArray(), "alt.test"u8.ToArray(), 3, 1));
            Assert.Contains("unavailable for writes", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task UnavailableShard_LookupDoesNotReturnNotFound()
        {
            await using var harness = await MoveHarness.CreateAsync();
            await harness.Source.MarkLocatorShardUnavailableAsync(1, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.SourceHost.GetShard(1).LookupAsync("<missing@example.com>"u8.ToArray()));
            Assert.Contains("unavailable", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task RestartAfterCopy_ResumesAndCompletes()
        {
            var observer = new CheckpointObserver(LocatorMoveCheckpoint.AfterCopyBeforeQuiesce);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var messageId = "<resume@example.com>"u8.ToArray();
            var shardId = await harness.Source.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
            await harness.SourceHost.GetShard(shardId).UpsertAsync(messageId, "alt.test"u8.ToArray(), 4, 8);
            var interrupted = await harness.SourceMovement.MoveAsync(shardId, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Failed, interrupted.Status);
            var movement = await harness.Source.GetLocatorMovementAsync(shardId);
            Assert.NotNull(movement);
            Assert.Equal(1, (await harness.Source.GetLocatorShardAsync(shardId)).ServerId);

            observer.Enabled = false;
            var result = await harness.SourceMovement.MoveAsync(shardId, 2);
            Assert.True(
                result.Status == OverviewLocatorMoveStatus.Completed,
                result.Status + " " + result.Phase + " " + result.FailureReason);
            Assert.Equal(2, (await harness.Source.GetLocatorShardAsync(shardId)).ServerId);
        }

        [Fact]
        public async Task RestartAfterSwitch_CompletesDestinationActivation()
        {
            var observer = new CheckpointObserver(LocatorMoveCheckpoint.AfterSwitchBeforeActivate);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var interrupted = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Indeterminate, interrupted.Status);
            var live = await harness.Source.GetLocatorShardAsync(1);
            Assert.Equal(2, live.ServerId);
            Assert.Equal(OverviewDbLocatorShardState.Unavailable, live.State);
            Assert.False(harness.DestHost.TryGetShard(1, out _));

            await harness.DestMovement.RecoverAsync();
            live = await harness.Source.GetLocatorShardAsync(1);
            Assert.Equal(OverviewDbLocatorShardState.Open, live.State);
            Assert.True(harness.DestHost.TryGetShard(1, out _));
            Assert.Equal(2, live.ServerId);
        }

        [Fact]
        public async Task CancelBeforeSwitch_RestoresSource()
        {
            var observer = new BlockingObserver(LocatorMoveCheckpoint.AfterCopyBeforeQuiesce);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var move = harness.SourceMovement.MoveAsync(1, 2);
            await observer.Reached.Task;
            Assert.True(harness.SourceMovement.TryCancel(1));
            observer.Release.TrySetResult();
            var result = await move;
            Assert.Equal(OverviewLocatorMoveStatus.Cancelled, result.Status);
            Assert.Equal(1, (await harness.Source.GetLocatorShardAsync(1)).ServerId);
            Assert.Equal(OverviewDbLocatorShardState.Open, (await harness.Source.GetLocatorShardAsync(1)).State);
        }

        [Fact]
        public async Task MultipleGroupsAndMessageIds_PreserveExactAssignments()
        {
            await using var harness = await MoveHarness.CreateAsync();
            var first = FindShardMessage(1, "multi-a");
            var second = FindShardMessage(1, "multi-b");
            await harness.SourceHost.GetShard(1).UpsertAsync(first, "alt.test"u8.ToArray(), 11, ulong.MaxValue);
            await harness.SourceHost.GetShard(1).UpsertAsync(first, "alt.binary"u8.ToArray(), 12, 7);
            await harness.SourceHost.GetShard(1).UpsertAsync(second, "alt.test"u8.ToArray(), 11, 8);
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Completed, result.Status);
            var foundFirst = await harness.DestHost.GetShard(1).LookupAsync(first);
            Assert.Equal(2, foundFirst.Count);
            Assert.Contains(foundFirst, item => item.ArticleNumber == ulong.MaxValue && item.Newsgroup.AsSpan().SequenceEqual("alt.test"u8));
            Assert.Contains(foundFirst, item => item.ArticleNumber == 7 && item.PartitionId == 12);
            var foundSecond = await harness.DestHost.GetShard(1).LookupAsync(second);
            Assert.Single(foundSecond);
            Assert.Equal(8UL, foundSecond[0].ArticleNumber);
        }

        [Fact]
        public async Task IdenticalDuplicate_MovesSuccessfully()
        {
            await using var harness = await MoveHarness.CreateAsync();
            var messageId = FindShardMessage(1, "dup");
            var shard = harness.SourceHost.GetShard(1);
            await shard.UpsertAsync(messageId, "alt.test"u8.ToArray(), 3, 10);
            Assert.Equal(
                VectorNNTPD.OverviewDbService.Locator.LocatorUpsertStatus.AlreadyPresent,
                await shard.UpsertAsync(messageId, "alt.test"u8.ToArray(), 3, 10));
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Completed, result.Status);
            Assert.Single(await harness.DestHost.GetShard(1).LookupAsync(messageId));
        }

        [Fact]
        public async Task LargeShardWithMultipleSegments_MovesSuccessfully()
        {
            var messageId = FindShardMessage(1, "seg-0");
            var maxSegmentBytes = LocatorTestSupport.OneFrameSegmentBytes(messageId, "alt.test"u8);
            await using var harness = await MoveHarness.CreateAsync(maxSegmentBytes: maxSegmentBytes);
            for (var i = 0; i < 4; i++)
            {
                var id = FindShardMessage(1, "seg-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture));
                await harness.SourceHost.GetShard(1).UpsertAsync(id, "alt.test"u8.ToArray(), 3, (ulong)(i + 1));
            }

            var sourceSegments = Directory.GetFiles(
                Path.Combine(harness.Root, "server-1", "locator", "0000000000000001", "log"),
                "*.ovll");
            Assert.True(sourceSegments.Length > 1);
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Completed, result.Status);
            Assert.Equal(4, harness.DestHost.GetShard(1).SnapshotMemberships().Length);
        }

        [Fact]
        public async Task SourceMutationBeforeQuiesce_IsPresentAfterCatchUp()
        {
            var observer = new MutatingObserver(LocatorMoveCheckpoint.AfterCopyBeforeQuiesce);
            await using var harness = await MoveHarness.CreateAsync(observer);
            observer.Attach(harness);
            var first = FindShardMessage(1, "before-copy");
            await harness.SourceHost.GetShard(1).UpsertAsync(first, "alt.test"u8.ToArray(), 4, 1);
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.True(result.Status == OverviewLocatorMoveStatus.Completed, result.FailureReason);
            var extra = FindShardMessage(1, "during-copy");
            Assert.Single(await harness.DestHost.GetShard(1).LookupAsync(first));
            Assert.Single(await harness.DestHost.GetShard(1).LookupAsync(extra));
        }

        [Fact]
        public async Task DestinationUnavailable_DoesNotSwitchOwnership()
        {
            await using var harness = await MoveHarness.CreateAsync();
            await harness.DestListener.DisposeAsync();
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Failed, result.Status);
            var live = await harness.Source.GetLocatorShardAsync(1);
            Assert.Equal(1, live.ServerId);
            Assert.False(harness.DestHost.TryGetShard(1, out _));
        }

        [Fact]
        public async Task CorruptDestinationStaging_FailsClosed()
        {
            var observer = new CheckpointObserver(LocatorMoveCheckpoint.AfterCopyBeforeQuiesce);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var messageId = FindShardMessage(1, "corrupt-dest");
            await harness.SourceHost.GetShard(1).UpsertAsync(messageId, "alt.test"u8.ToArray(), 3, 4);
            var interrupted = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Failed, interrupted.Status);
            await harness.RestartDestinationAsync();
            var stagingLog = Directory.GetFiles(
                Path.Combine(harness.Root, "server-2", "locator-move", "0000000000000001", "log"),
                "*.ovll").Single();
            var bytes = await File.ReadAllBytesAsync(stagingLog, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(stagingLog, bytes, TestContext.Current.CancellationToken);
            observer.Enabled = false;
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.NotEqual(OverviewLocatorMoveStatus.Completed, result.Status);
            var live = await harness.Source.GetLocatorShardAsync(1);
            Assert.Equal(1, live.ServerId);
            Assert.False(harness.DestHost.TryGetShard(1, out _));
        }

        [Fact]
        public async Task SidecarMismatch_FailsClosed()
        {
            var observer = new CheckpointObserver(LocatorMoveCheckpoint.AfterCopyBeforeQuiesce);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var messageId = FindShardMessage(1, "sidecar");
            await harness.SourceHost.GetShard(1).UpsertAsync(messageId, "alt.test"u8.ToArray(), 3, 4);
            Assert.Equal(OverviewLocatorMoveStatus.Failed, (await harness.SourceMovement.MoveAsync(1, 2)).Status);
            await harness.RestartDestinationAsync();
            var sidecar = Path.Combine(harness.Root, "server-2", "locator-move", "0000000000000001", "state.ovls");
            var bytes = await File.ReadAllBytesAsync(sidecar, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(sidecar, bytes, TestContext.Current.CancellationToken);
            observer.Enabled = false;
            var result = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.NotEqual(OverviewLocatorMoveStatus.Completed, result.Status);
            Assert.Equal(1, (await harness.Source.GetLocatorShardAsync(1)).ServerId);
        }

        [Fact]
        public async Task CatalogueUnavailable_IsIndeterminate()
        {
            var observer = new BlockingObserver(LocatorMoveCheckpoint.AfterVerifyBeforeSwitch);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var move = harness.SourceMovement.MoveAsync(1, 2);
            await observer.Reached.Task;
            harness.Source.Unavailable = true;
            observer.Release.TrySetResult();
            var result = await move;
            Assert.Equal(OverviewLocatorMoveStatus.Indeterminate, result.Status);
            harness.Source.Unavailable = false;
            Assert.Equal(1, (await harness.Source.GetLocatorShardAsync(1)).ServerId);
        }

        [Fact]
        public async Task RestartAfterActivate_RecordsCompletion()
        {
            var observer = new CheckpointObserver(LocatorMoveCheckpoint.AfterActivateBeforeComplete);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var interrupted = await harness.SourceMovement.MoveAsync(1, 2);
            Assert.Equal(OverviewLocatorMoveStatus.Indeterminate, interrupted.Status);
            var movement = await harness.Source.GetLocatorMovementAsync(1);
            Assert.NotNull(movement);
            Assert.Equal(OverviewDbLocatorMovementPhase.Activated, movement.Phase);
            observer.Enabled = false;
            await harness.DestMovement.RecoverAsync();
            var live = await harness.Source.GetLocatorShardAsync(1);
            Assert.Equal(2, live.ServerId);
            Assert.Equal(OverviewDbLocatorShardState.Open, live.State);
            Assert.Equal(
                OverviewDbLocatorMovementPhase.Completed,
                (await harness.Source.GetLocatorMovementAsync(1))!.Phase);
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        [InlineData(4)]
        [InlineData(5)]
        [InlineData(6)]
        [InlineData(7)]
        [InlineData(8)]
        [InlineData(9)]
        public async Task InterruptedBoundary_NeverCreatesTwoWritableOwners(int checkpointValue)
        {
            var checkpoint = (LocatorMoveCheckpoint)checkpointValue;
            var observer = new CheckpointObserver(checkpoint);
            await using var harness = await MoveHarness.CreateAsync(observer);
            var interrupted = await harness.SourceMovement.MoveAsync(1, 2);
            var live = await harness.Source.GetLocatorShardAsync(1);
            var sourceWritable = live.ServerId == 1
                && OverviewDbLocatorShardStateNames.IsWritable(live.State)
                && harness.SourceHost.TryGetShard(1, out var sourceShard)
                && !sourceShard.WritesBlocked;
            var destWritable = live.ServerId == 2
                && OverviewDbLocatorShardStateNames.IsWritable(live.State)
                && harness.DestHost.TryGetShard(1, out var destShard)
                && !destShard.WritesBlocked;
            Assert.False(sourceWritable && destWritable);
            if (interrupted.Status != OverviewLocatorMoveStatus.Completed)
            {
                observer.Enabled = false;
                if (live.ServerId == 2)
                {
                    await harness.DestMovement.RecoverAsync();
                }
                else
                {
                    var resumed = await harness.SourceMovement.MoveAsync(1, 2);
                    Assert.True(
                        resumed.Status == OverviewLocatorMoveStatus.Completed,
                        resumed.Status + " " + resumed.Phase + " " + resumed.FailureReason);
                }
            }
        }

        [Fact]
        public async Task Destination_DoesNotServeBeforeActivation()
        {
            await using var harness = await MoveHarness.CreateAsync();
            Assert.False(harness.DestHost.TryGetShard(1, out _));
        }

        private static byte[] FindOtherShardMessage(ulong shardId)
        {
            for (var i = 0; i < 10_000; i++)
            {
                var messageId = System.Text.Encoding.ASCII.GetBytes("<other-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.com>");
                var mapped = (ulong)((LocatorHash.BucketId(messageId) / 256) + 1);
                if (mapped != shardId)
                {
                    return messageId;
                }
            }

            throw new InvalidOperationException("Unable to find a Message-ID on another shard.");
        }

        private static byte[] FindShardMessage(ulong shardId, string prefix)
        {
            for (var i = 0; i < 20_000; i++)
            {
                var messageId = System.Text.Encoding.ASCII.GetBytes(
                    "<" + prefix + "-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.com>");
                var mapped = (ulong)((LocatorHash.BucketId(messageId) / 256) + 1);
                if (mapped == shardId)
                {
                    return messageId;
                }
            }

            throw new InvalidOperationException("Unable to find a Message-ID on the requested shard.");
        }

        private sealed class MutatingObserver : ILocatorMoveObserver
        {
            private readonly LocatorMoveCheckpoint _checkpoint;
            private MoveHarness? _harness;

            public MutatingObserver(LocatorMoveCheckpoint checkpoint) => _checkpoint = checkpoint;

            public void Attach(MoveHarness harness) => _harness = harness;

            public async Task OnCheckpointAsync(LocatorMoveCheckpoint checkpoint, CancellationToken cancellationToken)
            {
                if (checkpoint != _checkpoint || _harness is null)
                {
                    return;
                }

                var extra = FindShardMessage(1, "during-copy");
                await _harness.SourceHost.GetShard(1).UpsertAsync(extra, "alt.test"u8.ToArray(), 4, 2, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        private sealed class CheckpointObserver : ILocatorMoveObserver
        {
            private readonly LocatorMoveCheckpoint _checkpoint;

            public CheckpointObserver(LocatorMoveCheckpoint checkpoint) => _checkpoint = checkpoint;

            public bool Enabled { get; set; } = true;

            public Task OnCheckpointAsync(LocatorMoveCheckpoint checkpoint, CancellationToken cancellationToken)
            {
                if (Enabled && checkpoint == _checkpoint)
                {
                    throw new InvalidOperationException("Injected movement interruption.");
                }

                return Task.CompletedTask;
            }
        }

        private sealed class BlockingObserver : ILocatorMoveObserver
        {
            private readonly LocatorMoveCheckpoint _checkpoint;

            public BlockingObserver(LocatorMoveCheckpoint checkpoint) => _checkpoint = checkpoint;

            public TaskCompletionSource Reached { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public async Task OnCheckpointAsync(LocatorMoveCheckpoint checkpoint, CancellationToken cancellationToken)
            {
                if (checkpoint != _checkpoint)
                {
                    return;
                }

                Reached.TrySetResult();
                await Release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        private sealed class MoveHarness : IAsyncDisposable
        {
            private MoveHarness(
                string root,
                InMemoryOverviewDbPlacementCatalogue source,
                InMemoryOverviewDbPlacementCatalogue dest,
                LocatorShardHost sourceHost,
                LocatorShardHost destHost,
                OverviewLocatorListenerService sourceListener,
                OverviewLocatorListenerService destListener,
                OverviewLocatorMovement sourceMovement,
                OverviewLocatorMovement destMovement,
                int destPort,
                long maxSegmentBytes)
            {
                Root = root;
                Source = source;
                Dest = dest;
                SourceHost = sourceHost;
                DestHost = destHost;
                SourceListener = sourceListener;
                DestListener = destListener;
                SourceMovement = sourceMovement;
                DestMovement = destMovement;
                DestPort = destPort;
                MaxSegmentBytes = maxSegmentBytes;
            }

            public string Root { get; }

            public InMemoryOverviewDbPlacementCatalogue Source { get; }

            public InMemoryOverviewDbPlacementCatalogue Dest { get; }

            public LocatorShardHost SourceHost { get; }

            public LocatorShardHost DestHost { get; }

            public OverviewLocatorListenerService SourceListener { get; }

            public OverviewLocatorListenerService DestListener { get; private set; }

            public OverviewLocatorMovement SourceMovement { get; }

            public OverviewLocatorMovement DestMovement { get; private set; }

            public int DestPort { get; }

            public long MaxSegmentBytes { get; }

            public static async Task<MoveHarness> CreateAsync(
                ILocatorMoveObserver? observer = null,
                long maxSegmentBytes = 256L * 1024 * 1024)
            {
                var root = LocatorTestSupport.CreateDataDirectory();
                var sourceDir = Path.Combine(root, "server-1");
                var destDir = Path.Combine(root, "server-2");
                Directory.CreateDirectory(sourceDir);
                Directory.CreateDirectory(destDir);
                var sourcePort = OverviewDbHostTestSupport.AllocatePort();
                var destPort = OverviewDbHostTestSupport.AllocatePort();
                var source = new InMemoryOverviewDbPlacementCatalogue(1);
                await source.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:" + sourcePort.ToString(System.Globalization.CultureInfo.InvariantCulture));
                var dest = source.ForServer(2);
                await dest.EnsureLocalServerAsync("127.0.0.1:12990", "127.0.0.1:" + destPort.ToString(System.Globalization.CultureInfo.InvariantCulture));

                var sourceHost = new LocatorShardHost(source, NullLogger<LocatorShardHost>.Instance);
                await sourceHost.StartAsync(sourceDir, maxSegmentBytes);
                var destHost = new LocatorShardHost(dest, NullLogger<LocatorShardHost>.Instance);
                await destHost.StartAsync(destDir, maxSegmentBytes);

                var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
                var sourceMovement = new OverviewLocatorMovement(
                    source,
                    sourceHost,
                    client,
                    Options.Create(new OverviewDbOptions { DataDirectory = sourceDir, MaxSegmentBytes = maxSegmentBytes }),
                    NullLogger<OverviewLocatorMovement>.Instance,
                    observer);
                var destMovement = new OverviewLocatorMovement(
                    dest,
                    destHost,
                    client,
                    Options.Create(new OverviewDbOptions { DataDirectory = destDir, MaxSegmentBytes = maxSegmentBytes }),
                    NullLogger<OverviewLocatorMovement>.Instance);

                var sourceListener = CreateListener(source, sourceHost, sourceMovement, sourceDir, sourcePort, maxSegmentBytes);
                var destListener = CreateListener(dest, destHost, destMovement, destDir, destPort, maxSegmentBytes);
                await sourceListener.StartAsync(CancellationToken.None);
                await destListener.StartAsync(CancellationToken.None);
                return new MoveHarness(
                    root,
                    source,
                    dest,
                    sourceHost,
                    destHost,
                    sourceListener,
                    destListener,
                    sourceMovement,
                    destMovement,
                    destPort,
                    maxSegmentBytes);
            }

            public async Task RestartDestinationAsync()
            {
                await DestListener.DisposeAsync();
                await DestMovement.DisposeAsync();
                var destDir = Path.Combine(Root, "server-2");
                DestMovement = new OverviewLocatorMovement(
                    Dest,
                    DestHost,
                    new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                    Options.Create(new OverviewDbOptions { DataDirectory = destDir, MaxSegmentBytes = MaxSegmentBytes }),
                    NullLogger<OverviewLocatorMovement>.Instance);
                DestListener = CreateListener(Dest, DestHost, DestMovement, destDir, DestPort, MaxSegmentBytes);
                await DestListener.StartAsync(CancellationToken.None);
            }

            public async ValueTask DisposeAsync()
            {
                await SourceListener.DisposeAsync();
                await DestListener.DisposeAsync();
                await SourceMovement.DisposeAsync();
                await DestMovement.DisposeAsync();
                await SourceHost.DisposeAsync();
                await DestHost.DisposeAsync();
                Directory.Delete(Root, recursive: true);
            }

            private static OverviewLocatorListenerService CreateListener(
                InMemoryOverviewDbPlacementCatalogue catalogue,
                LocatorShardHost host,
                OverviewLocatorMovement movement,
                string dataDirectory,
                int port,
                long maxSegmentBytes) =>
                new(
                    Options.Create(new OverviewDbOptions
                    {
                        ServerId = catalogue.LocalServerId,
                        QueryEndpoint = "127.0.0.1:11990",
                        DataDirectory = dataDirectory,
                        MaxSegmentBytes = maxSegmentBytes,
                        LocatorListenAddress = "127.0.0.1",
                        LocatorListenPort = port,
                        LocatorAdvertisedAddress = "127.0.0.1",
                        LocatorAdvertisedPort = port,
                    }),
                    catalogue,
                    host,
                    NullLogger<OverviewLocatorListenerService>.Instance,
                    store: null,
                    movement);
        }
    }
}
