using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorFencedShardTests
    {
        [Fact]
        public void SchemaVersion_IsFive()
        {
            Assert.Equal(5, OverviewDbPlacementLimits.SchemaVersion);
        }

        [Theory]
        [InlineData(OverviewDbLocatorShardState.Open, true, true)]
        [InlineData(OverviewDbLocatorShardState.Copying, true, true)]
        [InlineData(OverviewDbLocatorShardState.Quiescing, false, true)]
        [InlineData(OverviewDbLocatorShardState.Unavailable, false, false)]
        [InlineData(OverviewDbLocatorShardState.Rebuilding, false, false)]
        public void ShardStateTables_MatchWritableAndLookupRules(
            OverviewDbLocatorShardState state,
            bool writable,
            bool lookupServing)
        {
            Assert.Equal(writable, OverviewDbLocatorShardStateNames.IsWritable(state));
            Assert.Equal(lookupServing, OverviewDbLocatorShardStateNames.IsLookupServing(state));
        }

        [Fact]
        public async Task CorrectOwnerAndGeneration_CanWrite()
        {
            await using var harness = await FencedHarness.CreateAsync();
            var status = await harness.Shard.UpsertAsync(
                harness.MessageId,
                LocatorTestSupport.Group("alt.test"),
                3,
                10);
            Assert.Equal(LocatorUpsertStatus.Inserted, status);
            var found = await harness.Shard.LookupAsync(harness.MessageId);
            Assert.Single(found);
        }

        [Fact]
        public async Task WrongOwner_CannotWrite()
        {
            await using var harness = await FencedHarness.CreateAsync();
            await harness.Shard.DisposeAsync();
            var other = harness.Catalogue.ForServer(2);
            await using var store = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            await using var foreign = new LocatorFencedShard(other, store, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => foreign.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task StaleGeneration_CannotWrite()
        {
            await using var harness = await FencedHarness.CreateAsync();
            var live = await harness.Catalogue.GetLocatorShardAsync(harness.ShardId);
            harness.Catalogue.ReplaceShard(live with { Generation = 2 });
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("generation", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task NonWritableShard_CannotWrite()
        {
            await using var harness = await FencedHarness.CreateAsync();
            var live = await harness.Catalogue.GetLocatorShardAsync(harness.ShardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Quiescing });
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("writable", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task BucketMappedElsewhere_CannotWrite()
        {
            await using var harness = await FencedHarness.CreateAsync();
            var bucket = LocatorHash.BucketId(harness.MessageId);
            harness.Catalogue.ReplaceBucket(bucket, harness.ShardId == 1 ? 2UL : 1UL);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("bucket", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task NamedLockHeld_BlocksASecondWriterUntilRelease()
        {
            await using var harness = await FencedHarness.CreateAsync();
            await using var held = await harness.Catalogue.AcquireShardFenceAsync(harness.ShardId, 1);
            using var cts = new CancellationTokenSource();
            var pending = harness.Catalogue.AcquireShardFenceAsync(harness.ShardId, 1, cts.Token);
            Assert.False(pending.IsCompleted);
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        }

        [Fact]
        public async Task NamedLockLostAfterDurableAppend_FailsClosedAndPreservesBytes()
        {
            await using var harness = await FencedHarness.CreateAsync();
            harness.Catalogue.ShardConfirmHeldCount = 0;
            harness.Catalogue.FailShardConfirmHeldOnCount = 3;
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("fence", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.True(harness.Shard.WritesBlocked);
            Assert.True(Directory.Exists(LocatorTestSupport.ShardDirectory(harness.DataDirectory, harness.ShardId)));
            await harness.Shard.DisposeAsync();

            await using var reopened = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            Assert.Single(reopened.Lookup(harness.MessageId));
        }

        [Fact]
        public async Task IdenticalRetryAfterAmbiguousFenceLoss_IsIdempotent()
        {
            await using var harness = await FencedHarness.CreateAsync();
            harness.Catalogue.ShardConfirmHeldCount = 0;
            harness.Catalogue.FailShardConfirmHeldOnCount = 3;
            await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            await harness.Shard.DisposeAsync();

            harness.Catalogue.FailShardConfirmHeldOnCount = 0;
            harness.Catalogue.ShardConfirmHeldCount = 0;
            await using var store = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            await using var retry = new LocatorFencedShard(harness.Catalogue, store, 1);
            var status = await retry.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            Assert.Equal(LocatorUpsertStatus.AlreadyPresent, status);
        }

        [Fact]
        public async Task CatalogueOutage_FailsWriteAndLookupClosed()
        {
            await using var harness = await FencedHarness.CreateAsync();
            harness.Catalogue.Unavailable = true;
            await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            await Assert.ThrowsAsync<OverviewDbPlacementException>(() => harness.Shard.LookupAsync(harness.MessageId));
        }

        [Fact]
        public async Task UnavailableShardLookup_IsNotAbsence()
        {
            await using var harness = await FencedHarness.CreateAsync();
            var live = await harness.Catalogue.GetLocatorShardAsync(harness.ShardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Unavailable });
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => harness.Shard.LookupAsync(harness.MessageId));
            Assert.Contains("unavailable", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task OwnershipChangeBeforeFinalConfirmation_FailsClosed()
        {
            await using var harness = await FencedHarness.CreateAsync();
            await harness.Shard.DisposeAsync();
            var catalogue = new MutatingCatalogue(harness.Catalogue, mutateGeneration: false);
            await using var store = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            await using var shard = new LocatorFencedShard(catalogue, store, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task GenerationChangeBeforeFinalConfirmation_FailsClosed()
        {
            await using var harness = await FencedHarness.CreateAsync();
            await harness.Shard.DisposeAsync();
            var catalogue = new MutatingCatalogue(harness.Catalogue, mutateGeneration: true);
            await using var store = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            await using var shard = new LocatorFencedShard(catalogue, store, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("generation", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task LocatorWrite_DoesNotAcquirePartitionFence()
        {
            await using var harness = await FencedHarness.CreateAsync();
            var catalogue = new CountingCatalogue(harness.Catalogue);
            await harness.Shard.DisposeAsync();
            await using var store = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            await using var shard = new LocatorFencedShard(catalogue, store, 1);
            await shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            Assert.Equal(0, catalogue.AppendFenceAcquisitions);
            Assert.True(catalogue.ShardFenceAcquisitions > 0);
        }

        [Fact]
        public async Task ConnectionLossAfterDurableAppend_FailsClosedAndPreservesBytes()
        {
            await using var harness = await FencedHarness.CreateAsync();
            await harness.Shard.DisposeAsync();
            var catalogue = new ConnectionLossCatalogue(harness.Catalogue);
            await using var store = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            await using var shard = new LocatorFencedShard(catalogue, store, 1);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("connection was lost", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.True(shard.WritesBlocked);
            Assert.True(Directory.Exists(LocatorTestSupport.ShardDirectory(harness.DataDirectory, harness.ShardId)));
            await shard.DisposeAsync();

            await using var reopened = await LocatorShardStore.OpenAsync(
                LocatorTestSupport.Options(harness.DataDirectory, harness.ShardId));
            Assert.Single(reopened.Lookup(harness.MessageId));
        }

        [Fact]
        public async Task FenceLoss_DoesNotReconnectAndContinueTheSameOperation()
        {
            await using var harness = await FencedHarness.CreateAsync();
            harness.Catalogue.FailNextShardConfirmHeld = true;
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("fence", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.True(harness.Shard.WritesBlocked);
            var blocked = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Contains("unavailable", blocked.Message, StringComparison.OrdinalIgnoreCase);
        }

        private sealed class FencedHarness : IAsyncDisposable
        {
            private FencedHarness(
                string dataDirectory,
                InMemoryOverviewDbPlacementCatalogue catalogue,
                LocatorFencedShard shard,
                ulong shardId,
                byte[] messageId)
            {
                DataDirectory = dataDirectory;
                Catalogue = catalogue;
                Shard = shard;
                ShardId = shardId;
                MessageId = messageId;
            }

            public string DataDirectory { get; }

            public InMemoryOverviewDbPlacementCatalogue Catalogue { get; }

            public LocatorFencedShard Shard { get; }

            public ulong ShardId { get; }

            public byte[] MessageId { get; }

            public static async Task<FencedHarness> CreateAsync()
            {
                var dataDirectory = LocatorTestSupport.CreateDataDirectory();
                var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
                var messageId = LocatorTestSupport.MessageId("stage3-fence");
                var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
                var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, shardId));
                await catalogue.MarkLocatorShardStoreInitializedAsync(shardId, 1);
                return new FencedHarness(
                    dataDirectory,
                    catalogue,
                    new LocatorFencedShard(catalogue, store, 1),
                    shardId,
                    messageId);
            }

            public async ValueTask DisposeAsync()
            {
                await Shard.DisposeAsync();
                Directory.Delete(DataDirectory, recursive: true);
            }
        }

        private sealed class MutatingCatalogue : IOverviewDbPlacementCatalogue
        {
            private readonly InMemoryOverviewDbPlacementCatalogue _inner;
            private readonly bool _mutateGeneration;
            private int _shardReads;

            public MutatingCatalogue(InMemoryOverviewDbPlacementCatalogue inner, bool mutateGeneration)
            {
                _inner = inner;
                _mutateGeneration = mutateGeneration;
            }

            public int LocalServerId => _inner.LocalServerId;

            public Task VerifySchemaAsync(CancellationToken cancellationToken = default) =>
                _inner.VerifySchemaAsync(cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(string endpoint, CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
                string endpoint,
                string locatorEndpoint,
                CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, locatorEndpoint, cancellationToken);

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

            public Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
                ulong partitionId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.AcquireAppendFenceAsync(partitionId, expectedGeneration, cancellationToken);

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

            public async Task<IOverviewDbShardFence> AcquireShardFenceAsync(
                ulong shardId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default)
            {
                var fence = await _inner.AcquireShardFenceAsync(shardId, expectedGeneration, cancellationToken);
                return new MutatingFence(this, fence);
            }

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

            private async Task MutateBeforeFinalLiveReadAsync(ulong shardId, CancellationToken cancellationToken)
            {
                _shardReads++;
                if (_shardReads < 2)
                {
                    return;
                }

                var live = await _inner.GetLocatorShardAsync(shardId, cancellationToken);
                _inner.ReplaceShard(
                    _mutateGeneration
                        ? live with { Generation = live.Generation + 1 }
                        : live with { ServerId = 2 });
            }

            private sealed class MutatingFence : IOverviewDbShardFence
            {
                private readonly MutatingCatalogue _catalogue;
                private readonly IOverviewDbShardFence _inner;

                public MutatingFence(MutatingCatalogue catalogue, IOverviewDbShardFence inner)
                {
                    _catalogue = catalogue;
                    _inner = inner;
                }

                public ulong ShardId => _inner.ShardId;

                public ulong Generation => _inner.Generation;

                public int ServerId => _inner.ServerId;

                public Task ConfirmHeldAsync(CancellationToken cancellationToken = default) =>
                    _inner.ConfirmHeldAsync(cancellationToken);

                public async Task<OverviewDbLocatorShardRecord> ReadLiveShardAsync(CancellationToken cancellationToken = default)
                {
                    await _catalogue.MutateBeforeFinalLiveReadAsync(_inner.ShardId, cancellationToken);
                    return await _inner.ReadLiveShardAsync(cancellationToken);
                }

                public Task<ulong> ReadLiveBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default) =>
                    _inner.ReadLiveBucketShardAsync(bucketId, cancellationToken);

                public Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default) =>
                    _inner.ListPartitionsAsync(cancellationToken);

                public Task<OverviewDbPartitionRecord> GetPartitionAsync(
                    ulong partitionId,
                    CancellationToken cancellationToken = default) =>
                    _inner.GetPartitionAsync(partitionId, cancellationToken);

                public Task<OverviewDbLocatorBucketRecord[]> ListLocatorBucketsAsync(
                    CancellationToken cancellationToken = default) =>
                    _inner.ListLocatorBucketsAsync(cancellationToken);

                public Task<OverviewDbLocatorShardRecord> TransitionLocatorShardStateAsync(
                    OverviewDbLocatorShardState newState,
                    CancellationToken cancellationToken = default) =>
                    _inner.TransitionLocatorShardStateAsync(newState, cancellationToken);

                public Task<OverviewDbLocatorShardRecord> MarkStoreInitializedAsync(
                    CancellationToken cancellationToken = default) =>
                    _inner.MarkStoreInitializedAsync(cancellationToken);

                public ValueTask DisposeAsync() => _inner.DisposeAsync();
            }
        }

        private sealed class CountingCatalogue : IOverviewDbPlacementCatalogue
        {
            private readonly InMemoryOverviewDbPlacementCatalogue _inner;

            public CountingCatalogue(InMemoryOverviewDbPlacementCatalogue inner) => _inner = inner;

            public int AppendFenceAcquisitions { get; private set; }

            public int ShardFenceAcquisitions { get; private set; }

            public int LocalServerId => _inner.LocalServerId;

            public Task VerifySchemaAsync(CancellationToken cancellationToken = default) =>
                _inner.VerifySchemaAsync(cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(string endpoint, CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
                string endpoint,
                string locatorEndpoint,
                CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, locatorEndpoint, cancellationToken);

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

            public Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
                ulong partitionId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default)
            {
                AppendFenceAcquisitions++;
                return _inner.AcquireAppendFenceAsync(partitionId, expectedGeneration, cancellationToken);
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
                CancellationToken cancellationToken = default)
            {
                ShardFenceAcquisitions++;
                return _inner.AcquireShardFenceAsync(shardId, expectedGeneration, cancellationToken);
            }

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
        }

        private sealed class ConnectionLossCatalogue : IOverviewDbPlacementCatalogue
        {
            private readonly InMemoryOverviewDbPlacementCatalogue _inner;

            public ConnectionLossCatalogue(InMemoryOverviewDbPlacementCatalogue inner) => _inner = inner;

            public int LocalServerId => _inner.LocalServerId;

            public Task VerifySchemaAsync(CancellationToken cancellationToken = default) =>
                _inner.VerifySchemaAsync(cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(string endpoint, CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, cancellationToken);

            public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
                string endpoint,
                string locatorEndpoint,
                CancellationToken cancellationToken = default) =>
                _inner.EnsureLocalServerAsync(endpoint, locatorEndpoint, cancellationToken);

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

            public Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
                ulong partitionId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default) =>
                _inner.AcquireAppendFenceAsync(partitionId, expectedGeneration, cancellationToken);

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

            public async Task<IOverviewDbShardFence> AcquireShardFenceAsync(
                ulong shardId,
                ulong expectedGeneration,
                CancellationToken cancellationToken = default)
            {
                var fence = await _inner.AcquireShardFenceAsync(shardId, expectedGeneration, cancellationToken);
                return new ConnectionLossFence(fence);
            }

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

            private sealed class ConnectionLossFence : IOverviewDbShardFence
            {
                private readonly IOverviewDbShardFence _inner;
                private int _confirms;

                public ConnectionLossFence(IOverviewDbShardFence inner) => _inner = inner;

                public ulong ShardId => _inner.ShardId;

                public ulong Generation => _inner.Generation;

                public int ServerId => _inner.ServerId;

                public async Task ConfirmHeldAsync(CancellationToken cancellationToken = default)
                {
                    _confirms++;
                    if (_confirms >= 3)
                    {
                        await _inner.DisposeAsync();
                        throw new OverviewDbPlacementException("Locator shard fence connection was lost. Writes fail closed.");
                    }

                    await _inner.ConfirmHeldAsync(cancellationToken);
                }

                public Task<OverviewDbLocatorShardRecord> ReadLiveShardAsync(CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.ReadLiveShardAsync(cancellationToken), cancellationToken);

                public Task<ulong> ReadLiveBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.ReadLiveBucketShardAsync(bucketId, cancellationToken), cancellationToken);

                public Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.ListPartitionsAsync(cancellationToken), cancellationToken);

                public Task<OverviewDbPartitionRecord> GetPartitionAsync(
                    ulong partitionId,
                    CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.GetPartitionAsync(partitionId, cancellationToken), cancellationToken);

                public Task<OverviewDbLocatorBucketRecord[]> ListLocatorBucketsAsync(
                    CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.ListLocatorBucketsAsync(cancellationToken), cancellationToken);

                public Task<OverviewDbLocatorShardRecord> TransitionLocatorShardStateAsync(
                    OverviewDbLocatorShardState newState,
                    CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.TransitionLocatorShardStateAsync(newState, cancellationToken), cancellationToken);

                public Task<OverviewDbLocatorShardRecord> MarkStoreInitializedAsync(
                    CancellationToken cancellationToken = default) =>
                    ReadAfterConfirmAsync(() => _inner.MarkStoreInitializedAsync(cancellationToken), cancellationToken);

                public ValueTask DisposeAsync() => _inner.DisposeAsync();

                private async Task<T> ReadAfterConfirmAsync<T>(Func<Task<T>> read, CancellationToken cancellationToken)
                {
                    await ConfirmHeldAsync(cancellationToken);
                    return await read();
                }
            }
        }
    }
}
