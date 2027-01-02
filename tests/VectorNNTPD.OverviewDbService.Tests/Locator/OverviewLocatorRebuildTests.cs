using Microsoft.Extensions.DependencyInjection;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewLocatorRebuildTests
    {
        [Fact]
        public async Task SingleMembership_RebuildRestoresLookup()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var article = await harness.PublishAsync("<rebuild-one@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-one@example.com>");
            var live = await harness.Catalogue.GetLocatorShardAsync(shardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Unavailable });
            var before = await harness.Lookup.LookupAsync("<rebuild-one@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.LocatorUnavailable, before.Status);
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, before.Status);

            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, result.Status);
            Assert.True(result.ReferencesReconstructed >= 1);
            var after = await harness.Lookup.LookupAsync("<rebuild-one@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, after.Status);
            Assert.Equal(article, Assert.Single(after.Memberships).ArticleNumber);
            Assert.Equal(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
            var restoredId = await FindMessageIdOnShardAsync(harness, shardId, "<rebuild-one-restored@example.com>");
            var restoredArticle = await harness.PublishAsync(restoredId, "alt.test", 21, 2);
            var restored = await harness.Lookup.LookupAsync(System.Text.Encoding.ASCII.GetBytes(restoredId));
            Assert.Equal(OverviewMessageIdLookupStatus.Found, restored.Status);
            Assert.Equal(restoredArticle, Assert.Single(restored.Memberships).ArticleNumber);
        }

        [Fact]
        public async Task MultipleMembershipsAndCrossPost_AreReconstructed()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync(
            [
                ("alt.test", 11UL, 21UL),
                ("alt.binaries", 12UL, 22UL),
            ]);
            await harness.PublishAsync("<rebuild-a@example.com>", "alt.test", 21, 1);
            await harness.PublishAsync("<rebuild-b@example.com>", "alt.test", 21, 2);
            await harness.PublishAsync("<rebuild-cross@example.com>", "alt.test", 21, 3);
            await harness.PublishAsync("<rebuild-cross@example.com>", "alt.binaries", 22, 1);
            var shardA = await harness.ShardForAsync("<rebuild-a@example.com>");
            var shardCross = await harness.ShardForAsync("<rebuild-cross@example.com>");
            await harness.Rebuild.RebuildAsync(shardA);
            if (shardCross != shardA)
            {
                await harness.Rebuild.RebuildAsync(shardCross);
            }

            var first = await harness.Lookup.LookupAsync("<rebuild-a@example.com>"u8.ToArray());
            var cross = await harness.Lookup.LookupAsync("<rebuild-cross@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, first.Status);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, cross.Status);
            Assert.Equal(2, cross.Memberships.Length);
        }

        [Fact]
        public async Task SealedPredecessorAndReplacementTail_AreIncluded()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var firstArticle = await harness.PublishAsync("<rebuild-pred@example.com>", "alt.test", 21, 1);
            var open = await harness.Catalogue.GetPartitionAsync(21);
            var sealedPartition = await harness.Catalogue.TransitionOwnershipAsync(21, open.Generation, 1, OverviewDbPartitionState.Sealed);
            await harness.Catalogue.MarkDrainCompleteAsync(21, sealedPartition.Generation);
            var replacement = await harness.Catalogue.BeginReplacementTailAsync(11, 21, 1);
            var publisher = new VectorNNTPD.OverviewDbService.Catalogue.OverviewDbReplacementTailPublisher(
                harness.Catalogue,
                harness.Host.Services.GetRequiredService<VectorNNTPD.OverviewDbService.Hosting.OverviewStoreHolder>().Store);
            var published = await publisher.PublishAsync(11, 21);
            Assert.Equal(replacement.PartitionId, published.PartitionId);
            var tailArticle = await harness.PublishAsync("<rebuild-tail@example.com>", "alt.test", published.PartitionId, 1);

            var predShard = await harness.ShardForAsync("<rebuild-pred@example.com>");
            var tailShard = await harness.ShardForAsync("<rebuild-tail@example.com>");
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(predShard)).Status);
            if (tailShard != predShard)
            {
                Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(tailShard)).Status);
            }

            var pred = await harness.Lookup.LookupAsync("<rebuild-pred@example.com>"u8.ToArray());
            var tail = await harness.Lookup.LookupAsync("<rebuild-tail@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, pred.Status);
            Assert.Equal(21UL, pred.Memberships[0].PartitionId);
            Assert.Equal(firstArticle, pred.Memberships[0].ArticleNumber);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, tail.Status);
            Assert.Equal(published.PartitionId, tail.Memberships[0].PartitionId);
            Assert.Equal(tailArticle, tail.Memberships[0].ArticleNumber);
        }

        [Fact]
        public async Task ExactMessageIdOctets_ArePreserved()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<Exact.Rebuild@Example.COM>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<Exact.Rebuild@Example.COM>");
            await harness.Rebuild.RebuildAsync(shardId);
            var found = await harness.Lookup.LookupAsync("<Exact.Rebuild@Example.COM>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.True(found.Memberships[0].MessageId.AsSpan().SequenceEqual("<Exact.Rebuild@Example.COM>"u8));
        }

        [Fact]
        public async Task HashCollision_DoesNotMergeDistinctMessageIds()
        {
            var left = FindCollision("<coll-a@example.com>");
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync(left.Left, "alt.test", 21, 1);
            await harness.PublishAsync(left.Right, "alt.test", 21, 2);
            var shardId = await harness.ShardForAsync(left.Left);
            Assert.Equal(shardId, await harness.ShardForAsync(left.Right));
            await harness.Rebuild.RebuildAsync(shardId);
            var first = await harness.Lookup.LookupAsync(System.Text.Encoding.ASCII.GetBytes(left.Left));
            var second = await harness.Lookup.LookupAsync(System.Text.Encoding.ASCII.GetBytes(left.Right));
            Assert.Equal(OverviewMessageIdLookupStatus.Found, first.Status);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, second.Status);
            Assert.True(first.Memberships[0].MessageId.AsSpan().SequenceEqual(System.Text.Encoding.ASCII.GetBytes(left.Left)));
            Assert.True(second.Memberships[0].MessageId.AsSpan().SequenceEqual(System.Text.Encoding.ASCII.GetBytes(left.Right)));
        }

        [Fact]
        public async Task OtherShard_RemainsAvailableDuringRebuild()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-keep@example.com>", "alt.test", 21, 1);
            await harness.PublishAsync("<rebuild-other@example.com>", "alt.test", 21, 2);
            var target = await harness.ShardForAsync("<rebuild-keep@example.com>");
            var other = await harness.ShardForAsync("<rebuild-other@example.com>");
            if (other == target)
            {
                await harness.PublishAsync("<rebuild-other-2@example.com>", "alt.test", 21, 3);
                other = await harness.ShardForAsync("<rebuild-other-2@example.com>");
            }

            Assert.NotEqual(target, other);
            var observer = new CheckpointObserver(LocatorRebuildCheckpoint.AfterInventoryBeforeValidation, fail: false);
            harness.Rebuild.Observer = observer;
            var rebuild = harness.Rebuild.RebuildAsync(target);
            await observer.Reached.WaitAsync(TimeSpan.FromSeconds(30));
            var blocked = await harness.Lookup.LookupAsync("<rebuild-keep@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.LocatorUnavailable, blocked.Status);
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, blocked.Status);
            var otherLookup = await harness.Lookup.LookupAsync(
                other == await harness.ShardForAsync("<rebuild-other@example.com>")
                    ? "<rebuild-other@example.com>"u8.ToArray()
                    : "<rebuild-other-2@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, otherLookup.Status);
            observer.Resume();
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await rebuild).Status);
        }

        [Fact]
        public async Task CancelledRebuild_NeverPublishesOpen()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-cancel@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-cancel@example.com>");
            var observer = new CheckpointObserver(LocatorRebuildCheckpoint.AfterValidationBeforePublication, fail: false);
            harness.Rebuild.Observer = observer;
            var rebuild = harness.Rebuild.RebuildAsync(shardId);
            await observer.Reached.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.True(harness.Rebuild.TryCancel(shardId));
            observer.Resume();
            var result = await rebuild;
            Assert.Equal(OverviewLocatorRebuildStatus.Cancelled, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
            var lookup = await harness.Lookup.LookupAsync("<rebuild-cancel@example.com>"u8.ToArray());
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, lookup.Status);
        }

        [Fact]
        public async Task ConcurrentRebuild_IsRejected()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-conc@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-conc@example.com>");
            var observer = new CheckpointObserver(LocatorRebuildCheckpoint.BeforeStagingCreated, fail: false);
            harness.Rebuild.Observer = observer;
            var first = harness.Rebuild.RebuildAsync(shardId);
            await observer.Reached.WaitAsync(TimeSpan.FromSeconds(30));
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => harness.Rebuild.RebuildAsync(shardId));
            Assert.Contains("already in progress", error.Message, StringComparison.OrdinalIgnoreCase);
            observer.Resume();
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await first).Status);
        }

        [Fact]
        public async Task WrongOwner_IsRejected()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var live = await harness.Catalogue.GetLocatorShardAsync(1);
            harness.Catalogue.ReplaceShard(live with { ServerId = 2 });
            var result = await harness.Rebuild.RebuildAsync(1);
            Assert.Equal(OverviewLocatorRebuildStatus.Failed, result.Status);
            Assert.Contains("owner", result.FailureReason, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(2, (await harness.Catalogue.GetLocatorShardAsync(1)).ServerId);
        }

        [Fact]
        public async Task MissingPartitionStorage_PreventsOpen()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-miss@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-miss@example.com>");
            await harness.Host.StopAsync();
            var partitionDirectory = Path.Combine(harness.Directory, "partitions", 21UL.ToString("x16"));
            Directory.Delete(partitionDirectory, recursive: true);
            var catalogue = harness.Catalogue;
            var host = new LocatorShardHost(catalogue, Microsoft.Extensions.Logging.Abstractions.NullLogger<LocatorShardHost>.Instance);
            await host.StartAsync(harness.Directory, 256L * 1024 * 1024);
            var store = await VectorNNTPD.OverviewDbService.Catalogue.OverviewStore.OpenAsync(harness.Directory);
            var holder = new VectorNNTPD.OverviewDbService.Hosting.OverviewStoreHolder();
            holder.Publish(store);
            var rebuild = new OverviewLocatorRebuild(
                catalogue,
                host,
                holder,
                new OverviewLocatorRpcClient(TimeSpan.FromSeconds(5)),
                Microsoft.Extensions.Options.Options.Create(new VectorNNTPD.OverviewDbService.Configuration.OverviewDbOptions
                {
                    DataDirectory = harness.Directory,
                    MaxSegmentBytes = 256L * 1024 * 1024,
                }),
                Microsoft.Extensions.Logging.Abstractions.NullLogger<OverviewLocatorRebuild>.Instance);
            var result = await rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await catalogue.GetLocatorShardAsync(shardId)).State);
            await host.DisposeAsync();
            await store.DisposeAsync();
        }

        [Fact]
        public async Task Publication_DoesNotExposeStagingAsAuthoritative()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-stage@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-stage@example.com>");
            var observer = new CheckpointObserver(LocatorRebuildCheckpoint.AfterValidationBeforePublication, fail: false);
            harness.Rebuild.Observer = observer;
            var rebuild = harness.Rebuild.RebuildAsync(shardId);
            await observer.Reached.WaitAsync(TimeSpan.FromSeconds(30));
            var live = LocatorShardStore.ShardDirectory(harness.Directory, shardId);
            var staging = Path.Combine(harness.Directory, "locator-rebuild", $"{shardId:x16}");
            Assert.True(Directory.Exists(staging));
            Assert.True(Directory.Exists(live));
            observer.Resume();
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await rebuild).Status);
            Assert.False(Directory.Exists(staging));
        }

        [Fact]
        public async Task DrainingPredecessor_IsIncluded()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var article = await harness.PublishAsync("<rebuild-drain@example.com>", "alt.test", 21, 1);
            var open = await harness.Catalogue.GetPartitionAsync(21);
            var sealedPartition = await harness.Catalogue.TransitionOwnershipAsync(21, open.Generation, 1, OverviewDbPartitionState.Sealed);
            Assert.Equal(OverviewDbDrainState.Draining, sealedPartition.DrainState);
            var shardId = await harness.ShardForAsync("<rebuild-drain@example.com>");
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(shardId)).Status);
            var found = await harness.Lookup.LookupAsync("<rebuild-drain@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.Equal(article, found.Memberships[0].ArticleNumber);
            Assert.Equal(21UL, found.Memberships[0].PartitionId);
        }

        [Fact]
        public async Task Unsigned64MaxArticleNumber_IsPreserved()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync(
                [("alt.test", 11UL, 21UL)],
                ulong.MaxValue);
            var article = await harness.PublishAsync("<rebuild-max@example.com>", "alt.test", 21, 1);
            Assert.Equal(ulong.MaxValue, article);
            var shardId = await harness.ShardForAsync("<rebuild-max@example.com>");
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(shardId)).Status);
            var found = await harness.Lookup.LookupAsync("<rebuild-max@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.Equal(ulong.MaxValue, found.Memberships[0].ArticleNumber);
        }

        [Fact]
        public async Task ConflictingAssignments_FailClosed()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-conflict@example.com>", "alt.test", 21, 1);
            var open = await harness.Catalogue.GetPartitionAsync(21);
            var sealedPartition = await harness.Catalogue.TransitionOwnershipAsync(21, open.Generation, 1, OverviewDbPartitionState.Sealed);
            await harness.Catalogue.MarkDrainCompleteAsync(21, sealedPartition.Generation);
            await harness.Catalogue.BeginReplacementTailAsync(11, 21, 1);
            var publisher = new VectorNNTPD.OverviewDbService.Catalogue.OverviewDbReplacementTailPublisher(
                harness.Catalogue,
                harness.Host.Services.GetRequiredService<VectorNNTPD.OverviewDbService.Hosting.OverviewStoreHolder>().Store);
            var published = await publisher.PublishAsync(11, 21);
            await harness.TryPublishAsync("<rebuild-conflict@example.com>", "alt.test", published.PartitionId, 1);
            var store = harness.Host.Services.GetRequiredService<VectorNNTPD.OverviewDbService.Hosting.OverviewStoreHolder>().Store;
            Assert.Single((await store.GetPartitionAsync(21)).ListMemberships());
            Assert.Single((await store.GetPartitionAsync(published.PartitionId)).ListMemberships());
            var shardId = await harness.ShardForAsync("<rebuild-conflict@example.com>");
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.Equal(OverviewLocatorRebuildStatus.Failed, result.Status);
            Assert.Contains("conflict", result.FailureReason, StringComparison.OrdinalIgnoreCase);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public void IdenticalDuplicateReferences_AreCollapsed()
        {
            var identity = new MembershipIdentity("<dup@example.com>"u8.ToArray(), "alt.test"u8.ToArray());
            var first = new LocatorMembershipReference("<dup@example.com>"u8, "alt.test"u8, 21, 7);
            var duplicate = new LocatorMembershipReference("<dup@example.com>"u8, "alt.test"u8, 21, 7);
            var references = new Dictionary<MembershipIdentity, LocatorMembershipReference>();
            Assert.False(OverviewLocatorRebuild.TryCollapseDuplicate(references, identity, first));
            Assert.True(OverviewLocatorRebuild.TryCollapseDuplicate(references, identity, duplicate));
            Assert.Single(references);
            var conflict = new LocatorMembershipReference("<dup@example.com>"u8, "alt.test"u8, 22, 8);
            Assert.Throws<OverviewDbPlacementException>(
                () => OverviewLocatorRebuild.TryCollapseDuplicate(references, identity, conflict));
        }

        [Fact]
        public async Task PartitionCreatedDuringRebuild_InvalidatesAttempt()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-newpart@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-newpart@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterFlushBeforeInventoryComplete,
                async () =>
                {
                    await harness.Catalogue.CreateNewsgroupWithTailAsync(
                        12,
                        "alt.late"u8.ToArray(),
                        22,
                        8);
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.Equal(OverviewLocatorRebuildStatus.Failed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task OwnershipChangeDuringRebuild_InvalidatesAttempt()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-owner@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-owner@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterFlushBeforeInventoryComplete,
                async () =>
                {
                    var live = await harness.Catalogue.GetPartitionAsync(21);
                    await harness.Catalogue.TransitionOwnershipAsync(21, live.Generation, 1, OverviewDbPartitionState.Sealed);
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.Equal(OverviewLocatorRebuildStatus.Failed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task BucketMapChangeDuringRebuild_InvalidatesAttempt()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-bucket@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-bucket@example.com>");
            var bucket = LocatorHash.BucketId("<rebuild-bucket@example.com>"u8);
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterFlushBeforeInventoryComplete,
                () =>
                {
                    harness.Catalogue.ReplaceBucket(bucket, shardId == 1 ? 2UL : 1UL);
                    return Task.CompletedTask;
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.Equal(OverviewLocatorRebuildStatus.Failed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task CatalogueUnavailableDuringRebuild_KeepsShardUnavailable()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-cat@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-cat@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterInventoryBeforeValidation,
                () =>
                {
                    harness.Catalogue.Unavailable = true;
                    return Task.CompletedTask;
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            harness.Catalogue.Unavailable = false;
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task LostFence_FailsClosed()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-fence@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-fence@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterInventoryBeforeValidation,
                () =>
                {
                    harness.Catalogue.FailNextShardConfirmHeld = true;
                    return Task.CompletedTask;
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task MovementState_IsRejected()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var live = await harness.Catalogue.GetLocatorShardAsync(1);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Copying });
            var result = await harness.Rebuild.RebuildAsync(1);
            Assert.Equal(OverviewLocatorRebuildStatus.Failed, result.Status);
            Assert.Equal(OverviewDbLocatorShardState.Copying, (await harness.Catalogue.GetLocatorShardAsync(1)).State);
        }

        [Fact]
        public async Task Rebuild_DoesNotUsePartitionNamedLockAsLocatorFence()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-plock@example.com>", "alt.test", 21, 1);
            var before = harness.Catalogue.AppendFenceAcquisitions;
            var shardId = await harness.ShardForAsync("<rebuild-plock@example.com>");
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(shardId)).Status);
            Assert.Equal(before, harness.Catalogue.AppendFenceAcquisitions);
        }

        [Fact]
        public async Task TargetShardPublication_FailsClosedDuringRebuild()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-pub@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-pub@example.com>");
            var observer = new CheckpointObserver(LocatorRebuildCheckpoint.AfterInventoryBeforeValidation, fail: false);
            harness.Rebuild.Observer = observer;
            var rebuild = harness.Rebuild.RebuildAsync(shardId);
            await observer.Reached.WaitAsync(TimeSpan.FromSeconds(30));
            var blockedId = await FindMessageIdOnShardAsync(harness, shardId, "<rebuild-pub-2@example.com>");
            var blocked = await harness.TryPublishAsync(blockedId, "alt.test", 21, 2);
            Assert.NotEqual((byte)VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipPublishStatus.Durable, blocked.Status);
            observer.Resume();
            var first = await rebuild;
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
            if (first.Status != OverviewLocatorRebuildStatus.Completed)
            {
                harness.Rebuild.Observer = null;
                Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(shardId)).Status);
            }

            var restored = await harness.Lookup.LookupAsync("<rebuild-pub@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, restored.Status);
        }

        [Fact]
        public async Task WriterExclusivity_RemainsIntactAfterRebuild()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-lock@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-lock@example.com>");
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, (await harness.Rebuild.RebuildAsync(shardId)).Status);
            var error = await Assert.ThrowsAsync<LocatorShardException>(() =>
                LocatorShardStore.OpenAsync(new LocatorShardOptions
                {
                    DataDirectory = harness.Directory,
                    ShardId = shardId,
                    MaxSegmentBytes = 256L * 1024 * 1024,
                }));
            Assert.Contains("writer", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task PublicationFailure_KeepsShardUnavailable()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-pubfail@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-pubfail@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterValidationBeforePublication,
                () =>
                {
                    var staging = Path.Combine(harness.Directory, "locator-rebuild", $"{shardId:x16}");
                    Directory.Delete(staging, recursive: true);
                    return Task.CompletedTask;
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
            var live = LocatorShardStore.ShardDirectory(harness.Directory, shardId);
            Assert.True(Directory.Exists(live) || Directory.Exists(live + ".previous"));
            var lookup = await harness.Lookup.LookupAsync("<rebuild-pubfail@example.com>"u8.ToArray());
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, lookup.Status);
        }

        [Fact]
        public async Task CorruptStagingSidecar_PreventsOpen()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-sidecar@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-sidecar@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterFlushBeforeInventoryComplete,
                () =>
                {
                    var sidecar = Path.Combine(harness.Directory, "locator-rebuild", $"{shardId:x16}", "state.ovls");
                    File.WriteAllBytes(sidecar, [0, 1, 2, 3]);
                    return Task.CompletedTask;
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task CatalogueUnavailableBeforeReconstruction_KeepsShardUnavailable()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-cat-early@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-cat-early@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.BeforeStagingCreated,
                () =>
                {
                    harness.Catalogue.Unavailable = true;
                    return Task.CompletedTask;
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            harness.Catalogue.Unavailable = false;
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        [Fact]
        public async Task StaleGeneration_FailsClosed()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-gen@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-gen@example.com>");
            harness.Rebuild.Observer = new ActionObserver(
                LocatorRebuildCheckpoint.AfterInventoryBeforeValidation,
                async () =>
                {
                    var live = await harness.Catalogue.GetLocatorShardAsync(shardId);
                    harness.Catalogue.ReplaceShard(live with { Generation = live.Generation + 1 });
                });
            var result = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, result.Status);
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }

        private static async Task<string> FindMessageIdOnShardAsync(
            OverviewLocatorRebuildHarness harness,
            ulong shardId,
            string seed)
        {
            if (await harness.ShardForAsync(seed) == shardId)
            {
                return seed;
            }

            for (var i = 0; i < 10_000; i++)
            {
                var candidate = "<rebuild-pub-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.com>";
                if (await harness.ShardForAsync(candidate) == shardId)
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException("Unable to find a second Message-ID on the rebuild target shard.");
        }

        private static (string Left, string Right) FindCollision(string left)
        {
            var leftBucket = LocatorHash.BucketId(System.Text.Encoding.ASCII.GetBytes(left));
            for (var i = 0; i < 200_000; i++)
            {
                var candidate = "<coll-b-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.com>";
                if (LocatorHash.BucketId(System.Text.Encoding.ASCII.GetBytes(candidate)) == leftBucket
                    && !string.Equals(candidate, left, StringComparison.Ordinal))
                {
                    return (left, candidate);
                }
            }

            throw new InvalidOperationException("Unable to find a locator bucket collision for the rebuild test.");
        }
    }
}
