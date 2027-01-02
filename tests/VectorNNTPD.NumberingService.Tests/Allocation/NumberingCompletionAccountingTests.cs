using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Callbacks;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Tests.Diagnostics;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>Durable article-completion accounting across confirmation, concurrency, and restart.</summary>
    public sealed class NumberingCompletionAccountingTests
    {
        /// <summary>A single-membership article completes on its first matching callback.</summary>
        [Fact]
        public async Task SingleMembership_CompletesOnFirstConfirmation()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<single-complete@example.test>", 11, "alt.test");
                var applier = new NumberingCallbackApplier(allocator, identities);
                var result = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], "<single-complete@example.test>"));
                Assert.True(result.FirstConfirmed);
                Assert.True(result.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>One callback batch completes every contained single-membership article.</summary>
        [Fact]
        public async Task CallbackBatch_CompletesEveryContainedArticle()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(1_000, "alt.test");
            try
            {
                var callbacks = new VectorNNTPD.Common.Messaging.Numbering.NmcbFrame[64];
                for (var i = 0; i < callbacks.Length; i++)
                {
                    var messageId = $"<batch-complete-{i}@example.test>";
                    var batch = await NumberingTestSupport.AllocateAsync(allocator, messageId, (ulong)i + 20, "alt.test");
                    callbacks[i] = NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], messageId);
                }

                var applier = new NumberingCallbackApplier(allocator, identities);
                var results = applier.ApplyBatch(callbacks);
                Assert.Equal(64, results.Count(static result => result.ArticleCompleted));
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// A later article that reuses a completed producer sequence starts a new durable remainder and completes once.
        /// </summary>
        [Fact]
        public async Task ReusedProducerSeq_AfterCompletion_CompletesTheNewArticleOnce()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var first = await NumberingTestSupport.AllocateAsync(allocator, "<seq-reuse-first@example.test>", 17, "alt.test");
                var applier = new NumberingCallbackApplier(allocator, identities);
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(first.Allocations[0], "<seq-reuse-first@example.test>")).ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());

                var second = await NumberingTestSupport.AllocateAsync(allocator, "<seq-reuse-second@example.test>", 17, "alt.test");
                Assert.False(second.Duplicate);
                Assert.Equal(1, identities.CountIncompleteArticles());
                var completed = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(second.Allocations[0], "<seq-reuse-second@example.test>"));
                Assert.True(completed.FirstConfirmed);
                Assert.True(completed.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A mixed insert batch records one durable remainder per producer sequence.</summary>
        [Fact]
        public void MixedInsertBatch_CreatesOneRemainderPerArticle()
        {
            var identities = NumberingTestSupport.OpenMembershipIndex(NumberingTestSupport.CreateTempDirectory());
            try
            {
                var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                identities.Insert(
                [
                    CreateMembership("<mixed-a@example.test>", 1, 1, now),
                    CreateMembership("<mixed-b@example.test>", 2, 2, now),
                    CreateMembership("<mixed-c@example.test>", 3, 3, now),
                ]);
                Assert.Equal(3, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A duplicate callback does not complete the article a second time.</summary>
        [Fact]
        public async Task DuplicateCallback_DoesNotCompleteAgain()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<dup-complete@example.test>", 12, "alt.test");
                var applier = new NumberingCallbackApplier(allocator, identities);
                var callback = NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], "<dup-complete@example.test>");
                Assert.True(applier.Apply(callback).ArticleCompleted);
                var duplicate = applier.Apply(callback);
                Assert.True(duplicate.Confirmed);
                Assert.False(duplicate.FirstConfirmed);
                Assert.False(duplicate.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Concurrent callbacks for a cross-post complete the article exactly once.</summary>
        [Fact]
        public async Task ConcurrentCrossPostCallbacks_CompleteExactlyOnce()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "alt.two");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<concurrent-cross@example.test>", 13, "alt.test", "alt.two");
                var applier = new NumberingCallbackApplier(allocator, identities);
                var first = NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], "<concurrent-cross@example.test>");
                var second = NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[1], "<concurrent-cross@example.test>", "alt.two");
                var completed = 0;
                await Task.WhenAll(
                    Task.Run(() =>
                    {
                        if (applier.Apply(first).ArticleCompleted)
                        {
                            Interlocked.Increment(ref completed);
                        }
                    }),
                    Task.Run(() =>
                    {
                        if (applier.Apply(second).ArticleCompleted)
                        {
                            Interlocked.Increment(ref completed);
                        }
                    }));

                Assert.Equal(1, completed);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// Restart between cross-post confirmations keeps the article incomplete until the remaining membership confirms.
        /// </summary>
        [Fact]
        public async Task RestartBetweenCrossPostConfirmations_CompletesOnlyAfterRemainingMembership()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            AllocationRecord firstAllocation;
            AllocationRecord secondAllocation;
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                var catalogue = new InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                catalogue.AddGroup("alt.two");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, identities);
                allocator.SetLease(lease);
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<restart-cross@example.test>", 14, "alt.test", "alt.two");
                firstAllocation = batch.Allocations[0];
                secondAllocation = batch.Allocations[1];
                var applier = new NumberingCallbackApplier(allocator, identities);
                var first = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(firstAllocation, "<restart-cross@example.test>"));
                Assert.True(first.FirstConfirmed);
                Assert.False(first.ArticleCompleted);
                Assert.Equal(1, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.Equal(1, restored.CountIncompleteArticles());
                var catalogue = new InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                catalogue.AddGroup("alt.two");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, restored);
                allocator.SetLease(lease);
                var applier = new NumberingCallbackApplier(allocator, restored);
                var replayFirst = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(firstAllocation, "<restart-cross@example.test>"));
                Assert.False(replayFirst.FirstConfirmed);
                Assert.False(replayFirst.ArticleCompleted);
                Assert.Equal(1, restored.CountIncompleteArticles());

                var second = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(secondAllocation, "<restart-cross@example.test>", "alt.two"));
                Assert.True(second.FirstConfirmed);
                Assert.True(second.ArticleCompleted);
                Assert.Equal(0, restored.CountIncompleteArticles());
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>Restart after every membership is confirmed does not complete the article again.</summary>
        [Fact]
        public async Task RestartAfterAllConfirmations_DoesNotCompleteAgain()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            AllocationRecord allocation;
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                var catalogue = new InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, identities);
                allocator.SetLease(lease);
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<restart-done@example.test>", 15, "alt.test");
                allocation = batch.Allocations[0];
                var applier = new NumberingCallbackApplier(allocator, identities);
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(allocation, "<restart-done@example.test>")).ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.Equal(0, restored.CountIncompleteArticles());
                var catalogue = new InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, restored);
                allocator.SetLease(lease);
                var applier = new NumberingCallbackApplier(allocator, restored);
                var replay = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(allocation, "<restart-done@example.test>"));
                Assert.True(replay.Confirmed);
                Assert.False(replay.FirstConfirmed);
                Assert.False(replay.ArticleCompleted);
                Assert.Equal(0, restored.CountIncompleteArticles());
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>Redelivery after restart of an incomplete cross-post still completes only once.</summary>
        [Fact]
        public async Task RedeliveryAfterRestart_CompletesOnce()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            AllocationRecord firstAllocation;
            AllocationRecord secondAllocation;
            var identities = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                var catalogue = new InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                catalogue.AddGroup("alt.two");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, identities);
                allocator.SetLease(lease);
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<restart-redeliver@example.test>", 16, "alt.test", "alt.two");
                firstAllocation = batch.Allocations[0];
                secondAllocation = batch.Allocations[1];
            }
            finally
            {
                identities.Dispose();
            }

            var restored = NumberingTestSupport.OpenMembershipIndex(directory);
            try
            {
                Assert.Equal(1, restored.CountIncompleteArticles());
                var catalogue = new InMemoryNumberingCatalogue();
                catalogue.AddGroup("alt.test");
                catalogue.AddGroup("alt.two");
                var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
                var allocator = new NumberingAllocator(catalogue, NumberingTestSupport.CreateAllocatorOptions(100), TimeProvider.System, restored);
                allocator.SetLease(lease);
                var applier = new NumberingCallbackApplier(allocator, restored);
                var first = NumberingThroughputMetricsTests.CreateCommitted(firstAllocation, "<restart-redeliver@example.test>");
                var second = NumberingThroughputMetricsTests.CreateCommitted(secondAllocation, "<restart-redeliver@example.test>", "alt.two");
                Assert.False(applier.Apply(first).ArticleCompleted);
                Assert.True(applier.Apply(second).ArticleCompleted);
                Assert.False(applier.Apply(first).ArticleCompleted);
                Assert.False(applier.Apply(second).ArticleCompleted);
                Assert.Equal(0, restored.CountIncompleteArticles());
            }
            finally
            {
                restored.Dispose();
            }
        }

        /// <summary>
        /// Reusing an incomplete producer sequence for a different Message-ID is rejected without
        /// changing the original remainder, memberships, or article numbers.
        /// </summary>
        [Fact]
        public async Task IncompleteProducerSeq_DifferentMessageId_IsRejectedAndPreservesOriginal()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "alt.two");
            try
            {
                var original = await NumberingTestSupport.AllocateAsync(allocator, "<seq-original@example.test>", 18, "alt.test", "alt.two");
                var applier = new NumberingCallbackApplier(allocator, identities);
                var first = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(original.Allocations[0], "<seq-original@example.test>"));
                Assert.True(first.FirstConfirmed);
                Assert.False(first.ArticleCompleted);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var reused = await NumberingTestSupport.AllocateAsync(allocator, "<seq-reused@example.test>", 18, "alt.test", "alt.two");
                Assert.True(reused.Rejected);
                Assert.False(reused.Duplicate);
                Assert.Empty(reused.Allocations);
                Assert.Equal("Producer sequence is still incomplete.", reused.RejectReason);
                Assert.Equal(1, identities.CountIncompleteArticles());
                Assert.True(identities.TryGet(original.Allocations[0].Identity, original.Allocations[0].GroupOctets, original.Allocations[0].MessageIdOctets, out var storedFirst));
                Assert.Equal(original.Allocations[0].ArticleNumber, storedFirst!.ArticleNumber);
                Assert.Equal(AllocationState.Confirmed, storedFirst.State);
                Assert.True(identities.TryGet(original.Allocations[1].Identity, original.Allocations[1].GroupOctets, original.Allocations[1].MessageIdOctets, out var storedSecond));
                Assert.Equal(original.Allocations[1].ArticleNumber, storedSecond!.ArticleNumber);
                Assert.Equal(AllocationState.Allocated, storedSecond.State);

                var reusedIdentityGroup = original.Allocations[0].GroupOctets;
                var reusedMessageId = System.Text.Encoding.ASCII.GetBytes("<seq-reused@example.test>");
                var reusedGroupHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
                var reusedMessageHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
                var reusedIdentity = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.IdentityLength];
                VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashGroup(reusedIdentityGroup, reusedGroupHash);
                VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashMessageId(reusedMessageId, reusedMessageHash);
                VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.WriteIdentity(reusedGroupHash, reusedMessageHash, reusedIdentity);
                Assert.False(identities.TryGet(reusedIdentity, reusedIdentityGroup, reusedMessageId, out _));

                var unmatched = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(original.Allocations[0], "<seq-reused@example.test>"));
                Assert.False(unmatched.Confirmed);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<seq-original@example.test>", 18, "alt.test", "alt.two");
                Assert.True(replay.Duplicate);
                Assert.Equal(original.Allocations[0].ArticleNumber, replay.Allocations[0].ArticleNumber);
                Assert.Equal(original.Allocations[1].ArticleNumber, replay.Allocations[1].ArticleNumber);

                var second = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(original.Allocations[1], "<seq-original@example.test>", "alt.two"));
                Assert.True(second.FirstConfirmed);
                Assert.True(second.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());

                var recovered = await NumberingTestSupport.AllocateAsync(allocator, "<seq-reused@example.test>", 18, "alt.test", "alt.two");
                Assert.False(recovered.Rejected);
                Assert.False(recovered.Duplicate);
                Assert.True(recovered.Allocations[0].ArticleNumber > original.Allocations[0].ArticleNumber);
                Assert.True(recovered.Allocations[1].ArticleNumber > original.Allocations[1].ArticleNumber);
                Assert.Equal(1, identities.CountIncompleteArticles());
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(recovered.Allocations[0], "<seq-reused@example.test>")).FirstConfirmed);
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(recovered.Allocations[1], "<seq-reused@example.test>", "alt.two")).ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>
        /// A deferred incomplete assignment still rejects a different Message-ID that reuses the same sequence.
        /// </summary>
        [Fact]
        public async Task IncompleteProducerSeq_DeferredAssignment_RejectsDifferentMessageId()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var payload = NumberingTestSupport.EncodeOverview("<defer-original@example.test>", 21, "alt.test");
                var overview = VectorNNTPD.Common.Articles.OverviewDb.OverviewArticleV1Codec.Decode(payload);
                var original = await allocator.AllocateAsync(
                    overview.ProducerId,
                    overview.ProducerSeq,
                    payload,
                    overview.Newsgroups,
                    overview.MessageId,
                    TestContext.Current.CancellationToken,
                    persistMembership: false);
                Assert.False(original.Rejected);
                Assert.Equal(0, identities.CountIncompleteArticles());

                var reused = await NumberingTestSupport.AllocateAsync(allocator, "<defer-reused@example.test>", 21, "alt.test");
                Assert.True(reused.Rejected);
                Assert.Equal("Producer sequence is still incomplete.", reused.RejectReason);

                allocator.PersistAssigned(original.Allocations);
                Assert.Equal(1, identities.CountIncompleteArticles());
                Assert.True(identities.TryGet(original.Allocations[0].Identity, original.Allocations[0].GroupOctets, original.Allocations[0].MessageIdOctets, out var stored));
                Assert.Equal(original.Allocations[0].ArticleNumber, stored!.ArticleNumber);

                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<defer-original@example.test>", 21, "alt.test");
                Assert.True(replay.Duplicate);
                Assert.Equal(original.Allocations[0].ArticleNumber, replay.Allocations[0].ArticleNumber);

                var applier = new NumberingCallbackApplier(allocator, identities);
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(original.Allocations[0], "<defer-original@example.test>")).ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A rejected incomplete-sequence reuse does not consume the next article number.</summary>
        [Fact]
        public async Task IncompleteProducerSeq_Rejection_DoesNotReplayOrSkipOriginalNumbers()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var original = await NumberingTestSupport.AllocateAsync(allocator, "<seq-keep@example.test>", 5, "alt.test");
                var rejected = await NumberingTestSupport.AllocateAsync(allocator, "<seq-other@example.test>", 5, "alt.test");
                Assert.True(rejected.Rejected);

                var next = await NumberingTestSupport.AllocateAsync(allocator, "<seq-next@example.test>", 6, "alt.test");
                Assert.False(next.Rejected);
                Assert.Equal(original.Allocations[0].ArticleNumber + 1, next.Allocations[0].ArticleNumber);

                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<seq-keep@example.test>", 5, "alt.test");
                Assert.True(replay.Duplicate);
                Assert.Equal(original.Allocations[0].ArticleNumber, replay.Allocations[0].ArticleNumber);

                var applier = new NumberingCallbackApplier(allocator, identities);
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(original.Allocations[0], "<seq-keep@example.test>")).ArticleCompleted);
                Assert.True(applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(next.Allocations[0], "<seq-next@example.test>")).ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Replay of an incomplete article does not reset durable confirmation progress.</summary>
        [Fact]
        public async Task IncompleteProducerSeq_ReplayDoesNotResetConfirmation()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "alt.two");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<incomplete-replay@example.test>", 18, "alt.test", "alt.two");
                var applier = new NumberingCallbackApplier(allocator, identities);
                var first = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], "<incomplete-replay@example.test>"));
                Assert.True(first.FirstConfirmed);
                Assert.False(first.ArticleCompleted);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var replay = await NumberingTestSupport.AllocateAsync(allocator, "<incomplete-replay@example.test>", 18, "alt.test", "alt.two");
                Assert.True(replay.Duplicate);
                Assert.Equal(batch.Allocations[0].ArticleNumber, replay.Allocations[0].ArticleNumber);
                Assert.Equal(batch.Allocations[1].ArticleNumber, replay.Allocations[1].ArticleNumber);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var replayFirst = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], "<incomplete-replay@example.test>"));
                Assert.False(replayFirst.FirstConfirmed);
                Assert.False(replayFirst.ArticleCompleted);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var second = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[1], "<incomplete-replay@example.test>", "alt.two"));
                Assert.True(second.FirstConfirmed);
                Assert.True(second.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Two identical marks in one confirmation batch complete the article only once.</summary>
        [Fact]
        public async Task DuplicateMarksInOneBatch_CompleteOnce()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<dup-marks@example.test>", 19, "alt.test");
                var applier = new NumberingCallbackApplier(allocator, identities);
                var callback = NumberingThroughputMetricsTests.CreateCommitted(batch.Allocations[0], "<dup-marks@example.test>");
                var results = applier.ApplyBatch([callback, callback]);
                Assert.Equal(1, results.Count(static result => result.ArticleCompleted));
                Assert.Equal(1, results.Count(static result => result.FirstConfirmed));
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Deferred input-batch persist records a separate remainder for each producer sequence.</summary>
        [Fact]
        public async Task DeferredBatchPersist_KeepsIndependentArticleRemainders()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "alt.two");
            try
            {
                var firstPayload = NumberingTestSupport.EncodeOverview("<defer-a@example.test>", 31, "alt.test");
                var secondPayload = NumberingTestSupport.EncodeOverview("<defer-b@example.test>", 32, "alt.test", "alt.two");
                var first = await allocator.AllocateAsync(
                    1,
                    31,
                    firstPayload,
                    ["alt.test"u8.ToArray()],
                    "<defer-a@example.test>"u8.ToArray(),
                    CancellationToken.None,
                    persistMembership: false);
                var second = await allocator.AllocateAsync(
                    1,
                    32,
                    secondPayload,
                    ["alt.test"u8.ToArray(), "alt.two"u8.ToArray()],
                    "<defer-b@example.test>"u8.ToArray(),
                    CancellationToken.None,
                    persistMembership: false);

                Assert.False(first.Duplicate);
                Assert.False(second.Duplicate);
                Assert.Equal(0, identities.Count);

                var pending = new List<AllocationRecord>(first.Allocations.Count + second.Allocations.Count);
                pending.AddRange(first.Allocations);
                pending.AddRange(second.Allocations);
                allocator.PersistAssigned(pending);

                Assert.Equal(3, identities.Count);
                Assert.Equal(2, identities.CountIncompleteArticles());

                var applier = new NumberingCallbackApplier(allocator, identities);
                var firstResult = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(
                    first.Allocations[0],
                    "<defer-a@example.test>",
                    System.Text.Encoding.UTF8.GetString(first.Allocations[0].GroupOctets)));
                Assert.True(firstResult.ArticleCompleted);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var secondFirst = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(
                    second.Allocations[0],
                    "<defer-b@example.test>",
                    System.Text.Encoding.UTF8.GetString(second.Allocations[0].GroupOctets)));
                Assert.True(secondFirst.FirstConfirmed);
                Assert.False(secondFirst.ArticleCompleted);
                var secondLast = applier.Apply(NumberingThroughputMetricsTests.CreateCommitted(
                    second.Allocations[1],
                    "<defer-b@example.test>",
                    System.Text.Encoding.UTF8.GetString(second.Allocations[1].GroupOctets)));
                Assert.True(secondLast.FirstConfirmed);
                Assert.True(secondLast.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Creates a membership record for direct remainder insertion.</summary>
        private static AllocationRecord CreateMembership(string messageId, ulong articleNumber, ulong producerSeq, long allocatedUnixMs)
        {
            var group = "alt.test"u8.ToArray();
            var messageIdOctets = System.Text.Encoding.ASCII.GetBytes(messageId);
            var groupHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
            var messageHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
            var identity = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.IdentityLength];
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashGroup(group, groupHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashMessageId(messageIdOctets, messageHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
            return new AllocationRecord
            {
                Identity = identity,
                ArticleNumber = articleNumber,
                AllocationGeneration = producerSeq,
                OwnerGeneration = 1,
                ProducerId = 1,
                ProducerSeq = producerSeq,
                AllocatedUnixMs = allocatedUnixMs,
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
