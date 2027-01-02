using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class PartitionServingIndexTests
    {
        [Fact]
        public async Task ArticleNumberLookup_UsesIndexAtBeginningMiddleAndEnd()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 12);
            partition.ResetServingCounters();

            Assert.Equal("<m01@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 1)!.Record.MessageId);
            AssertLookupUsedIndex(partition);
            Assert.Equal("<m06@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 6)!.Record.MessageId);
            AssertLookupUsedIndex(partition);
            Assert.Equal("<m12@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 12)!.Record.MessageId);
            AssertLookupUsedIndex(partition);
            Assert.Null(partition.TryGetByArticleNumber("alt.test"u8, 13));
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
        }

        [Fact]
        public async Task QueryRange_HonoursInclusiveBoundsAndWindow()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 8);
            partition.ResetServingCounters();

            var inclusive = partition.QueryRange("alt.test"u8, 2, 4);
            Assert.Equal(3, inclusive.Length);
            Assert.Equal(2UL, inclusive[0].Record.ArticleNumber);
            Assert.Equal(4UL, inclusive[2].Record.ArticleNumber);

            var window = partition.QueryRange("alt.test"u8, 1, 8, 2);
            Assert.Equal(2, window.Length);
            Assert.Equal(1UL, window[0].Record.ArticleNumber);
            Assert.Equal(2UL, window[1].Record.ArticleNumber);

            Assert.Empty(partition.QueryRange("alt.test"u8, 4, 2));
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
            Assert.True(partition.ServingIndex.RangeWalkCount > 0);
            Assert.True(partition.ServingIndex.RangeWalkCount <= 8);
        }

        [Fact]
        public async Task EmptyAndSingleRecordPartitions_ServeIndexedQueries()
        {
            var emptyDirectory = PartitionTestSupport.CreateDirectory();
            await using (var empty = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(emptyDirectory)))
            {
                await empty.FinaliseAsync();
                empty.ResetServingCounters();
                Assert.Null(empty.TryGetByArticleNumber("alt.test"u8, 1));
                Assert.Empty(empty.QueryRange("alt.test"u8, 1, 1));
                Assert.Equal(0, empty.ServingIndex.RecordScanCount);
            }

            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 1);
            partition.ResetServingCounters();
            Assert.Equal(1UL, partition.TryGetByArticleNumber("alt.test"u8, 1)!.Record.ArticleNumber);
            Assert.Single(partition.QueryRange("alt.test"u8, 1, 1));
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
            Assert.True(partition.ServingIndex.ArticleNumberProbeCount > 0);
        }

        [Fact]
        public async Task LargeRange_WalksOnlyTheRequestedWindow()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 200);
            partition.ResetServingCounters();
            var hits = partition.QueryRange("alt.test"u8, 50, 59);
            Assert.Equal(10, hits.Length);
            Assert.Equal(50UL, hits[0].Record.ArticleNumber);
            Assert.Equal(59UL, hits[^1].Record.ArticleNumber);
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
            Assert.Equal(10, partition.ServingIndex.RangeWalkCount);
            Assert.True(partition.ServingIndex.ArticleNumberProbeCount < partition.RecordCount);
        }

        [Fact]
        public async Task DuplicateIdentity_IsRejectedAndDuplicateArticleNumbersFailClosedOnRebuild()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<dup@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                var duplicate = await partition.IngestAsync(
                    new VectorNNTPD.OverviewDbService.Contracts.IngestionBatch
                    {
                        ProducerId = 1,
                        FirstProducerSeq = 2,
                        Records = [PartitionTestSupport.Record(2, "<dup@example.com>", "alt.test", 11, 1)],
                    },
                    TestContext.Current.CancellationToken);
                Assert.Equal(1, duplicate.DuplicateRecords);
                await partition.FinaliseAsync();
            }

            var cataloguePath = Path.Combine(directory, "catalogue.ovct");
            var state = SidecarCodec.DecodeCatalogue(await File.ReadAllBytesAsync(cataloguePath, TestContext.Current.CancellationToken));
            var assignments = state.Assignments.ToArray();
            Assert.Single(assignments);
            var rewritten = SidecarCodec.EncodeCatalogue(new CatalogueState
            {
                Published = true,
                LastCommittedLogSeq = state.LastCommittedLogSeq,
                NextArticleNumbers = new Dictionary<uint, ulong>(state.NextArticleNumbers),
                Assignments =
                [
                    assignments[0],
                    new ArticleAssignment(assignments[0].GroupId, assignments[0].LogSeq, assignments[0].ArticleNumber),
                ],
            });
            await File.WriteAllBytesAsync(cataloguePath, rewritten, TestContext.Current.CancellationToken);
            var error = await Assert.ThrowsAsync<OverviewStoreException>(() => OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)));
            Assert.Contains("Duplicate article number", error.Message, StringComparison.Ordinal);
            Assert.Contains("fails closed", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task ConcurrentLookupDuringIngest_NeverReportsADurableIdentityAbsent()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<durable@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            await partition.FinaliseAsync();
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<durable@example.com>"u8));

            using var started = new ManualResetEventSlim(false);
            using var stop = new CancellationTokenSource();
            var misses = 0;
            var lookup = Task.Run(() =>
            {
                var first = true;
                while (!stop.IsCancellationRequested)
                {
                    var hit = partition.TryGetByMessageId("alt.test"u8, "<durable@example.com>"u8);
                    if (hit is null)
                    {
                        Interlocked.Increment(ref misses);
                    }
                    else if (first)
                    {
                        started.Set();
                        first = false;
                    }
                }
            });

            Assert.True(started.Wait(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
            for (ulong seq = 2; seq <= 400; seq++)
            {
                await partition.IngestAsync(
                    PartitionTestSupport.Batch(1, seq, ($"<n{seq}@example.com>", "alt.test", 10 + (long)seq)),
                    TestContext.Current.CancellationToken);
            }

            stop.Cancel();
            await lookup;
            Assert.Equal(0, misses);
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<durable@example.com>"u8));
        }

        [Fact]
        public async Task IndexRemainsConsistentAfterMultipleInsertionsAndRestart()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                await partition.FinaliseAsync();
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 3, ("<c@example.com>", "alt.test", 12)), TestContext.Current.CancellationToken);
                Assert.Equal(3UL, partition.TryGetByMessageId("alt.test"u8, "<c@example.com>"u8)!.Record.ArticleNumber);
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            reopened.ResetServingCounters();
            Assert.Equal("<a@example.com>"u8.ToArray(), reopened.TryGetByArticleNumber("alt.test"u8, 1)!.Record.MessageId);
            Assert.Equal("<b@example.com>"u8.ToArray(), reopened.TryGetByArticleNumber("alt.test"u8, 2)!.Record.MessageId);
            Assert.Equal("<c@example.com>"u8.ToArray(), reopened.TryGetByArticleNumber("alt.test"u8, 3)!.Record.MessageId);
            Assert.Equal(3, reopened.QueryRange("alt.test"u8, 1, 3).Length);
            Assert.Equal(0, reopened.ServingIndex.RecordScanCount);
            Assert.True(File.Exists(Path.Combine(directory, "identity.ovix")));
            Assert.True(File.Exists(Path.Combine(directory, "articles.ovan")));
        }

        [Fact]
        public async Task Recovery_RebuildsIndexesWhenDerivedFilesAreMissing()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (await OpenPublishedAsync(directory, 3))
            {
            }

            File.Delete(Path.Combine(directory, "identity.ovix"));
            File.Delete(Path.Combine(directory, "articles.ovan"));
            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            reopened.ResetServingCounters();
            Assert.Equal(2UL, reopened.TryGetByArticleNumber("alt.test"u8, 2)!.Record.ArticleNumber);
            Assert.NotNull(reopened.TryGetByMessageId("alt.test"u8, "<m02@example.com>"u8));
            Assert.Equal(0, reopened.ServingIndex.RecordScanCount);
            Assert.True(reopened.ServingIndex.ArticleNumberProbeCount > 0);
            Assert.True(File.Exists(Path.Combine(directory, "identity.ovix")));
            Assert.True(File.Exists(Path.Combine(directory, "articles.ovan")));
        }

        [Fact]
        public async Task CorruptDerivedIndex_IsRebuiltFromDurableCatalogue()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (await OpenPublishedAsync(directory, 3))
            {
            }

            var identityPath = Path.Combine(directory, "identity.ovix");
            var bytes = await File.ReadAllBytesAsync(identityPath, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(identityPath, bytes, TestContext.Current.CancellationToken);

            var articlePath = Path.Combine(directory, "articles.ovan");
            var articleBytes = await File.ReadAllBytesAsync(articlePath, TestContext.Current.CancellationToken);
            articleBytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(articlePath, articleBytes, TestContext.Current.CancellationToken);

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            reopened.ResetServingCounters();
            Assert.Equal("<m01@example.com>"u8.ToArray(), reopened.TryGetByArticleNumber("alt.test"u8, 1)!.Record.MessageId);
            Assert.Equal(0, reopened.ServingIndex.RecordScanCount);
            Assert.NotNull(SidecarCodec.TryDecodeIdentitySnapshot(await File.ReadAllBytesAsync(identityPath, TestContext.Current.CancellationToken)));
            Assert.NotNull(SidecarCodec.TryDecodeArticleIndex(await File.ReadAllBytesAsync(articlePath, TestContext.Current.CancellationToken)));
        }

        [Fact]
        public async Task TornDerivedIndex_IsRebuiltWithoutServingPartialState()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (await OpenPublishedAsync(directory, 2))
            {
            }

            var identityPath = Path.Combine(directory, "identity.ovix");
            await using (var stream = new FileStream(identityPath, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length - 5);
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.Equal(2, reopened.QueryRange("alt.test"u8, 1, 2).Length);
            Assert.NotNull(SidecarCodec.TryDecodeIdentitySnapshot(await File.ReadAllBytesAsync(identityPath, TestContext.Current.CancellationToken)));
        }

        [Fact]
        public async Task InterruptedIndexWrite_RecoversFromAuthoritativeCatalogue()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (await OpenPublishedAsync(directory, 2))
            {
            }

            await File.WriteAllBytesAsync(Path.Combine(directory, "identity.ovix.tmp"), [1, 2, 3], TestContext.Current.CancellationToken);
            await File.WriteAllBytesAsync(Path.Combine(directory, "articles.ovan.tmp"), [4, 5, 6], TestContext.Current.CancellationToken);
            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.Equal(2, reopened.RecordCount);
            Assert.Equal(1UL, reopened.TryGetByArticleNumber("alt.test"u8, 1)!.Record.ArticleNumber);
        }

        [Theory]
        [InlineData(0xFFFF_FFFF_FFFFUL)]
        [InlineData(0x1_0000_0000_0000UL)]
        [InlineData(0x8000_0000_0000_0000UL)]
        [InlineData(ulong.MaxValue - 1UL)]
        [InlineData(ulong.MaxValue)]
        public async Task Serving_PreservesUnsigned64BitArticleNumbers(ulong articleNumber)
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<high@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                await partition.FinaliseAsync();
            }

            await RewriteAssignedNumberAsync(directory, articleNumber, articleNumber == ulong.MaxValue ? 0UL : articleNumber + 1UL);
            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            reopened.ResetServingCounters();
            var hit = reopened.TryGetByArticleNumber("alt.test"u8, articleNumber);
            Assert.NotNull(hit);
            Assert.Equal(articleNumber, hit.Record.ArticleNumber);
            Assert.Equal("<high@example.com>"u8.ToArray(), reopened.TryGetByMessageId("alt.test"u8, "<high@example.com>"u8)!.Record.MessageId);
            Assert.Equal(articleNumber, reopened.QueryRange("alt.test"u8, articleNumber, articleNumber)[0].Record.ArticleNumber);
            Assert.Equal(0, reopened.ServingIndex.RecordScanCount);
            Assert.True(reopened.ServingIndex.ArticleNumberProbeCount > 0);

            var identity = SidecarCodec.TryDecodeIdentitySnapshot(await File.ReadAllBytesAsync(Path.Combine(directory, "identity.ovix"), TestContext.Current.CancellationToken));
            Assert.NotNull(identity);
            Assert.Equal(articleNumber, identity[0].ArticleNumber);
            var articles = SidecarCodec.TryDecodeArticleIndex(await File.ReadAllBytesAsync(Path.Combine(directory, "articles.ovan"), TestContext.Current.CancellationToken));
            Assert.NotNull(articles);
            Assert.Equal(articleNumber, articles[0].ArticleNumber);
        }

        [Fact]
        public async Task ArticleNumberOverflow_FailsClosedWithoutWrapping()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<first@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                await partition.FinaliseAsync();
            }

            await RewriteAssignedNumberAsync(directory, 1, ulong.MaxValue);
            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await reopened.IngestAsync(
                new VectorNNTPD.OverviewDbService.Contracts.IngestionBatch
                {
                    ProducerId = 1,
                    FirstProducerSeq = 2,
                    Records = [PartitionTestSupport.Record(2, "<max@example.com>", "alt.test", 11, ulong.MaxValue)],
                },
                TestContext.Current.CancellationToken);
            Assert.Equal(ulong.MaxValue, reopened.TryGetByMessageId("alt.test"u8, "<max@example.com>"u8)!.Record.ArticleNumber);
            await reopened.IngestAsync(
                new VectorNNTPD.OverviewDbService.Contracts.IngestionBatch
                {
                    ProducerId = 1,
                    FirstProducerSeq = 3,
                    Records = [PartitionTestSupport.Record(3, "<wrap@example.com>", "alt.test", 12, 3)],
                },
                TestContext.Current.CancellationToken);
            Assert.Equal(3UL, reopened.TryGetByMessageId("alt.test"u8, "<wrap@example.com>"u8)!.Record.ArticleNumber);
        }

        [Fact]
        public async Task InvalidArticleNumberZero_IsRejectedByLookupAndCodec()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 1);
            Assert.Null(partition.TryGetByArticleNumber("alt.test"u8, 0));
            var encoded = new byte[OverviewDbLimits.IdentityEntryBytes];
            Assert.Equal(ContractError.InvalidField, IndexCodec.TryEncodeIdentityEntry(new IdentityEntry(1, 1, 0), encoded));
        }

        [Fact]
        public async Task Numbering_ReusesLiveGrantWithinOneCommitGroup()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.CreateNewsgroupWithTailAsync(3, "alt.test"u8.ToArray(), 3, 256);
            var options = PartitionTestSupport.Options(directory, maxPending: 64);
            options = new PartitionOptions
            {
                Directory = options.Directory,
                PartitionId = options.PartitionId,
                MaxPendingRecords = 64,
                CommitInterval = TimeSpan.Zero,
                Placement = catalogue,
            };

            await using var partition = await OverviewPartition.OpenAsync(options);
            await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<grant-seed@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            await partition.FinaliseAsync();
            var grantsBefore = catalogue.EnsureGrantCount;
            var records = new (string MessageId, string Group, long Utc)[32];
            for (var i = 0; i < records.Length; i++)
            {
                records[i] = ($"<grant-{i:00}@example.com>", "alt.test", 20 + i);
            }

            await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 2, records),
                TestContext.Current.CancellationToken);
            Assert.Equal(33, partition.RecordCount);
            Assert.Equal(33UL, partition.TryGetByMessageId("alt.test"u8, "<grant-31@example.com>"u8)!.Record.ArticleNumber);
            Assert.Equal(0, catalogue.EnsureGrantCount - grantsBefore);
        }

        [Fact]
        public async Task QueryRange_DuringIngest_DoesNotInventAbsenceOrThrow()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 20);
            using var stop = new CancellationTokenSource();
            var failures = 0;
            var queries = Task.Run(() =>
            {
                while (!stop.IsCancellationRequested)
                {
                    try
                    {
                        var hits = partition.QueryRange("alt.test"u8, 1, 20, 20);
                        if (hits.Length != 20)
                        {
                            Interlocked.Increment(ref failures);
                        }

                        if (partition.TryGetByMessageId("alt.test"u8, "<m01@example.com>"u8) is null)
                        {
                            Interlocked.Increment(ref failures);
                        }
                    }
                    catch (Exception)
                    {
                        Interlocked.Increment(ref failures);
                    }
                }
            });

            for (var i = 21; i <= 40; i++)
            {
                await partition.IngestAsync(
                    PartitionTestSupport.Batch(1, (ulong)i, ($"<m{i:00}@example.com>", "alt.test", 10 + i)),
                    TestContext.Current.CancellationToken);
            }

            stop.Cancel();
            await queries;
            Assert.Equal(0, failures);
            Assert.Equal(40, partition.QueryRange("alt.test"u8, 1, 40).Length);
        }

        [Fact]
        public async Task PublishedIngest_AppendsServingIndexesWithoutDroppingEarlierMemberships()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 8);
            await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 9, ("<m09@example.com>", "alt.test", 19)),
                TestContext.Current.CancellationToken);
            partition.ResetServingCounters();
            Assert.Equal("<m01@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 1)!.Record.MessageId);
            Assert.Equal("<m09@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 9)!.Record.MessageId);
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<m01@example.com>"u8));
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<m09@example.com>"u8));
            Assert.Equal(9, partition.QueryRange("alt.test"u8, 1, 9).Length);
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
        }

        [Fact]
        public async Task MessageIdLookup_UsesIdentityIndexAfterPublication()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OpenPublishedAsync(directory, 20);
            partition.ResetServingCounters();
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<m20@example.com>"u8));
            Assert.Null(partition.TryGetByMessageId("alt.test"u8, "<missing@example.com>"u8));
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
            Assert.True(partition.ServingIndex.IdentityProbeCount > 0);
            Assert.True(partition.ServingIndex.IdentityProbeCount < partition.RecordCount);
        }

        private static void AssertLookupUsedIndex(OverviewPartition partition)
        {
            Assert.Equal(0, partition.ServingIndex.RecordScanCount);
            Assert.True(partition.ServingIndex.ArticleNumberProbeCount > 0);
            Assert.True(partition.ServingIndex.ArticleNumberProbeCount < partition.RecordCount);
            partition.ResetServingCounters();
        }

        private static async Task<OverviewPartition> OpenPublishedAsync(string directory, int count)
        {
            var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            ulong seq = 1;
            for (var i = 1; i <= count; i++)
            {
                await partition.IngestAsync(
                    PartitionTestSupport.Batch(1, seq, ($"<m{i:00}@example.com>", "alt.test", 10 + i)),
                    TestContext.Current.CancellationToken);
                seq++;
            }

            await partition.FinaliseAsync();
            return partition;
        }

        private static async Task RewriteAssignedNumberAsync(string directory, ulong articleNumber, ulong nextArticleNumber)
        {
            var path = Path.Combine(directory, "catalogue.ovct");
            var state = SidecarCodec.DecodeCatalogue(await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            var assignment = state.Assignments[0];
            var next = new Dictionary<uint, ulong>(state.NextArticleNumbers)
            {
                [assignment.GroupId] = nextArticleNumber,
            };
            var rewritten = SidecarCodec.EncodeCatalogue(new CatalogueState
            {
                Published = true,
                LastCommittedLogSeq = state.LastCommittedLogSeq,
                NextArticleNumbers = next,
                Assignments = [new ArticleAssignment(assignment.GroupId, assignment.LogSeq, articleNumber)],
            });
            await File.WriteAllBytesAsync(path, rewritten, TestContext.Current.CancellationToken);
        }
    }
}
