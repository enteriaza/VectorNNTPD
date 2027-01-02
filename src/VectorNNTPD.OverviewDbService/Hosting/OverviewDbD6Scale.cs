using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Persists genuine locator and partition records for scale validation.
    /// </summary>
    /// <remarks>
    /// Invoked only through <c>--scale-d6</c>. Records are written through the production store paths
    /// and recovered before validation. This harness does not mock indexes or fabricate counters.
    /// </remarks>
    internal static class OverviewDbD6Scale
    {
        private const int LocatorBatch = 64;
        private const int PartitionBatch = 64;

        /// <summary>Runs one scale tier and writes machine-readable results.</summary>
        /// <param name="outputDirectory">Report directory. Persisted datasets are retained under this directory.</param>
        /// <param name="membershipCount">Number of locator memberships to persist.</param>
        /// <returns>Zero when every persisted membership recovers and validates.</returns>
        internal static async Task<int> RunAsync(string outputDirectory, long membershipCount)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
            if (membershipCount < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(membershipCount), "Scale membership count must be positive.");
            }

            if (membershipCount > int.MaxValue)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(membershipCount),
                    "A single locator shard index uses a 32-bit membership count. Distribute larger corpora across shards.");
            }

            Directory.CreateDirectory(outputDirectory);
            var dataDirectory = Path.Combine(outputDirectory, "data");
            Directory.CreateDirectory(dataDirectory);
            var notes = new List<string>
            {
                "membership_count=" + membershipCount.ToString(CultureInfo.InvariantCulture),
                "path=LocatorShardStore concurrent durable upserts, then recover and exact lookup.",
                "data_directory=" + dataDirectory,
            };
            try
            {
                await RunLocatorTierAsync(Path.Combine(dataDirectory, "locator"), (int)membershipCount, notes)
                    .ConfigureAwait(false);
                var partitionCount = (int)Math.Min(membershipCount, 100_000);
                await RunPartitionQueryTierAsync(Path.Combine(dataDirectory, "partition"), partitionCount, notes)
                    .ConfigureAwait(false);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-scale-notes.txt"), notes);
                Console.WriteLine("output=" + outputDirectory);
                return notes.Exists(static note => note.StartsWith("scale-failure=", StringComparison.Ordinal)) ? 1 : 0;
            }
            catch (Exception ex)
            {
                notes.Add("scale-failure=" + ex.GetType().Name + ": " + ex.Message);
                File.WriteAllLines(Path.Combine(outputDirectory, "d6-scale-notes.txt"), notes);
                Console.Error.WriteLine(ex);
                return 1;
            }
        }

        private static async Task RunLocatorTierAsync(string directory, int membershipCount, List<string> notes)
        {
            Directory.CreateDirectory(directory);
            var options = new LocatorShardOptions
            {
                DataDirectory = directory,
                ShardId = 1,
            };
            var heapBefore = GC.GetTotalMemory(forceFullCollection: true);
            var watch = Stopwatch.StartNew();
            var lookupLatencies = new ConcurrentBag<double>();
            long lookupCount = 0;
            long lookupFailures = 0;
            var committed = 0;
            await using (var store = await LocatorShardStore.OpenAsync(options).ConfigureAwait(false))
            {
                using var lookupStop = new CancellationTokenSource();
                var lookups = Task.Run(() =>
                {
                    var random = new Random(20261225);
                    while (!lookupStop.IsCancellationRequested)
                    {
                        var seen = Volatile.Read(ref committed);
                        if (seen == 0)
                        {
                            continue;
                        }

                        var index = random.Next(seen);
                        var started = Stopwatch.GetTimestamp();
                        try
                        {
                            var hits = store.Lookup(OverviewDbD6Lab.MessageId(index));
                            lookupLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                            Interlocked.Increment(ref lookupCount);
                            if (hits.Count != 1
                                || hits[0].ArticleNumber != OverviewDbD6Lab.ArticleNumber(index)
                                || !hits[0].Newsgroup.AsSpan().SequenceEqual(ScaleNewsgroup(index)))
                            {
                                Interlocked.Increment(ref lookupFailures);
                            }
                        }
                        catch (LocatorShardException)
                        {
                            Interlocked.Increment(ref lookupFailures);
                        }
                    }
                });

                for (var offset = 0; offset < membershipCount; offset += LocatorBatch)
                {
                    var count = Math.Min(LocatorBatch, membershipCount - offset);
                    var tasks = new Task[count];
                    for (var i = 0; i < count; i++)
                    {
                        var index = offset + i;
                        tasks[i] = store.UpsertAsync(
                                OverviewDbD6Lab.MessageId(index),
                                ScaleNewsgroup(index),
                                partitionId: 3,
                                OverviewDbD6Lab.ArticleNumber(index))
                            .AsTask();
                    }

                    await Task.WhenAll(tasks).ConfigureAwait(false);
                    Volatile.Write(ref committed, offset + count);
                    if (offset > 0 && offset % 100_000 == 0)
                    {
                        var progress =
                            "locator-progress=" + offset.ToString(CultureInfo.InvariantCulture)
                            + " elapsed_ms=" + watch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                            + " heap_bytes=" + GC.GetTotalMemory(false).ToString(CultureInfo.InvariantCulture)
                            + " disk_bytes=" + DirectorySize(directory).ToString(CultureInfo.InvariantCulture);
                        notes.Add(progress);
                        Console.WriteLine(progress);
                    }
                }

                lookupStop.Cancel();
                await lookups.ConfigureAwait(false);
                watch.Stop();
                var heapAfter = GC.GetTotalMemory(forceFullCollection: true);
                notes.Add("locator-insert-ms=" + watch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("locator-insert-per-second=" + (membershipCount / Math.Max(watch.Elapsed.TotalSeconds, 0.0000001)).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("locator-index-heap-bytes=" + Math.Max(0, heapAfter - heapBefore).ToString(CultureInfo.InvariantCulture));
                notes.Add("locator-memberships=" + store.MembershipCount.ToString(CultureInfo.InvariantCulture));
                notes.Add("locator-disk-bytes=" + DirectorySize(directory).ToString(CultureInfo.InvariantCulture));
                notes.Add("locator-bytes-per-membership=" + (DirectorySize(directory) / (double)membershipCount).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("locator-concurrent-lookup-count=" + lookupCount.ToString(CultureInfo.InvariantCulture));
                notes.Add("locator-concurrent-lookup-failures=" + lookupFailures.ToString(CultureInfo.InvariantCulture));
                notes.Add("locator-concurrent-lookup-p50-ms=" + Percentile(lookupLatencies, 0.50).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("locator-concurrent-lookup-p95-ms=" + Percentile(lookupLatencies, 0.95).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("locator-concurrent-lookup-p99-ms=" + Percentile(lookupLatencies, 0.99).ToString("0.###", CultureInfo.InvariantCulture));
                if (lookupFailures != 0)
                {
                    throw new InvalidOperationException("Concurrent locator lookup observed a mismatched membership.");
                }
            }

            var recover = Stopwatch.StartNew();
            await using var recovered = await LocatorShardStore.OpenAsync(options).ConfigureAwait(false);
            recover.Stop();
            notes.Add("locator-recovery-ms=" + recover.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add("locator-recovery-heap-bytes=" + GC.GetTotalMemory(forceFullCollection: true).ToString(CultureInfo.InvariantCulture));
            if (recovered.MembershipCount != membershipCount)
            {
                throw new InvalidOperationException("Recovered locator membership count does not match the persisted corpus.");
            }

            var lookupWatch = Stopwatch.StartNew();
            var missing = 0;
            var lookupSamples = new List<double>(Math.Min(membershipCount, 10_000));
            for (var i = 0; i < membershipCount; i++)
            {
                var started = Stopwatch.GetTimestamp();
                var hits = recovered.Lookup(OverviewDbD6Lab.MessageId(i));
                if (i < lookupSamples.Capacity || i % Math.Max(1, membershipCount / 10_000) == 0)
                {
                    lookupSamples.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                }

                if (hits.Count != 1
                    || hits[0].ArticleNumber != OverviewDbD6Lab.ArticleNumber(i)
                    || hits[0].PartitionId != 3
                    || !hits[0].Newsgroup.AsSpan().SequenceEqual(ScaleNewsgroup(i)))
                {
                    missing++;
                }
            }

            lookupWatch.Stop();
            notes.Add("locator-validate-missing=" + missing.ToString(CultureInfo.InvariantCulture));
            notes.Add("locator-lookup-validate-ms=" + lookupWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add("locator-lookup-p50-ms=" + Percentile(lookupSamples, 0.50).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add("locator-lookup-p95-ms=" + Percentile(lookupSamples, 0.95).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add("locator-lookup-p99-ms=" + Percentile(lookupSamples, 0.99).ToString("0.###", CultureInfo.InvariantCulture));
            if (missing != 0)
            {
                throw new InvalidOperationException("Locator scale validation found missing or mismatched memberships.");
            }

            var duplicate = await recovered.UpsertAsync(
                    OverviewDbD6Lab.MessageId(0),
                    ScaleNewsgroup(0),
                    3,
                    OverviewDbD6Lab.ArticleNumber(0))
                .ConfigureAwait(false);
            if (duplicate != LocatorUpsertStatus.AlreadyPresent)
            {
                throw new InvalidOperationException("Duplicate retry did not return AlreadyPresent.");
            }

            try
            {
                await recovered.UpsertAsync(
                        OverviewDbD6Lab.MessageId(0),
                        ScaleNewsgroup(0),
                        3,
                        OverviewDbD6Lab.ArticleNumber(0) + 1)
                    .ConfigureAwait(false);
                throw new InvalidOperationException("Conflicting locator retry was accepted.");
            }
            catch (LocatorShardException)
            {
            }
        }

        private static async Task RunPartitionQueryTierAsync(string directory, int membershipCount, List<string> notes)
        {
            Directory.CreateDirectory(directory);
            var trace = new PartitionCommitTrace();
            var options = new PartitionOptions
            {
                Directory = directory,
                PartitionId = 11,
                CommitInterval = TimeSpan.FromMilliseconds(5),
                MaxPendingRecords = 20_000,
                CommitTrace = trace,
            };
            var group = "alt.scale"u8.ToArray();
            var hotGroup = "alt.hot.group"u8.ToArray();
            await using (var partition = await OverviewPartition.OpenAsync(options).ConfigureAwait(false))
            {
                await partition.FinaliseAsync().ConfigureAwait(false);
                var ingestWatch = Stopwatch.StartNew();
                ulong seq = 1;
                var windowStart = Stopwatch.GetTimestamp();
                var windowRecords = 0;
                for (var offset = 0; offset < membershipCount; offset += PartitionBatch)
                {
                    var count = Math.Min(PartitionBatch, membershipCount - offset);
                    var records = new IngestionRecord[count];
                    for (var i = 0; i < count; i++)
                    {
                        var index = offset + i;
                        records[i] = CreateIngestionRecord(seq + (ulong)i, index, group, hotGroup);
                    }

                    await partition.IngestAsync(
                        new IngestionBatch
                        {
                            ProducerId = 9,
                            FirstProducerSeq = seq,
                            Records = records,
                        }).ConfigureAwait(false);
                    seq += (ulong)count;
                    windowRecords += count;
                    if (seq - 1 == (ulong)membershipCount || windowRecords >= 2_000)
                    {
                        notes.Add(
                            "partition-progress=" + (seq - 1).ToString(CultureInfo.InvariantCulture)
                            + " window_records=" + windowRecords.ToString(CultureInfo.InvariantCulture)
                            + " window_ms=" + Stopwatch.GetElapsedTime(windowStart).TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)
                            + " catalogue_bytes=" + FileLength(Path.Combine(directory, "catalogue.ovct")).ToString(CultureInfo.InvariantCulture)
                            + " memberships_bytes=" + FileLength(Path.Combine(directory, "memberships.ovma")).ToString(CultureInfo.InvariantCulture)
                            + " identity_bytes=" + FileLength(Path.Combine(directory, "identity.ovix")).ToString(CultureInfo.InvariantCulture)
                            + " articles_bytes=" + FileLength(Path.Combine(directory, "articles.ovan")).ToString(CultureInfo.InvariantCulture)
                            + " catalogue_journal_bytes=" + FileLength(Path.Combine(directory, PartitionSidecarJournal.CatalogueJournalFileName)).ToString(CultureInfo.InvariantCulture)
                            + " membership_journal_bytes=" + FileLength(Path.Combine(directory, PartitionSidecarJournal.MembershipJournalFileName)).ToString(CultureInfo.InvariantCulture)
                            + " watermark_bytes=" + FileLength(Path.Combine(directory, PartitionSidecarJournal.WatermarkFileName)).ToString(CultureInfo.InvariantCulture));
                        windowStart = Stopwatch.GetTimestamp();
                        windowRecords = 0;
                    }
                }

                ingestWatch.Stop();
                notes.Add("partition-insert-count=" + membershipCount.ToString(CultureInfo.InvariantCulture));
                notes.Add("partition-insert-ms=" + ingestWatch.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("partition-insert-per-second=" + (membershipCount / Math.Max(ingestWatch.Elapsed.TotalSeconds, 0.0000001)).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("partition-disk-bytes=" + DirectorySize(directory).ToString(CultureInfo.InvariantCulture));
                DumpCommitTrace(trace, notes, "partition-fill");

                var queryLatencies = new ConcurrentBag<double>();
                var ingestLatencies = new List<double>();
                using var stop = new CancellationTokenSource();
                var queries = new Task[4];
                for (var q = 0; q < queries.Length; q++)
                {
                    var worker = q;
                    queries[q] = Task.Run(() => RunQueryWorker(partition, group, hotGroup, worker, queryLatencies, stop.Token));
                }

                var extra = Math.Min(2_000, membershipCount);
                for (var i = 0; i < extra; i++)
                {
                    var started = Stopwatch.GetTimestamp();
                    await partition.IngestAsync(
                        new IngestionBatch
                        {
                            ProducerId = 9,
                            FirstProducerSeq = seq,
                            Records = [CreateIngestionRecord(seq, membershipCount + i, group, hotGroup)],
                        }).ConfigureAwait(false);
                    ingestLatencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    seq++;
                }

                stop.Cancel();
                await Task.WhenAll(queries).ConfigureAwait(false);
                notes.Add("concurrent-query-count=" + queryLatencies.Count.ToString(CultureInfo.InvariantCulture));
                notes.Add("concurrent-query-p50-ms=" + Percentile(queryLatencies, 0.50).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("concurrent-query-p95-ms=" + Percentile(queryLatencies, 0.95).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("concurrent-query-p99-ms=" + Percentile(queryLatencies, 0.99).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("concurrent-ingest-p50-ms=" + Percentile(ingestLatencies, 0.50).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("concurrent-ingest-p95-ms=" + Percentile(ingestLatencies, 0.95).ToString("0.###", CultureInfo.InvariantCulture));
                notes.Add("note=QueryRange is the existing serving-index path. This is not a D8 XOVER result.");
            }

            var recover = Stopwatch.StartNew();
            await using var recovered = await OverviewPartition.OpenAsync(options).ConfigureAwait(false);
            recover.Stop();
            notes.Add("partition-recovery-ms=" + recover.Elapsed.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add("partition-recovery-records=" + recovered.RecordCount.ToString(CultureInfo.InvariantCulture));
            var missing = 0;
            var expected = membershipCount + Math.Min(2_000, membershipCount);
            for (var i = 0; i < expected; i++)
            {
                var messageId = OverviewDbD6Lab.MessageId(i);
                var hot = recovered.TryGetByMessageId(hotGroup, messageId);
                var cold = recovered.TryGetByMessageId(group, messageId);
                if ((i % 4 == 0 && hot is null) || (i % 4 != 0 && cold is null))
                {
                    missing++;
                }
            }

            notes.Add("partition-validate-missing=" + missing.ToString(CultureInfo.InvariantCulture));
            if (missing != 0)
            {
                throw new InvalidOperationException("Partition scale validation found missing memberships after recovery.");
            }
        }

        private static void RunQueryWorker(
            OverviewPartition partition,
            byte[] group,
            byte[] hotGroup,
            int worker,
            ConcurrentBag<double> latencies,
            CancellationToken cancellationToken)
        {
            var cursor = 1UL;
            while (!cancellationToken.IsCancellationRequested)
            {
                var started = Stopwatch.GetTimestamp();
                switch (worker)
                {
                    case 0:
                        _ = partition.QueryRange(group, cursor, cursor + 49, 50);
                        cursor = cursor == 1 ? 2UL : 1UL;
                        break;
                    case 1:
                        _ = partition.QueryRange(group, 1, 5_000, 500);
                        break;
                    case 2:
                        _ = partition.QueryRange(hotGroup, 1, 200, 50);
                        break;
                    default:
                        _ = partition.TryGetByMessageId(group, OverviewDbD6Lab.MessageId(1));
                        _ = partition.QueryRange(group, 1, ulong.MaxValue, 20);
                        break;
                }

                latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
        }

        private static IngestionRecord CreateIngestionRecord(ulong producerSeq, int index, byte[] group, byte[] hotGroup) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                CanonicalUtc = 1_724_399_410,
                Bytes = 128,
                Lines = 4,
                ProducerSeq = producerSeq,
                MessageId = OverviewDbD6Lab.MessageId(index),
                Subject = "scale"u8.ToArray(),
                From = "user@example.test"u8.ToArray(),
                References = [],
                DateRaw = [],
                Newsgroups = index % 4 == 0 ? [hotGroup] : [group],
            };

        private static void DumpCommitTrace(PartitionCommitTrace trace, List<string> notes, string prefix)
        {
            var samples = trace.Samples;
            if (samples.Count == 0)
            {
                return;
            }

            var commit = new List<double>(samples.Count);
            var fill = new List<double>(samples.Count);
            for (var i = 0; i < samples.Count; i++)
            {
                commit.Add(samples[i].CommitMs);
                fill.Add(samples[i].FillMs);
            }

            notes.Add(prefix + "-commit-count=" + samples.Count.ToString(CultureInfo.InvariantCulture));
            notes.Add(prefix + "-commit-p50-ms=" + Percentile(commit, 0.50).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add(prefix + "-commit-p95-ms=" + Percentile(commit, 0.95).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add(prefix + "-commit-p99-ms=" + Percentile(commit, 0.99).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add(prefix + "-commit-max-ms=" + Percentile(commit, 1.0).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add(prefix + "-fill-p50-ms=" + Percentile(fill, 0.50).ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add(prefix + "-first-commit-ms=" + samples[0].CommitMs.ToString("0.###", CultureInfo.InvariantCulture));
            notes.Add(prefix + "-last-commit-ms=" + samples[^1].CommitMs.ToString("0.###", CultureInfo.InvariantCulture));
        }

        private static byte[] ScaleNewsgroup(int index) =>
            (index % 10) switch
            {
                0 or 1 or 2 or 3 or 4 => "alt.hot.group"u8.ToArray(),
                5 => "alt.test"u8.ToArray(),
                6 => "alt.binaries.multimedia"u8.ToArray(),
                7 => "comp.os.linux.networking.questions"u8.ToArray(),
                8 => "news.software.nntp"u8.ToArray(),
                _ => "alt.cold.group"u8.ToArray(),
            };

        private static long DirectorySize(string directory)
        {
            long total = 0;
            foreach (var file in Directory.EnumerateFiles(directory, "*", SearchOption.AllDirectories))
            {
                total += new FileInfo(file).Length;
            }

            return total;
        }

        private static long FileLength(string path) => File.Exists(path) ? new FileInfo(path).Length : 0;

        private static double Percentile(IEnumerable<double> values, double percentile)
        {
            var ordered = values.OrderBy(static value => value).ToArray();
            if (ordered.Length == 0)
            {
                return 0;
            }

            var index = Math.Min(ordered.Length - 1, (int)Math.Ceiling(percentile * ordered.Length) - 1);
            return ordered[Math.Max(0, index)];
        }
    }
}
