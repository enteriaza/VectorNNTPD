using System.Globalization;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>Process-kill helper used by recovery tests.</summary>
    internal static class KillHost
    {
        /// <summary>Appends durable log records until the process is killed.</summary>
        /// <param name="directory">Log directory.</param>
        /// <param name="partitionId">Partition identity.</param>
        /// <returns>Exit code. The method normally does not return because the test kills the process.</returns>
        internal static async Task<int> RunLogAsync(string directory, ulong partitionId)
        {
            await using var log = await DurableAppendLog.OpenAsync(new AppendLogOptions
            {
                Directory = directory,
                PartitionId = partitionId,
                MaxPendingRecords = 1,
                CommitInterval = TimeSpan.Zero,
            }).ConfigureAwait(false);

            var progressPath = Path.Combine(directory, "progress.txt");
            for (var i = 1; i <= 100_000; i++)
            {
                var receipt = await log.AppendAsync(CreatePayload(i)).ConfigureAwait(false);
                await File.WriteAllTextAsync(progressPath, receipt.LogSeq.ToString(CultureInfo.InvariantCulture)).ConfigureAwait(false);
            }

            return 0;
        }

        /// <summary>Opens a locator shard, writes one durable membership, and waits to be killed.</summary>
        /// <param name="dataDirectory">OverviewDB data directory.</param>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <returns>Exit code. The method normally does not return because the test kills the process.</returns>
        internal static async Task<int> RunLocatorAsync(string dataDirectory, ulong shardId)
        {
            await using var store = await LocatorShardStore.OpenAsync(new LocatorShardOptions
            {
                DataDirectory = dataDirectory,
                ShardId = shardId,
            }).ConfigureAwait(false);

            await store.UpsertAsync("<kill-locator@example.com>"u8.ToArray(), "alt.test"u8.ToArray(), 3, 10).ConfigureAwait(false);
            var progressPath = Path.Combine(dataDirectory, "progress.txt");
            await File.WriteAllTextAsync(progressPath, "1").ConfigureAwait(false);
            await Task.Delay(Timeout.InfiniteTimeSpan).ConfigureAwait(false);
            return 0;
        }

        /// <summary>Ingests durable partition records until the process is killed.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="partitionId">Partition identity.</param>
        /// <returns>Exit code. The method normally does not return because the test kills the process.</returns>
        internal static async Task<int> RunIngestAsync(string directory, ulong partitionId)
        {
            await using var partition = await OverviewPartition.OpenAsync(new PartitionOptions
            {
                Directory = directory,
                PartitionId = partitionId,
                MaxPendingRecords = 1,
                CommitInterval = TimeSpan.Zero,
            }).ConfigureAwait(false);

            var progressPath = Path.Combine(directory, "progress.txt");
            for (var i = 1; i <= 100_000; i++)
            {
                var receipt = await partition.IngestAsync(CreateBatch(i)).ConfigureAwait(false);
                await File.WriteAllTextAsync(progressPath, i.ToString(CultureInfo.InvariantCulture)).ConfigureAwait(false);
                _ = receipt;
            }

            return 0;
        }

        /// <summary>
        /// Publishes one cross-posted article, pauses after the first durable membership, and waits to be killed.
        /// </summary>
        /// <param name="manifestPath">JSON manifest written by the recovery test. Connection strings are read from the environment and never logged.</param>
        /// <returns>Exit code. The method normally does not return because the test kills the process.</returns>
        internal static async Task<int> RunFanOutAsync(string manifestPath)
        {
            var json = await File.ReadAllTextAsync(manifestPath).ConfigureAwait(false);
            var manifest = JsonSerializer.Deserialize<FanOutKillManifest>(
                    json,
                    new JsonSerializerOptions { PropertyNameCaseInsensitive = true })
                ?? throw new InvalidOperationException("Fan-out kill manifest is missing.");
            var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                connectionString = Environment.GetEnvironmentVariable("VECTORNNTP_NNTPDB_INTEGRATION");
            }

            if (string.IsNullOrWhiteSpace(connectionString))
            {
                Console.Error.WriteLine("Fan-out kill helper requires a live catalogue connection.");
                return 2;
            }

            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions { ConnectionString = connectionString.Trim(), StartupTimeout = TimeSpan.FromSeconds(15) }),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None).ConfigureAwait(false);
            var stores = new Dictionary<int, OverviewStore>();
            var catalogues = new Dictionary<int, MySqlOverviewDbPlacementCatalogue>();
            try
            {
                foreach (var group in manifest.Groups)
                {
                    if (!catalogues.ContainsKey(group.ServerId))
                    {
                        var catalogue = new MySqlOverviewDbPlacementCatalogue(database, group.ServerId);
                        await catalogue.VerifySchemaAsync().ConfigureAwait(false);
                        catalogues[group.ServerId] = catalogue;
                        stores[group.ServerId] = await OverviewStore.OpenAsync(
                            Path.Combine(manifest.StoreRoot, "server-" + group.ServerId.ToString(CultureInfo.InvariantCulture)),
                            new PartitionOptions
                            {
                                Directory = manifest.StoreRoot,
                                Placement = catalogue,
                                MaxPendingRecords = 1,
                                CommitInterval = TimeSpan.Zero,
                            }).ConfigureAwait(false);
                    }
                }

                var fanOut = new OverviewMembershipFanOut(catalogues[manifest.Groups[0].ServerId], stores);
                var paused = 0;
                fanOut.AfterMembership = async (membership, _) =>
                {
                    if (membership.State is OverviewMembershipState.Durable or OverviewMembershipState.AlreadyPresent)
                    {
                        paused++;
                        if (paused == 1)
                        {
                            await File.WriteAllTextAsync(
                                Path.Combine(manifest.StoreRoot, "progress.txt"),
                                membership.ArticleNumber.ToString(CultureInfo.InvariantCulture)).ConfigureAwait(false);
                            await Task.Delay(Timeout.InfiniteTimeSpan).ConfigureAwait(false);
                        }
                    }
                };

                var names = EncodeGroupNames(manifest.Groups);
                var numbers = new ulong[names.Length];
                for (var i = 0; i < numbers.Length; i++)
                {
                    numbers[i] = (ulong)(i + 1);
                }

                await fanOut.PublishAsync(
                    new OverviewLogicalArticle
                    {
                        MessageId = Encoding.ASCII.GetBytes(manifest.MessageId),
                        Newsgroups = names,
                        Subject = "kill-fanout"u8.ToArray(),
                        From = "a@b.c"u8.ToArray(),
                        References = [],
                        CanonicalUtc = 1798027200,
                        Bytes = 100,
                        Lines = 1,
                        ArticleNumbers = numbers,
                    },
                    manifest.ProducerId).ConfigureAwait(false);
                return 0;
            }
            finally
            {
                foreach (var store in stores.Values)
                {
                    await store.DisposeAsync().ConfigureAwait(false);
                }

                await database.DisposeAsync().ConfigureAwait(false);
            }
        }

        private static byte[][] EncodeGroupNames(FanOutKillGroup[] groups)
        {
            var names = new byte[groups.Length][];
            for (var i = 0; i < groups.Length; i++)
            {
                names[i] = Encoding.ASCII.GetBytes(groups[i].Name);
            }

            return names;
        }

        private sealed class FanOutKillManifest
        {
            public string StoreRoot { get; set; } = "";

            public string MessageId { get; set; } = "";

            public ulong ProducerId { get; set; }

            public FanOutKillGroup[] Groups { get; set; } = [];
        }

        private sealed class FanOutKillGroup
        {
            public string Name { get; set; } = "";

            public int ServerId { get; set; }
        }

        private static LogPayload CreatePayload(int i) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                GroupId = 10,
                CanonicalUtc = 1798027200,
                Bytes = (uint)i,
                Lines = 1,
                Subject = "kill"u8.ToArray(),
                From = "a@b.c"u8.ToArray(),
                MessageId = System.Text.Encoding.ASCII.GetBytes($"<kill{i}@example.com>"),
                References = [],
                DateRaw = [],
            };

        private static IngestionBatch CreateBatch(int i) =>
            new()
            {
                ProducerId = 1,
                FirstProducerSeq = (ulong)i,
                Records =
                [
                    new IngestionRecord
                    {
                        SourceKind = SourceKind.Live,
                        DateMode = DateMode.Canonical,
                        CanonicalUtc = 1798027200,
                        Bytes = (uint)i,
                        Lines = 1,
                        ProducerSeq = (ulong)i,
                        MessageId = System.Text.Encoding.ASCII.GetBytes($"<kill{i}@example.com>"),
                        Subject = "kill"u8.ToArray(),
                        From = "a@b.c"u8.ToArray(),
                        References = [],
                        DateRaw = [],
                        Newsgroups = ["alt.test"u8.ToArray()],
                        ArticleNumber = (ulong)i,
                    },
                ],
            };
    }
}
