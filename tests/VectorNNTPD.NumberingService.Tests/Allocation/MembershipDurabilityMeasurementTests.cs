using System.Diagnostics;
using Microsoft.Data.Sqlite;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>
    /// Isolated SQLite commit-cost measurement for <c>synchronous=NORMAL</c> versus <c>synchronous=FULL</c>.
    /// Writes local evidence under <c>.artifacts/numbering-bench</c>. This is not a CI baseline.
    /// </summary>
    public sealed class MembershipDurabilityMeasurementTests
    {
        /// <summary>
        /// Measures confirmation-sized WAL commits under NORMAL and FULL on this machine.
        /// </summary>
        [Fact]
        public void SynchronousNormalAndFull_ReportsCommitCost()
        {
            SQLitePCL.Batteries_V2.Init();
            var directory = NumberingTestSupport.CreateTempDirectory();
            try
            {
                var normal = Measure(Path.Combine(directory, "normal.sqlite"), "NORMAL", 128);
                var full = Measure(Path.Combine(directory, "full.sqlite"), "FULL", 128);
                var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
                Directory.CreateDirectory(reportDirectory);
                File.WriteAllText(
                    Path.Combine(reportDirectory, "durability-sync.txt"),
                    $"commits={normal.Commits}{Environment.NewLine}" +
                    $"normal_total_ms={normal.TotalMs:F3}{Environment.NewLine}" +
                    $"normal_mean_ms={normal.MeanMs:F3}{Environment.NewLine}" +
                    $"normal_p95_ms={normal.P95Ms:F3}{Environment.NewLine}" +
                    $"full_total_ms={full.TotalMs:F3}{Environment.NewLine}" +
                    $"full_mean_ms={full.MeanMs:F3}{Environment.NewLine}" +
                    $"full_p95_ms={full.P95Ms:F3}{Environment.NewLine}");
                Assert.True(normal.Commits == 128);
                Assert.True(full.Commits == 128);

                var batched = MeasureStoreConfirm(Path.Combine(directory, "store-batch.sqlite"), marksPerCall: 256, calls: 32);
                var single = MeasureStoreConfirm(Path.Combine(directory, "store-single.sqlite"), marksPerCall: 1, calls: 256);
                File.AppendAllText(
                    Path.Combine(reportDirectory, "durability-sync.txt"),
                    $"store_batch_marks_per_call={batched.MarksPerCall}{Environment.NewLine}" +
                    $"store_batch_calls={batched.Calls}{Environment.NewLine}" +
                    $"store_batch_mean_ms={batched.MeanMs:F3}{Environment.NewLine}" +
                    $"store_batch_marks_per_sec={batched.MarksPerSec:F1}{Environment.NewLine}" +
                    $"store_single_marks_per_call={single.MarksPerCall}{Environment.NewLine}" +
                    $"store_single_calls={single.Calls}{Environment.NewLine}" +
                    $"store_single_mean_ms={single.MeanMs:F3}{Environment.NewLine}" +
                    $"store_single_marks_per_sec={single.MarksPerSec:F1}{Environment.NewLine}");
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Measures MembershipStore confirmation cost for batched and single-mark calls.</summary>
        /// <param name="path">Database path.</param>
        /// <param name="marksPerCall">Marks confirmed in one <see cref="MembershipStore.MarkConfirmed"/> call.</param>
        /// <param name="calls">Number of confirmation calls.</param>
        /// <returns>Call size, count, mean duration, and membership confirm rate.</returns>
        private static (int MarksPerCall, int Calls, double MeanMs, double MarksPerSec) MeasureStoreConfirm(string path, int marksPerCall, int calls)
        {
            using var store = new MembershipStore(path);
            var totalMarks = marksPerCall * calls;
            var records = new AllocationRecord[totalMarks];
            var marks = new MembershipConfirmMark[totalMarks];
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            for (var i = 0; i < totalMarks; i++)
            {
                records[i] = CreateRecord(i, now);
                marks[i] = new MembershipConfirmMark(records[i].GroupOctets, records[i].MessageIdOctets, records[i].ProducerId, records[i].ProducerSeq);
            }

            store.Insert(records);
            var started = Stopwatch.StartNew();
            for (var call = 0; call < calls; call++)
            {
                store.MarkConfirmed(marks.AsSpan(call * marksPerCall, marksPerCall).ToArray());
            }

            started.Stop();
            var meanMs = started.Elapsed.TotalMilliseconds / calls;
            var marksPerSec = totalMarks / Math.Max(started.Elapsed.TotalSeconds, 0.000001);
            return (marksPerCall, calls, meanMs, marksPerSec);
        }

        /// <summary>Creates one membership row for confirmation measurement.</summary>
        /// <param name="index">Unique article and producer sequence.</param>
        /// <param name="allocatedUnixMs">Allocation timestamp.</param>
        /// <returns>The membership record.</returns>
        private static AllocationRecord CreateRecord(int index, long allocatedUnixMs)
        {
            var group = "alt.test"u8.ToArray();
            var messageIdOctets = System.Text.Encoding.ASCII.GetBytes("<store-confirm-" + index + "@example.test>");
            var groupHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
            var messageHash = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.HashLength];
            var identity = new byte[VectorNNTPD.Common.Messaging.Numbering.NumberingLimits.IdentityLength];
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashGroup(group, groupHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.HashMessageId(messageIdOctets, messageHash);
            VectorNNTPD.Common.Messaging.Numbering.NumberingIdentity.WriteIdentity(groupHash, messageHash, identity);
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
                OverviewPayload = NumberingTestSupport.EncodeOverview("<store-confirm-" + index + "@example.test>", "alt.test"),
            };
        }

        /// <summary>Runs confirmation-sized immediate transactions against one WAL database.</summary>
        /// <param name="path">Database path.</param>
        /// <param name="synchronous">SQLite synchronous pragma value.</param>
        /// <param name="commits">Number of measured commits.</param>
        /// <returns>Aggregate commit timings.</returns>
        private static (int Commits, double TotalMs, double MeanMs, double P95Ms) Measure(string path, string synchronous, int commits)
        {
            using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            Execute(connection, "PRAGMA journal_mode=WAL;");
            Execute(connection, "PRAGMA synchronous=" + synchronous + ";");
            Execute(connection, "PRAGMA busy_timeout=5000;");
            Execute(
                connection,
                """
                CREATE TABLE memberships (
                  group_octets BLOB NOT NULL,
                  message_id_octets BLOB NOT NULL,
                  allocation_state INTEGER NOT NULL,
                  PRIMARY KEY (group_octets, message_id_octets)
                );
                CREATE TABLE article_operations (
                  producer_id BLOB NOT NULL,
                  producer_seq BLOB NOT NULL,
                  membership_count INTEGER NOT NULL,
                  confirmed_count INTEGER NOT NULL,
                  completed INTEGER NOT NULL,
                  PRIMARY KEY (producer_id, producer_seq)
                );
                """);

            var group = "alt.test"u8.ToArray();
            for (var i = 0; i < commits; i++)
            {
                using var insert = connection.CreateCommand();
                insert.CommandText = "INSERT INTO memberships(group_octets, message_id_octets, allocation_state) VALUES ($g, $m, 1);";
                insert.Parameters.AddWithValue("$g", group);
                insert.Parameters.AddWithValue("$m", System.Text.Encoding.ASCII.GetBytes("<sync-" + i + "@example.test>"));
                insert.ExecuteNonQuery();
                using var article = connection.CreateCommand();
                article.CommandText = "INSERT INTO article_operations(producer_id, producer_seq, membership_count, confirmed_count, completed) VALUES ($p, $s, 1, 0, 0);";
                article.Parameters.AddWithValue("$p", new byte[] { 1, 0, 0, 0, 0, 0, 0, 0 });
                article.Parameters.AddWithValue("$s", BitConverter.GetBytes((ulong)i + 1));
                article.ExecuteNonQuery();
            }

            var samples = new double[commits];
            var started = Stopwatch.StartNew();
            for (var i = 0; i < commits; i++)
            {
                var sampleStart = Stopwatch.GetTimestamp();
                Execute(connection, "BEGIN IMMEDIATE;");
                using (var confirm = connection.CreateCommand())
                {
                    confirm.CommandText = "UPDATE memberships SET allocation_state = 4 WHERE group_octets = $g AND message_id_octets = $m AND allocation_state <> 4;";
                    confirm.Parameters.AddWithValue("$g", group);
                    confirm.Parameters.AddWithValue("$m", System.Text.Encoding.ASCII.GetBytes("<sync-" + i + "@example.test>"));
                    confirm.ExecuteNonQuery();
                }

                using (var complete = connection.CreateCommand())
                {
                    complete.CommandText =
                        """
                        UPDATE article_operations
                        SET confirmed_count = confirmed_count + 1,
                            completed = CASE WHEN confirmed_count + 1 >= membership_count THEN 1 ELSE completed END
                        WHERE producer_id = $p AND producer_seq = $s AND completed = 0;
                        """;
                    complete.Parameters.AddWithValue("$p", new byte[] { 1, 0, 0, 0, 0, 0, 0, 0 });
                    complete.Parameters.AddWithValue("$s", BitConverter.GetBytes((ulong)i + 1));
                    complete.ExecuteNonQuery();
                }

                Execute(connection, "COMMIT;");
                samples[i] = Stopwatch.GetElapsedTime(sampleStart).TotalMilliseconds;
            }

            Array.Sort(samples);
            var total = started.Elapsed.TotalMilliseconds;
            return (commits, total, total / commits, samples[(int)Math.Ceiling(0.95 * commits) - 1]);
        }

        /// <summary>Executes one non-query statement.</summary>
        /// <param name="connection">Open connection.</param>
        /// <param name="sql">Statement text.</param>
        private static void Execute(SqliteConnection connection, string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        /// <summary>Walks parents until a directory containing <c>VectorNNTPD.slnx</c> is found.</summary>
        /// <returns>The repository root.</returns>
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

            throw new InvalidOperationException("Repository root was not found.");
        }
    }
}
