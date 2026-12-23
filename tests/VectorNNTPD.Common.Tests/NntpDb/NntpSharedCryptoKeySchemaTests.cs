using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Tests.NntpDb
{
    /// <summary>
    /// Checks the central crypto-key migration and, when live verification is enabled, its population behaviour.
    /// </summary>
    public sealed class NntpSharedCryptoKeySchemaTests
    {
        private const string EnableVariable = "VECTORNNTPD_LIVE_NNTPDB_VERIFY";

        /// <summary>The migration adds both key columns and generates each key independently with MySQL's CSPRNG.</summary>
        [Fact]
        public void Migration_adds_both_columns_and_populates_only_empty_keys()
        {
            var sql = File.ReadAllText(FindMigration());
            Assert.Contains("ADD COLUMN xtracekey VARCHAR(64)", sql, StringComparison.Ordinal);
            Assert.Contains("ADD COLUMN accountcacheencryptionkey VARCHAR(64)", sql, StringComparison.Ordinal);
            Assert.Contains("SET xtracekey = LOWER(HEX(RANDOM_BYTES(32)))", sql, StringComparison.Ordinal);
            Assert.Contains("SET accountcacheencryptionkey = LOWER(HEX(RANDOM_BYTES(32)))", sql, StringComparison.Ordinal);
            Assert.Contains("WHERE xtracekey IS NULL OR TRIM(xtracekey) = ''", sql, StringComparison.Ordinal);
            Assert.Contains("WHERE accountcacheencryptionkey IS NULL OR TRIM(accountcacheencryptionkey) = ''", sql, StringComparison.Ordinal);
            Assert.Contains("MODIFY COLUMN xtracekey VARCHAR(64) NOT NULL", sql, StringComparison.Ordinal);
            Assert.Contains("MODIFY COLUMN accountcacheencryptionkey VARCHAR(64) NOT NULL", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("UUID()", sql, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("RAND()", sql, StringComparison.Ordinal);
        }

        /// <summary>
        /// Applies the migration to a scratch copy of <c>nntpsharedconfig</c>, then re-applies it.
        /// Enabled only when <c>VECTORNNTPD_LIVE_NNTPDB_VERIFY=1</c>.
        /// </summary>
        [Fact]
        public async Task Live_migration_generates_independent_keys_and_preserves_them_on_rerun()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable(EnableVariable), "1", StringComparison.Ordinal))
            {
                return;
            }

            var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            Assert.False(string.IsNullOrWhiteSpace(connectionString));
            var scratch = "vnntpd_crypto_" + Guid.NewGuid().ToString("N")[..12];
            var procedure = scratch + "_migrate";
            var script = File.ReadAllText(FindMigration())
                .Replace("vectornntpd_add_nntpsharedconfig_crypto_keys", procedure, StringComparison.Ordinal)
                .Replace("nntpsharedconfig", scratch, StringComparison.Ordinal);

            await using var connection = new MySqlConnection(connectionString);
            await connection.OpenAsync();
            try
            {
                await ExecuteAsync(connection, "CREATE TABLE `" + scratch + "` LIKE nntpsharedconfig");
                await ExecuteAsync(connection, "INSERT INTO `" + scratch + "` SELECT * FROM nntpsharedconfig");
                await ExecuteAsync(connection, "ALTER TABLE `" + scratch + "` DROP COLUMN xtracekey, DROP COLUMN accountcacheencryptionkey");

                await ApplyMigrationAsync(connection, script);
                var first = await ReadKeysAsync(connection, scratch);
                Assert.True(NntpSharedKeyEncoding.TryDecode(first.XTrace, out var xtrace));
                Assert.True(NntpSharedKeyEncoding.TryDecode(first.Cache, out var cache));
                Assert.Equal(32, xtrace.Length);
                Assert.Equal(32, cache.Length);
                Assert.Equal(64, first.XTrace.Length);
                Assert.Equal(64, first.Cache.Length);
                Assert.False(xtrace.AsSpan().SequenceEqual(cache));
                Assert.Equal("NO", await ScalarAsync(connection, "SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '" + scratch + "' AND COLUMN_NAME = 'xtracekey'"));
                Assert.Equal("NO", await ScalarAsync(connection, "SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '" + scratch + "' AND COLUMN_NAME = 'accountcacheencryptionkey'"));

                await ApplyMigrationAsync(connection, script);
                var second = await ReadKeysAsync(connection, scratch);
                Assert.Equal(Fingerprint(first.XTrace), Fingerprint(second.XTrace));
                Assert.Equal(Fingerprint(first.Cache), Fingerprint(second.Cache));

                await ExecuteAsync(connection, "ALTER TABLE `" + scratch + "` MODIFY COLUMN xtracekey VARCHAR(64) NULL");
                await ExecuteAsync(connection, "UPDATE `" + scratch + "` SET xtracekey = NULL");
                await ApplyMigrationAsync(connection, script);
                var third = await ReadKeysAsync(connection, scratch);
                Assert.True(NntpSharedKeyEncoding.TryDecode(third.XTrace, out _));
                Assert.NotEqual(Fingerprint(first.XTrace), Fingerprint(third.XTrace));
                Assert.Equal(Fingerprint(first.Cache), Fingerprint(third.Cache));
            }
            finally
            {
                await ExecuteAsync(connection, "DROP PROCEDURE IF EXISTS `" + procedure + "`");
                await ExecuteAsync(connection, "DROP TABLE IF EXISTS `" + scratch + "`");
            }
        }

        private static string Fingerprint(string value) =>
            Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(value)));

        private static async Task ApplyMigrationAsync(MySqlConnection connection, string script)
        {
            var delimiter = ";";
            var buffer = new System.Text.StringBuilder();
            foreach (var raw in script.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n'))
            {
                var line = raw.Trim();
                if (line.StartsWith("--", StringComparison.Ordinal) || line.Length == 0)
                {
                    continue;
                }

                if (line.StartsWith("DELIMITER ", StringComparison.Ordinal))
                {
                    delimiter = line["DELIMITER ".Length..].Trim();
                    continue;
                }

                buffer.AppendLine(raw);
                var text = buffer.ToString().TrimEnd();
                if (!text.EndsWith(delimiter, StringComparison.Ordinal))
                {
                    continue;
                }

                var statement = text[..^delimiter.Length].Trim();
                buffer.Clear();
                if (statement.Length > 0)
                {
                    await ExecuteAsync(connection, statement);
                }
            }

            var remainder = buffer.ToString().Trim();
            if (remainder.Length > 0)
            {
                await ExecuteAsync(connection, remainder);
            }
        }

        private static async Task<(string XTrace, string Cache)> ReadKeysAsync(MySqlConnection connection, string table)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT xtracekey, accountcacheencryptionkey FROM `" + table + "`";
            await using var reader = await command.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            var xtrace = reader.GetString(0);
            var cache = reader.GetString(1);
            Assert.False(await reader.ReadAsync());
            return (xtrace, cache);
        }

        private static async Task<string> ScalarAsync(MySqlConnection connection, string sql)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            var value = await command.ExecuteScalarAsync();
            return Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty;
        }

        private static async Task ExecuteAsync(MySqlConnection connection, string sql)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }

        private static string FindMigration()
        {
            for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
            {
                var candidate = Path.Join(directory.FullName, "docs", "schema", "nntpsharedconfig-crypto-keys.sql");
                if (File.Exists(candidate))
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException("docs/schema/nntpsharedconfig-crypto-keys.sql was not found.");
        }
    }
}
