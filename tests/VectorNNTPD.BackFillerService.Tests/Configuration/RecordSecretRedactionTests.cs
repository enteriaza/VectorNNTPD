using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.RegularExpressions;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.BackFillerService.Tests.Configuration
{
    /// <summary>
    /// Regresses BF-SEC-05 for BackFiller records: the record <c>ToString</c> never renders secret members, including
    /// through a parent record, while equality, hashing, and <c>with</c> copies still use the real values.
    /// </summary>
    public sealed partial class RecordSecretRedactionTests
    {
        /// <summary>Prefix shared by every sentinel, so one absence check covers all of them.</summary>
        private const string SentinelPrefix = "BFSEC05_SENTINEL";

        /// <summary>Provider password sentinel.</summary>
        private const string ProviderPassword = "BFSEC05_SENTINEL_PASSWORD_7F91";

        /// <summary>NntpDB connection-string password sentinel.</summary>
        private const string ConnectionStringPassword = "BFSEC05_SENTINEL_CONNSTR_7F92";

        /// <summary><see cref="BackFillerProviderDefinition"/> redacts <c>Password</c> and keeps the connection identity.</summary>
        [Fact]
        public void BackFillerProviderDefinition_redacts_password()
        {
            var provider = CreateProvider();

            var text = provider.ToString();

            AssertNoSentinel(text);
            Assert.Contains("Password = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("Backbone = Giganews", text, StringComparison.Ordinal);
            Assert.Contains("Host = news.provider.example", text, StringComparison.Ordinal);
            Assert.Contains("Port = 563", text, StringComparison.Ordinal);
            Assert.Contains("UseTls = True", text, StringComparison.Ordinal);
            Assert.Contains("Username = backfill-user", text, StringComparison.Ordinal);
            Assert.Contains("MaxSessions = 40", text, StringComparison.Ordinal);
            Assert.Contains("KeepAliveSeconds = 30", text, StringComparison.Ordinal);
            Assert.StartsWith("BackFillerProviderDefinition { ", text, StringComparison.Ordinal);
        }

        /// <summary>
        /// Record equality still compares the real password, so the account refresh still detects a password change.
        /// <c>with</c> keeps every other member, and the connection-identity check is unchanged.
        /// </summary>
        [Fact]
        public void BackFillerProviderDefinition_equality_and_with_are_unchanged()
        {
            var left = CreateProvider();
            var right = CreateProvider();
            var rotated = left with { Password = "BFSEC05_SENTINEL_OTHER_7F98" };

            Assert.Equal(left, right);
            Assert.Equal(left.GetHashCode(), right.GetHashCode());
            Assert.NotEqual(left, rotated);
            Assert.False(rotated.HasSameConnectionIdentity(left));
            Assert.Equal("BFSEC05_SENTINEL_OTHER_7F98", rotated.Password);
            Assert.Equal(left.Host, rotated.Host);
            Assert.Equal(left.ToString(), rotated.ToString());
            AssertNoSentinel(rotated.ToString());
        }

        /// <summary>Authentication disabled renders the null password as the generated record would.</summary>
        [Fact]
        public void BackFillerProviderDefinition_without_credentials_renders_empty()
        {
            var text = (CreateProvider() with { Username = null, Password = null }).ToString();

            Assert.Contains("Username = , Password = , MinSessions", text, StringComparison.Ordinal);
            Assert.DoesNotContain("[REDACTED]", text, StringComparison.Ordinal);
        }

        /// <summary><see cref="ProviderAccountRow"/> redacts <c>Password</c> and keeps the raw row diagnostics.</summary>
        [Fact]
        public void ProviderAccountRow_redacts_password()
        {
            var row = new ProviderAccountRow("Giganews", "news.provider.example", 30, 40, "backfill-user", ProviderPassword, 563, "y");

            var text = row.ToString();

            AssertNoSentinel(text);
            Assert.Contains("Password = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("Hostname = news.provider.example", text, StringComparison.Ordinal);
            Assert.Contains("MaxConnections = 40", text, StringComparison.Ordinal);
            Assert.Contains("UseSslRaw = y", text, StringComparison.Ordinal);
            Assert.Equal(row, row with { });
            Assert.Equal(row.GetHashCode(), (row with { }).GetHashCode());
            Assert.NotEqual(row, row with { Password = "BFSEC05_SENTINEL_OTHER_7F98" });
        }

        /// <summary>
        /// The account mapper's result prints its provider list by type name only, and the mapped definition itself is redacted.
        /// </summary>
        [Fact]
        public void ProviderAccountMapResult_does_not_print_mapped_passwords()
        {
            var result = ProviderAccountMapper.Map(
                [new ProviderAccountRow("Giganews", "news.provider.example", 30, 40, "backfill-user", ProviderPassword, 563, "y")],
                BackFillerAccountsOptions.HardMaximumConnectionsPerProvider);

            AssertNoSentinel(result.ToString());
            var provider = Assert.Single(result.Providers);
            Assert.Equal(ProviderPassword, provider.Password);
            AssertNoSentinel(provider.ToString());
        }

        /// <summary><see cref="NntpDbRuntimeOptions"/> redacts the whole connection string and keeps server and database.</summary>
        [Fact]
        public void NntpDbRuntimeOptions_redacts_connection_string()
        {
            var options = new NntpDbRuntimeOptions(CreateConnectionString(), "db.example", "nntp");

            var text = options.ToString();

            AssertNoSentinel(text);
            Assert.DoesNotContain("Password=", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("User ID", text, StringComparison.OrdinalIgnoreCase);
            Assert.Equal("NntpDbRuntimeOptions { ConnectionString = [REDACTED], Server = db.example, Database = nntp }", text);
            Assert.Equal(options, options with { });
            Assert.NotEqual(options, options with { ConnectionString = "Server=db.example;Password=other" });
        }

        /// <summary>
        /// <see cref="BackFillerRuntimeOptions"/> prints its nested <see cref="NntpDbRuntimeOptions"/> through the redacted
        /// member list. Neither the password nor any connection-string text appears; non-secret settings remain.
        /// </summary>
        [Fact]
        public void BackFillerRuntimeOptions_nested_connection_string_is_redacted()
        {
            var runtime = CreateRuntime();

            var text = runtime.ToString();

            AssertNoSentinel(text);
            Assert.DoesNotContain("Password=", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("User ID=", text, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("NntpDb = NntpDbRuntimeOptions { ConnectionString = [REDACTED], Server = db.example, Database = nntp }", text, StringComparison.Ordinal);
            Assert.Contains("ServerId = 1", text, StringComparison.Ordinal);
            Assert.Contains("BindPortTls = 1190", text, StringComparison.Ordinal);
            Assert.Contains("Shutdown = BackFillerShutdownRuntimeOptions {", text, StringComparison.Ordinal);
            Assert.Equal(CreateConnectionString(), runtime.NntpDb.ConnectionString);
        }

        /// <summary><c>with</c> on the parent snapshot keeps the nested connection string and the redaction.</summary>
        [Fact]
        public void BackFillerRuntimeOptions_with_is_unchanged()
        {
            var runtime = CreateRuntime();
            var copy = runtime with { BindPortTls = 1191 };

            Assert.Same(runtime.NntpDb, copy.NntpDb);
            Assert.Same(runtime.DnsIdentity, copy.DnsIdentity);
            Assert.Equal(runtime, runtime with { });
            Assert.NotEqual(runtime, copy);
            AssertNoSentinel(copy.ToString());
            Assert.Contains("BindPortTls = 1191", copy.ToString(), StringComparison.Ordinal);
        }

        /// <summary>
        /// Every BackFiller record or record struct with a secret-named string member overrides the generated <c>PrintMembers</c>.
        /// </summary>
        [Fact]
        public void Every_secret_bearing_backfiller_record_overrides_PrintMembers()
        {
            static bool IsGenerated(Type type) =>
                type.GetMethod("PrintMembers", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly, [typeof(StringBuilder)])!
                    .GetCustomAttribute<CompilerGeneratedAttribute>() is not null;

            Assert.True(IsGenerated(typeof(RejectedProviderAccountRow)));
            Assert.False(IsGenerated(typeof(BackFillerProviderDefinition)));
            Assert.False(IsGenerated(typeof(ProviderAccountRow)));
            Assert.False(IsGenerated(typeof(NntpDbRuntimeOptions)));

            var unsafeRecords = new List<string>();
            foreach (var type in typeof(BackFillerRuntimeOptions).Assembly.GetTypes())
            {
                var printMembers = type.GetMethod(
                    "PrintMembers",
                    BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.DeclaredOnly,
                    [typeof(StringBuilder)]);
                if (printMembers is null || printMembers.GetCustomAttribute<CompilerGeneratedAttribute>() is null)
                {
                    continue;
                }

                if (type
                    .GetProperties(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
                    .Any(static property => property.PropertyType == typeof(string) && SecretName().IsMatch(property.Name)))
                {
                    unsafeRecords.Add(type.FullName!);
                }
            }

            Assert.Empty(unsafeRecords);
        }

        /// <summary>Member names treated as secret.</summary>
        /// <returns>Case-insensitive pattern.</returns>
        [GeneratedRegex("Password|ApiKey|ConnectionString|Secret|Token|PrivateKey|Passphrase", RegexOptions.IgnoreCase)]
        private static partial Regex SecretName();

        /// <summary>Asserts that no sentinel value appears in <paramref name="text"/>.</summary>
        /// <param name="text">Rendered record text.</param>
        private static void AssertNoSentinel(string text) =>
            Assert.DoesNotContain(SentinelPrefix, text, StringComparison.Ordinal);

        /// <summary>Creates a provider definition with a sentinel password.</summary>
        /// <returns>Provider definition.</returns>
        private static BackFillerProviderDefinition CreateProvider() =>
            new("Giganews", "news.provider.example", 563, true, "backfill-user", ProviderPassword, 0, 40, 30);

        /// <summary>Creates a connection string whose password is a sentinel.</summary>
        /// <returns>Connection string.</returns>
        private static string CreateConnectionString() =>
            "Server=db.example;Database=nntp;User ID=nntparticles;Password=" + ConnectionStringPassword;

        /// <summary>Creates a runtime snapshot through the production factory with a sentinel connection string.</summary>
        /// <returns>Runtime snapshot.</returns>
        private static BackFillerRuntimeOptions CreateRuntime() =>
            BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                new NntpDbOptions { ConnectionString = CreateConnectionString() });
    }
}
