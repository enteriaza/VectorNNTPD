using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.RegularExpressions;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Tests.NntpDb;

namespace VectorNNTPD.Common.Tests.Core
{
    /// <summary>
    /// Regresses BF-SEC-05 for Common records: the record <c>ToString</c> never renders secret members, while
    /// equality, hashing, and <c>with</c> copies still use the real values.
    /// </summary>
    public sealed partial class RecordSecretRedactionTests
    {
        /// <summary>Prefix shared by every sentinel, so one absence check covers all of them.</summary>
        private const string SentinelPrefix = "BFSEC05_SENTINEL";

        /// <summary>RabbitMQ password sentinel.</summary>
        private const string RabbitMqPassword = "BFSEC05_SENTINEL_RMQPASS_7F93";

        /// <summary>PFX password sentinel.</summary>
        private const string PfxPassword = "BFSEC05_SENTINEL_PFXPASS_7F94";

        /// <summary>Cloudflare API key sentinel.</summary>
        private const string CloudFlareApiKey = "BFSEC05_SENTINEL_CFKEY_7F95";

        /// <summary>ACME account sentinel.</summary>
        private const string AcmeAccount = "BFSEC05_SENTINEL_ACMEACCT_7F96";

        /// <summary>RabbitMQ username sentinel.</summary>
        private const string RabbitMqUsername = "BFSEC05_SENTINEL_RMQUSER_7F97";

        /// <summary><see cref="RabbitMqRuntimeOptions"/> redacts <c>Password</c> and keeps broker diagnostics.</summary>
        [Fact]
        public void RabbitMqRuntimeOptions_redacts_password()
        {
            var options = CreateRabbitMq(RabbitMqPassword);

            var text = options.ToString();

            AssertNoSentinel(text);
            Assert.Contains("Password = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("Username = nntparticles", text, StringComparison.Ordinal);
            Assert.Contains("Port = 5671", text, StringComparison.Ordinal);
            Assert.Contains("VirtualHost = /articles", text, StringComparison.Ordinal);
            Assert.Contains("EnableSsl = True", text, StringComparison.Ordinal);
            Assert.StartsWith("RabbitMqRuntimeOptions { ", text, StringComparison.Ordinal);
        }

        /// <summary>A null password renders as the generated record would (empty), not as a value.</summary>
        [Fact]
        public void RabbitMqRuntimeOptions_null_password_renders_empty()
        {
            var text = (CreateRabbitMq(RabbitMqPassword) with { Password = null }).ToString();

            Assert.Contains("Password = , VirtualHost", text, StringComparison.Ordinal);
            Assert.DoesNotContain(SecretRedaction.Marker, text, StringComparison.Ordinal);
        }

        /// <summary>
        /// Equality, hashing, and <c>with</c> still use the real <c>Password</c>. The copy shares the <c>Hosts</c> list,
        /// which record equality compares by reference.
        /// </summary>
        [Fact]
        public void RabbitMqRuntimeOptions_equality_and_with_are_unchanged()
        {
            var left = CreateRabbitMq(RabbitMqPassword);
            var right = left with { };
            var changed = left with { Password = "BFSEC05_SENTINEL_OTHER_7F98" };

            Assert.Equal(left, right);
            Assert.Equal(left.GetHashCode(), right.GetHashCode());
            Assert.NotEqual(left, changed);
            Assert.Equal("BFSEC05_SENTINEL_OTHER_7F98", changed.Password);
            Assert.Equal(left.Hosts, changed.Hosts);
            Assert.Equal(left.ToString(), changed.ToString());
            AssertNoSentinel(changed.ToString());
        }

        /// <summary>
        /// <see cref="NntpSharedConfiguration"/> redacts the five values its contract says never to log, and keeps the rest.
        /// </summary>
        [Fact]
        public void NntpSharedConfiguration_redacts_all_credential_members()
        {
            var configuration = CreateShared();

            var text = configuration.ToString();

            AssertNoSentinel(text);
            Assert.Contains("AcmeAccount = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("AcmeCertificatePassword = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("CloudFlareApiKey = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("RabbitMqPassword = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("RabbitMqUsername = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("SiteName = news.example", text, StringComparison.Ordinal);
            Assert.Contains("DnsSuffix = usenet.example", text, StringComparison.Ordinal);
            Assert.Contains("MaxArticleBytes = 1048576", text, StringComparison.Ordinal);
            Assert.Contains("CloudFlareZoneId = zone-1", text, StringComparison.Ordinal);
            Assert.StartsWith("NntpSharedConfiguration { ", text, StringComparison.Ordinal);
        }

        /// <summary>Record-struct equality, hashing, and <c>with</c> still use every real value.</summary>
        [Fact]
        public void NntpSharedConfiguration_equality_and_with_are_unchanged()
        {
            var left = CreateShared();
            var right = CreateShared();
            var changed = left with { CloudFlareApiKey = "BFSEC05_SENTINEL_OTHER_7F98" };

            Assert.Equal(left, right);
            Assert.Equal(left.GetHashCode(), right.GetHashCode());
            Assert.NotEqual(left, changed);
            Assert.Equal("BFSEC05_SENTINEL_OTHER_7F98", changed.CloudFlareApiKey);
            Assert.Equal(left.RabbitMqPassword, changed.RabbitMqPassword);
            AssertNoSentinel(changed.ToString());
        }

        /// <summary><see cref="NntpSharedConfigurationCandidate"/> redacts the same members, including when they are null.</summary>
        [Fact]
        public void NntpSharedConfigurationCandidate_redacts_all_credential_members()
        {
            var candidate = new NntpSharedConfigurationCandidate(
                1048576,
                "news.example",
                null,
                "https://acme.example/directory",
                14,
                "zone-1",
                "usenet.example",
                AcmeAccount,
                PfxPassword,
                CloudFlareApiKey,
                RabbitMqPassword,
                RabbitMqUsername,
                XTraceKey: TestSharedCryptoKeys.XTraceKey,
                AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey);

            var text = candidate.ToString();
            var nulls = (candidate with { RabbitMqPassword = null, CloudFlareApiKey = null }).ToString();

            AssertNoSentinel(text);
            AssertNoSentinel(nulls);
            Assert.Contains("AcmeCertificatePassword = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("RabbitMqPassword = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("RabbitMqPassword = , RabbitMqUsername = [REDACTED]", nulls, StringComparison.Ordinal);
            Assert.Contains("SiteName = news.example", text, StringComparison.Ordinal);
            Assert.Equal(candidate, candidate with { });
            Assert.NotEqual(candidate, candidate with { RabbitMqPassword = "BFSEC05_SENTINEL_OTHER_7F98" });
        }

        /// <summary>
        /// The certificate manager's private credential record redacts the PFX password; its nested material prints no key bytes.
        /// </summary>
        [Fact]
        public void CertificateManager_published_credential_redacts_password()
        {
            var type = typeof(CertificateManager).GetNestedType("PublishedCredential", BindingFlags.NonPublic);
            Assert.NotNull(type);
            var material = new CertificateMaterial(
                Encoding.ASCII.GetBytes("BFSEC05_SENTINEL_PFXBYTES_7F99"),
                ["bf01.usenet.example"],
                DateTimeOffset.UnixEpoch,
                DateTimeOffset.UnixEpoch.AddDays(90));

            var credential = Activator.CreateInstance(type, material, PfxPassword)!;
            var twin = Activator.CreateInstance(type, material, PfxPassword)!;
            var text = credential.ToString()!;

            AssertNoSentinel(text);
            Assert.Contains("Password = [REDACTED]", text, StringComparison.Ordinal);
            Assert.Contains("Material = CertificateMaterial {", text, StringComparison.Ordinal);
            Assert.Equal(credential, twin);
            Assert.Equal(credential.GetHashCode(), twin.GetHashCode());
        }

        /// <summary>
        /// <see cref="AcmeAccountState"/> keeps its generated <c>ToString</c>: the account private key is a byte array, which
        /// a record prints by type name only. Fails if the key ever becomes text.
        /// </summary>
        [Fact]
        public void AcmeAccountState_generated_ToString_does_not_print_private_key_bytes()
        {
            var state = new AcmeAccountState(
                "https://acme.example/acct/1",
                "https://acme.example/directory",
                Encoding.ASCII.GetBytes("BFSEC05_SENTINEL_ACMEKEY_7F9A"));

            var text = state.ToString();

            AssertNoSentinel(text);
            Assert.Contains("PrivateKeyDer = System.Byte[]", text, StringComparison.Ordinal);
            Assert.Contains("AccountUri = https://acme.example/acct/1", text, StringComparison.Ordinal);
        }

        /// <summary>
        /// Every Common record or record struct with a secret-named string member overrides the generated <c>PrintMembers</c>.
        /// </summary>
        [Fact]
        public void Every_secret_bearing_common_record_overrides_PrintMembers()
        {
            static bool IsGenerated(Type type) =>
                type.GetMethod("PrintMembers", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly, [typeof(StringBuilder)])!
                    .GetCustomAttribute<CompilerGeneratedAttribute>() is not null;

            Assert.True(IsGenerated(typeof(CertificateMaterial)));
            Assert.False(IsGenerated(typeof(RabbitMqRuntimeOptions)));
            Assert.False(IsGenerated(typeof(NntpSharedConfiguration)));
            Assert.False(IsGenerated(typeof(NntpSharedConfigurationCandidate)));
            Assert.False(IsGenerated(typeof(CertificateManager).GetNestedType("PublishedCredential", BindingFlags.NonPublic)!));

            var unsafeRecords = FindRecordsWithGeneratedSecretPrinting(typeof(SecretRedaction).Assembly);

            Assert.Empty(unsafeRecords);
        }

        /// <summary>
        /// Lists record types in <paramref name="assembly"/> that have a secret-named string member and a compiler-generated
        /// <c>PrintMembers</c>.
        /// </summary>
        /// <param name="assembly">Assembly to scan.</param>
        /// <returns>Full names of unsafe record types.</returns>
        internal static List<string> FindRecordsWithGeneratedSecretPrinting(Assembly assembly)
        {
            var unsafeRecords = new List<string>();
            foreach (var type in assembly.GetTypes())
            {
                var printMembers = type.GetMethod(
                    "PrintMembers",
                    BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.DeclaredOnly,
                    [typeof(StringBuilder)]);
                if (printMembers is null || printMembers.GetCustomAttribute<CompilerGeneratedAttribute>() is null)
                {
                    continue;
                }

                var hasSecret = type
                    .GetProperties(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
                    .Any(static property => property.PropertyType == typeof(string) && SecretName().IsMatch(property.Name));
                if (hasSecret)
                {
                    unsafeRecords.Add(type.FullName!);
                }
            }

            return unsafeRecords;
        }

        /// <summary>Member names treated as secret.</summary>
        /// <returns>Case-insensitive pattern.</returns>
        [GeneratedRegex("Password|ApiKey|ConnectionString|Secret|Token|PrivateKey|Passphrase", RegexOptions.IgnoreCase)]
        private static partial Regex SecretName();

        /// <summary>Asserts that no sentinel value appears in <paramref name="text"/>.</summary>
        /// <param name="text">Rendered record text.</param>
        private static void AssertNoSentinel(string text) =>
            Assert.DoesNotContain(SentinelPrefix, text, StringComparison.Ordinal);

        /// <summary>Creates RabbitMQ runtime options with fixed non-secret values.</summary>
        /// <param name="password">Password to carry.</param>
        /// <returns>Runtime options.</returns>
        private static RabbitMqRuntimeOptions CreateRabbitMq(string? password) =>
            new RabbitMqOptions
            {
                Hosts = ["rmq1.example", "rmq2.example"],
                Port = 5671,
                Username = "nntparticles",
                Password = password!,
                VirtualHost = "/articles",
                EnableSsl = true,
            }.ToRuntimeOptions();

        /// <summary>Creates a shared configuration whose credential members are distinct sentinels.</summary>
        /// <returns>Shared configuration.</returns>
        private static NntpSharedConfiguration CreateShared() =>
            new(
                1048576,
                "news.example",
                "https://prometheus.example",
                "https://acme.example/directory",
                14,
                "zone-1",
                "usenet.example",
                AcmeAccount,
                PfxPassword,
                CloudFlareApiKey,
                RabbitMqPassword,
                RabbitMqUsername,
                XTraceKey: TestSharedCryptoKeys.XTraceKey,
                AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey);
    }
}
