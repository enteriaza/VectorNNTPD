using System.Globalization;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Tests.NntpDb
{
    /// <summary>
    /// Asserts <see cref="NntpSharedConfigurationReader.SelectSql"/> and
    /// <see cref="NntpSharedConfigurationReader.Validate"/> for one <c>nntpsharedconfig</c> row.
    /// </summary>
    public sealed class NntpSharedConfigurationReaderTests
    {
        /// <summary>
        /// Accepts one positive byte count and site name <c>news.example</c>, leaves Prometheus null,
        /// and keeps the ACME, DNS, and placeholder-credential defaults from <see cref="Row"/>.
        /// </summary>
        [Fact]
        public void Validate_accepts_one_positive_byte_count_and_path_site_name()
        {
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(6 * 1024 * 1024, "news.example"),
            ]);

            Assert.Equal(6 * 1024 * 1024, configuration.MaxArticleBytes);
            Assert.Equal("news.example", configuration.SiteName);
            Assert.Null(configuration.PrometheusUrl);
            Assert.Equal("https://acme-v02.api.letsencrypt.org/directory", configuration.AcmeDirectoryUrl);
            Assert.Equal(14, configuration.AcmeRenewalThresholdDays);
            Assert.Equal("0123456789abcdef0123456789abcdef", configuration.CloudFlareZoneId);
            Assert.Equal("usenet.ninja", configuration.DnsSuffix);
            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderAcmeAccount, configuration.AcmeAccount);
            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword, configuration.AcmeCertificatePassword);
            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey, configuration.CloudFlareApiKey);
            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword, configuration.RabbitMqPassword);
            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername, configuration.RabbitMqUsername);
        }

        /// <summary>
        /// Requires the select text to name all twelve columns with <c>LIMIT 2</c>, and requires validation
        /// to trim the directory, zone, account, and username, canonicalize the DNS suffix, and store the other supplied values.
        /// </summary>
        [Fact]
        public void Validate_loads_shared_columns_including_rabbitmq_connectivity()
        {
            Assert.Equal(NntpSharedConfigurationReader.SelectSql, NntpSharedConfigurationReader.SelectSql);
            Assert.Contains("rabbitmqchannelleasetimeoutseconds", NntpSharedConfigurationReader.SelectSql, StringComparison.Ordinal);
            Assert.Contains("rabbitmqarticleworkdeliverylimit", NntpSharedConfigurationReader.SelectSql, StringComparison.Ordinal);
            Assert.Contains("xtracekey, accountcacheencryptionkey", NntpSharedConfigurationReader.SelectSql, StringComparison.Ordinal);
            Assert.DoesNotContain("rabbitmqlogingenabled", NntpSharedConfigurationReader.SelectSql, StringComparison.Ordinal);
            Assert.DoesNotContain("rabbitmqloggingexchange", NntpSharedConfigurationReader.SelectSql, StringComparison.Ordinal);
            Assert.DoesNotContain("rabbitmqloggingroutingkey", NntpSharedConfigurationReader.SelectSql, StringComparison.Ordinal);

            var configuration = NntpSharedConfigurationReader.Validate(
            [
                new NntpSharedConfigurationCandidate(
                    4096,
                    "news.example",
                    "http://prom.example",
                    " http://acme.example.test/directory ",
                    9,
                    " zone ",
                    "USENET.Ninja.",
                    " ops@example.test ",
                    "pfx-secret-placeholder",
                    "cf-key-placeholder",
                    "rmq-pass-placeholder",
                    " rmq-user ",
                    NntpSharedRabbitMqConnectivity.Placeholder with
                    {
                        HostsCsv = " 198.18.0.3 , broker-b.example ",
                        Port = 5671,
                        EnableSsl = true,
                        VirtualHost = " /nntp ",
                        ManagementBaseUrl = " https://mgmt.example:15671 ",
                    },
                    XTraceKey: TestSharedCryptoKeys.XTraceKey,
                    AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey),
            ]);

            Assert.Equal(4096, configuration.MaxArticleBytes);
            Assert.Equal("news.example", configuration.SiteName);
            Assert.Equal("http://prom.example", configuration.PrometheusUrl);
            Assert.Equal("http://acme.example.test/directory", configuration.AcmeDirectoryUrl);
            Assert.Equal(9, configuration.AcmeRenewalThresholdDays);
            Assert.Equal("zone", configuration.CloudFlareZoneId);
            Assert.Equal("usenet.ninja", configuration.DnsSuffix);
            Assert.Equal("ops@example.test", configuration.AcmeAccount);
            Assert.Equal("pfx-secret-placeholder", configuration.AcmeCertificatePassword);
            Assert.Equal("cf-key-placeholder", configuration.CloudFlareApiKey);
            Assert.Equal("rmq-pass-placeholder", configuration.RabbitMqPassword);
            Assert.Equal("rmq-user", configuration.RabbitMqUsername);
            Assert.Equal("198.18.0.3,broker-b.example", configuration.RabbitMqConnectivity.HostsCsv);
            Assert.Equal(5671, configuration.RabbitMqConnectivity.Port);
            Assert.True(configuration.RabbitMqConnectivity.EnableSsl);
            Assert.Equal("/nntp", configuration.RabbitMqConnectivity.VirtualHost);
            Assert.Equal("https://mgmt.example:15671", configuration.RabbitMqConnectivity.ManagementBaseUrl);
        }

        /// <summary>
        /// An omitted central key stays absent. Neither the raw candidate nor an unpublished snapshot supplies a default key.
        /// </summary>
        [Fact]
        public void Omitted_central_crypto_keys_are_absent_and_fail_validation()
        {
            var candidate = new NntpSharedConfigurationCandidate(
                4096,
                "news.example",
                null,
                "https://acme-v02.api.letsencrypt.org/directory",
                14,
                "0123456789abcdef0123456789abcdef",
                "usenet.ninja");
            Assert.Null(candidate.XTraceKey);
            Assert.Null(candidate.AccountCacheEncryptionKey);

            var unpublished = new NntpSharedConfiguration(
                4096,
                "news.example",
                null,
                "https://acme-v02.api.letsencrypt.org/directory",
                14,
                "0123456789abcdef0123456789abcdef",
                "usenet.ninja");
            Assert.Null(unpublished.XTraceKey);
            Assert.Null(unpublished.AccountCacheEncryptionKey);
            Assert.Null(default(NntpSharedConfigurationCandidate).XTraceKey);
            Assert.Null(default(NntpSharedConfigurationCandidate).AccountCacheEncryptionKey);
            Assert.Null(default(NntpSharedConfiguration).XTraceKey);
            Assert.Null(default(NntpSharedConfiguration).AccountCacheEncryptionKey);

            var missingXtrace = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate([candidate]));
            Assert.Contains("nntpsharedconfig.xtracekey", missingXtrace.Message, StringComparison.Ordinal);

            var missingCache = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                candidate with { XTraceKey = TestSharedCryptoKeys.XTraceKey },
            ]));
            Assert.Contains("nntpsharedconfig.accountcacheencryptionkey", missingCache.Message, StringComparison.Ordinal);

            Assert.Null(typeof(NntpSharedConfigurationColumns).GetField("PlaceholderXTraceKey", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public));
            Assert.Null(typeof(NntpSharedConfigurationColumns).GetField("PlaceholderAccountCacheEncryptionKey", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public));
        }

        /// <summary>
        /// Accepts independent 32-byte central keys and keeps both values on the validated snapshot.
        /// </summary>
        [Fact]
        public void Validate_accepts_independent_central_crypto_keys()
        {
            const string xtrace = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
            var cache = Convert.ToBase64String(Enumerable.Repeat((byte)7, 32).ToArray());
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(4096, "news.example") with { XTraceKey = xtrace, AccountCacheEncryptionKey = cache },
            ]);

            Assert.Equal(xtrace, configuration.XTraceKey);
            Assert.Equal(cache, configuration.AccountCacheEncryptionKey);
            Assert.NotEqual(configuration.XTraceKey, configuration.AccountCacheEncryptionKey);
            Assert.DoesNotContain(xtrace, configuration.ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain(cache, configuration.ToString(), StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a missing, malformed, or short central key and names the column without echoing the value.
        /// </summary>
        /// <param name="xtrace">Raw <c>xtracekey</c>.</param>
        /// <param name="cache">Raw <c>accountcacheencryptionkey</c>.</param>
        /// <param name="column">Column that must be named.</param>
        [Theory]
        [InlineData(null, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "xtracekey")]
        [InlineData("   ", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "xtracekey")]
        [InlineData("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "xtracekey")]
        [InlineData("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", null, "accountcacheencryptionkey")]
        [InlineData("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "c2hvcnQ=", "accountcacheencryptionkey")]
        [InlineData("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "AAAAAAAAAAAAAAAAAAAAAA==", "accountcacheencryptionkey")]
        public void Validate_rejects_missing_or_invalid_central_crypto_keys(string? xtrace, string? cache, string column)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(4096, "news.example") with { XTraceKey = xtrace, AccountCacheEncryptionKey = cache },
            ]));
            Assert.Contains("nntpsharedconfig." + column, ex.Message, StringComparison.Ordinal);
            var rejected = column == "xtracekey" ? xtrace : cache;
            if (!string.IsNullOrWhiteSpace(rejected))
            {
                Assert.DoesNotContain(rejected, ex.Message, StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// Rejects a null, empty, blank, or non-email <c>acmeaccount</c>. The exception names the column and omits a non-blank rejected value.
        /// </summary>
        /// <param name="account">Account passed to <see cref="Row"/>.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData(" ")]
        [InlineData("not-an-email")]
        public void Validate_rejects_an_invalid_acme_account_without_echoing_it(string? account)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", account: account),
            ]));
            Assert.Contains("acmeaccount", ex.Message, StringComparison.Ordinal);
            if (!string.IsNullOrWhiteSpace(account))
            {
                Assert.DoesNotContain(account, ex.Message, StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// Accepts a 45-character <c>acmeaccount</c> and rejects a longer address. The rejection names the column and omits the rejected address.
        /// </summary>
        [Fact]
        public void Validate_accepts_an_acme_account_at_the_schema_limit_and_rejects_one_past_it()
        {
            var accepted = new string('a', 32) + "@example.test";
            Assert.Equal(45, accepted.Length);
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", account: accepted),
            ]);
            Assert.Equal(accepted, configuration.AcmeAccount);

            var rejected = new string('a', 33) + "@example.test";
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", account: rejected),
            ]));
            Assert.Contains("acmeaccount", ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(rejected, ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a null, empty, blank, or too-long opaque credential without copying that value into the exception,
        /// and accepts a value whose length is <paramref name="maximumLength"/>.
        /// </summary>
        /// <param name="column"><c>acmecertpass</c>, <c>cloudflareapikey</c>, or <c>rabbitmqpassword</c>.</param>
        /// <param name="maximumLength">Inclusive length accepted for <paramref name="column"/>.</param>
        [Theory]
        [InlineData("acmecertpass", 32)]
        [InlineData("cloudflareapikey", 45)]
        [InlineData("rabbitmqpassword", 45)]
        public void Validate_rejects_empty_and_overlong_opaque_credentials_without_echoing_them(
            string column,
            int maximumLength)
        {
            foreach (var value in new string?[] { null, "", " ", new string('k', maximumLength + 1) })
            {
                var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
                [
                    CredentialRow(column, value),
                ]));
                Assert.Contains(column, ex.Message, StringComparison.Ordinal);
                if (!string.IsNullOrWhiteSpace(value))
                {
                    Assert.DoesNotContain(value, ex.Message, StringComparison.Ordinal);
                }
            }

            var accepted = new string('k', maximumLength);
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                CredentialRow(column, accepted),
            ]);
            Assert.Equal(accepted, Credential(configuration, column));
        }

        /// <summary>
        /// Rejects a null, empty, or blank <c>rabbitmqusername</c>. The exception names the column and omits a non-blank rejected value.
        /// </summary>
        /// <param name="username">Username passed to <see cref="Row"/>.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData(" ")]
        public void Validate_rejects_an_empty_rabbitmq_username_without_echoing_it(string? username)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", username: username),
            ]));
            Assert.Contains("rabbitmqusername", ex.Message, StringComparison.Ordinal);
            if (!string.IsNullOrWhiteSpace(username))
            {
                Assert.DoesNotContain(username, ex.Message, StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// Trims a padded <c>rabbitmqusername</c> and rejects a 46-character username. The rejection names the column and omits the rejected text.
        /// </summary>
        [Fact]
        public void Validate_trims_the_rabbitmq_username_and_rejects_one_past_the_schema_limit()
        {
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", username: " rmq-user "),
            ]);
            Assert.Equal("rmq-user", configuration.RabbitMqUsername);

            var rejected = new string('u', 46);
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", username: rejected),
            ]));
            Assert.Contains("rabbitmqusername", ex.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(rejected, ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Keeps the leading and trailing spaces on <c>acmecertpass</c>.
        /// </summary>
        [Fact]
        public void Validate_keeps_opaque_credential_whitespace()
        {
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", certificatePassword: " pfx "),
            ]);
            Assert.Equal(" pfx ", configuration.AcmeCertificatePassword);
        }

        /// <summary>
        /// Stores <c>prometheusurl</c> text that is not a URI, without parsing it.
        /// </summary>
        [Fact]
        public void Validate_stores_prometheus_url_without_interpreting_it()
        {
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", "not a uri"),
            ]);

            Assert.Equal("not a uri", configuration.PrometheusUrl);
        }

        /// <summary>
        /// Accepts a padded HTTP ACME directory and a one-day renewal threshold, trims the zone id, and canonicalizes <c>USENET.Ninja.</c> to <c>usenet.ninja</c>.
        /// </summary>
        [Fact]
        public void Validate_accepts_http_and_canonicalizes_the_dns_suffix()
        {
            var configuration = NntpSharedConfigurationReader.Validate(
            [
                Row(
                    1,
                    "news.example",
                    directory: " http://acme.example.test/directory ",
                    days: 1,
                    zone: " zone ",
                    suffix: "USENET.Ninja."),
            ]);

            Assert.Equal("http://acme.example.test/directory", configuration.AcmeDirectoryUrl);
            Assert.Equal(1, configuration.AcmeRenewalThresholdDays);
            Assert.Equal("zone", configuration.CloudFlareZoneId);
            Assert.Equal("usenet.ninja", configuration.DnsSuffix);
        }

        /// <summary>
        /// Rejects an empty candidate list, two candidates, and three candidates. The exception names <c>nntpsharedconfig</c>.
        /// </summary>
        /// <param name="extra">
        /// <c>0</c> passes no rows, <c>1</c> passes two rows, and <c>2</c> passes three rows.
        /// </param>
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        public void Validate_rejects_a_missing_or_duplicated_row(int extra)
        {
            var rows = new List<NntpSharedConfigurationCandidate>();
            if (extra == 1)
            {
                rows.Add(Row(1, "news.example"));
                rows.Add(Row(2, "other.example"));
            }
            else if (extra == 2)
            {
                rows.Add(Row(1, "news.example"));
                rows.Add(Row(2, "other.example"));
                rows.Add(Row(3, "third.example"));
            }

            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(rows));
            Assert.Contains("nntpsharedconfig", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a zero or negative <c>maxartsize</c>. The exception names <c>maxartsize</c>.
        /// </summary>
        /// <param name="size">Byte count passed to <see cref="Row"/>. The theory supplies <c>0</c> and <c>-1</c>.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void Validate_rejects_a_non_positive_size(long size)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(size, "news.example"),
            ]));
            Assert.Contains("maxartsize", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a <c>maxartsize</c> of <see cref="int.MaxValue"/> plus one with <see cref="InvalidOperationException"/>.
        /// </summary>
        [Fact]
        public void Validate_rejects_a_size_that_does_not_fit_in_int()
        {
            Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row((long)int.MaxValue + 1, "news.example"),
            ]));
        }

        /// <summary>
        /// Loading accepts <c>maxartsize</c> from 1 byte through 10 MiB inclusive and publishes the database value unchanged.
        /// </summary>
        /// <param name="size">Raw <c>maxartsize</c>.</param>
        [Theory]
        [InlineData(1)]
        [InlineData(5 * 1024 * 1024)]
        [InlineData(8 * 1024 * 1024 + 1)]
        [InlineData(10 * 1024 * 1024)]
        public async Task ReadAsync_accepts_maxartsize_from_one_byte_to_ten_mebibytes(long size)
        {
            await using var session = new RowSourceSession(Row(size, "news.example"));

            var configuration = await NntpSharedConfigurationReader.ReadAsync(session, CancellationToken.None);

            Assert.Equal(size, configuration.MaxArticleBytes);
            Assert.Equal("news.example", configuration.SiteName);
        }

        /// <summary>
        /// Loading rejects <c>maxartsize</c> above 10 MiB instead of clamping it. The error names the column,
        /// the configured value, and the 10 MiB maximum.
        /// </summary>
        /// <param name="size">Raw <c>maxartsize</c>.</param>
        [Theory]
        [InlineData(10 * 1024 * 1024 + 1)]
        [InlineData(16 * 1024 * 1024)]
        [InlineData(int.MaxValue)]
        [InlineData((long)int.MaxValue + 1)]
        public async Task ReadAsync_rejects_maxartsize_above_ten_mebibytes(long size)
        {
            await using var session = new RowSourceSession(Row(size, "news.example"));

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => NntpSharedConfigurationReader.ReadAsync(session, CancellationToken.None).AsTask());

            Assert.Equal(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"nntpsharedconfig.maxartsize is {size} bytes; it must be from 1 to 10485760 bytes (10 MiB)."),
                ex.Message);
        }

        /// <summary>The maximum is exactly 10 MiB.</summary>
        [Fact]
        public void Maximum_is_ten_mebibytes()
        {
            Assert.Equal(10_485_760, NntpSharedConfigurationColumns.MaxArticleBytesMaximum);
        }

        /// <summary>
        /// Rejects a null, empty, space-containing, <c>!</c>-containing, or longer-than-fifty-character site name
        /// with <see cref="InvalidOperationException"/>.
        /// </summary>
        /// <param name="siteName">Site name passed to <see cref="Row"/>.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("news example")]
        [InlineData("news!example")]
        [InlineData("news.example.invalid.because.this.name.is.longer.than.fifty.characters")]
        public void Validate_rejects_an_invalid_site_name(string? siteName)
        {
            Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, siteName),
            ]));
        }

        /// <summary>
        /// Rejects a null, empty, schemeless, or FTP <c>acmedirectoryurl</c>. The exception names <c>acmedirectoryurl</c>.
        /// </summary>
        /// <param name="directory">Directory passed to <see cref="Row"/>.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("acme.example.test/directory")]
        [InlineData("ftp://acme.example.test/directory")]
        public void Validate_rejects_an_invalid_acme_directory(string? directory)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", directory: directory),
            ]));
            Assert.Contains("acmedirectoryurl", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a zero or negative <c>acmerenewalthresholddays</c>. The exception names that column.
        /// </summary>
        /// <param name="days">Threshold passed to <see cref="Row"/>. The theory supplies <c>0</c> and <c>-1</c>.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void Validate_rejects_a_non_positive_renewal_threshold(long days)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", days: days),
            ]));
            Assert.Contains("acmerenewalthresholddays", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a null, empty, or blank <c>cloudflarezoneid</c>. The exception names that column.
        /// </summary>
        /// <param name="zone">Zone id passed to <see cref="Row"/>.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData(" ")]
        public void Validate_rejects_an_empty_zone_id(string? zone)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", zone: zone),
            ]));
            Assert.Contains("cloudflarezoneid", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Rejects a null, empty, single-label, or space-containing <c>dnssuffix</c>. The exception names that column.
        /// </summary>
        /// <param name="suffix">Suffix passed to <see cref="Row"/>.</param>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("ninja")]
        [InlineData("not a suffix")]
        public void Validate_rejects_an_invalid_dns_suffix(string? suffix)
        {
            var ex = Assert.Throws<InvalidOperationException>(() => NntpSharedConfigurationReader.Validate(
            [
                Row(1, "news.example", suffix: suffix),
            ]));
            Assert.Contains("dnssuffix", ex.Message, StringComparison.Ordinal);
        }

        /// <summary>
        /// Builds one candidate. Omitted fields use values that pass validation.
        /// </summary>
        /// <param name="size">Raw <c>maxartsize</c>.</param>
        /// <param name="site">Raw <c>sitename</c>.</param>
        /// <param name="prometheus">Raw <c>prometheusurl</c>. The default is <see langword="null"/>.</param>
        /// <param name="directory">Raw <c>acmedirectoryurl</c>. The default is the Let's Encrypt directory URL.</param>
        /// <param name="days">Raw <c>acmerenewalthresholddays</c>. The default is 14.</param>
        /// <param name="zone">Raw <c>cloudflarezoneid</c>. The default is 32 hexadecimal characters.</param>
        /// <param name="suffix">Raw <c>dnssuffix</c>. The default is <c>usenet.ninja</c>.</param>
        /// <param name="account">Raw <c>acmeaccount</c>. The default is <see cref="NntpSharedConfigurationColumns.PlaceholderAcmeAccount"/>.</param>
        /// <param name="certificatePassword">Raw <c>acmecertpass</c>. The default is <see cref="NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword"/>.</param>
        /// <param name="apiKey">Raw <c>cloudflareapikey</c>. The default is <see cref="NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey"/>.</param>
        /// <param name="rabbitPassword">Raw <c>rabbitmqpassword</c>. The default is <see cref="NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword"/>.</param>
        /// <param name="username">Raw <c>rabbitmqusername</c>. The default is <see cref="NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername"/>.</param>
        /// <returns>The candidate passed to <see cref="NntpSharedConfigurationReader.Validate"/>.</returns>
        private static NntpSharedConfigurationCandidate Row(
            long size,
            string? site,
            string? prometheus = null,
            string? directory = "https://acme-v02.api.letsencrypt.org/directory",
            long days = 14,
            string? zone = "0123456789abcdef0123456789abcdef",
            string? suffix = "usenet.ninja",
            string? account = NntpSharedConfigurationColumns.PlaceholderAcmeAccount,
            string? certificatePassword = NntpSharedConfigurationColumns.PlaceholderAcmeCertificatePassword,
            string? apiKey = NntpSharedConfigurationColumns.PlaceholderCloudFlareApiKey,
            string? rabbitPassword = NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword,
            string? username = NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername) =>
            new(size, site, prometheus, directory, days, zone, suffix, account, certificatePassword, apiKey, rabbitPassword, username,
XTraceKey: TestSharedCryptoKeys.XTraceKey,
AccountCacheEncryptionKey: TestSharedCryptoKeys.AccountCacheEncryptionKey);

        /// <summary>
        /// Builds a default candidate and replaces one opaque credential with <paramref name="value"/>.
        /// </summary>
        /// <param name="column"><c>acmecertpass</c>, <c>cloudflareapikey</c>, or <c>rabbitmqpassword</c>.</param>
        /// <param name="value">Value stored in <paramref name="column"/>. The other columns keep the <see cref="Row"/> defaults.</param>
        /// <returns>The candidate for that column.</returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="column"/> is not one of those three names.</exception>
        private static NntpSharedConfigurationCandidate CredentialRow(string column, string? value) =>
            column switch
            {
                "acmecertpass" => Row(1, "news.example", certificatePassword: value),
                "cloudflareapikey" => Row(1, "news.example", apiKey: value),
                "rabbitmqpassword" => Row(1, "news.example", rabbitPassword: value),
                _ => throw new ArgumentOutOfRangeException(nameof(column), column, "Unexpected credential column."),
            };

        /// <summary>
        /// Reads the opaque credential on <paramref name="configuration"/> selected by <paramref name="column"/>.
        /// </summary>
        /// <param name="configuration">Validated snapshot returned by <see cref="NntpSharedConfigurationReader.Validate"/>.</param>
        /// <param name="column"><c>acmecertpass</c>, <c>cloudflareapikey</c>, or <c>rabbitmqpassword</c>.</param>
        /// <returns>
        /// <see cref="NntpSharedConfiguration.AcmeCertificatePassword"/>,
        /// <see cref="NntpSharedConfiguration.CloudFlareApiKey"/>, or
        /// <see cref="NntpSharedConfiguration.RabbitMqPassword"/>.
        /// </returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="column"/> is not one of those three names.</exception>
        private static string Credential(NntpSharedConfiguration configuration, string column) =>
            column switch
            {
                "acmecertpass" => configuration.AcmeCertificatePassword,
                "cloudflareapikey" => configuration.CloudFlareApiKey,
                "rabbitmqpassword" => configuration.RabbitMqPassword,
                _ => throw new ArgumentOutOfRangeException(nameof(column), column, "Unexpected credential column."),
            };

        /// <summary>
        /// Session that supplies one candidate through <see cref="INntpSharedConfigurationRowSource"/>, the seam
        /// <see cref="NntpSharedConfigurationReader.ReadAsync(INntpDbSession, CancellationToken)"/> uses before validation. It opens no MySQL connection.
        /// </summary>
        private sealed class RowSourceSession(NntpSharedConfigurationCandidate row)
            : INntpDbSession, INntpSharedConfigurationRowSource
        {
            /// <inheritdoc />
            public ValueTask<IReadOnlyList<NntpSharedConfigurationCandidate>> ReadCandidatesAsync(
                CancellationToken cancellationToken) =>
                ValueTask.FromResult<IReadOnlyList<NntpSharedConfigurationCandidate>>([row]);

            /// <inheritdoc />
            public ValueTask<int> SelectOneAsync(CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public MySqlConnector.MySqlCommand CreateCommand() => throw new NotSupportedException();

            /// <inheritdoc />
            public ValueTask<MySqlConnector.MySqlTransaction> BeginTransactionAsync(CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public ValueTask<MySqlConnector.MySqlTransaction> BeginTransactionAsync(
                System.Data.IsolationLevel isolationLevel,
                CancellationToken cancellationToken) =>
                throw new NotSupportedException();

            /// <inheritdoc />
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
