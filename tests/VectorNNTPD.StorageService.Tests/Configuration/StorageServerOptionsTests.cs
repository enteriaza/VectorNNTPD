using System.Net;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>
    /// Validates <see cref="StorageServerOptions"/> identity, ports, FQDN generation, and cache-request worker bounds.
    /// </summary>
    public sealed class StorageServerOptionsFqdnTests
    {
        /// <summary>
        /// Rejects a missing <c>ServerId</c> (null is not treated as zero).
        /// </summary>
        [Fact]
        public void ServerId_is_required()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.ServerId = null;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static f => f.Contains("ServerId", StringComparison.Ordinal));
        }

        /// <summary>
        /// Rejects <c>ServerId</c> values outside 1–255.
        /// </summary>
        /// <param name="serverId">Out-of-range server identifier.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        [InlineData(256)]
        public void ServerId_out_of_range_fails(int serverId)
        {
            var options = StorageServerTestOptions.CreateValid();
            options.ServerId = serverId;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
        }

        /// <summary>
        /// Runtime factory substitutes wildcard bind tokens when <c>BindAddress</c> is omitted.
        /// </summary>
        [Fact]
        public void BindAddress_defaults_to_wildcard_when_omitted()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.BindAddress = null;
            var runtime = StorageServerRuntimeOptionsFactory.Create(options);
            Assert.Equal(["*"], runtime.BindAddressTokens);
        }

        /// <summary>
        /// Rejects <c>BindPort</c> outside 0–65535.
        /// </summary>
        /// <param name="port">Invalid cleartext bind port.</param>
        [Theory]
        [InlineData(-1)]
        [InlineData(65536)]
        public void BindPort_out_of_range_fails(int port)
        {
            var options = StorageServerTestOptions.CreateValid();
            options.BindPort = port;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static f => f.Contains("BindPort", StringComparison.Ordinal));
        }

        /// <summary>
        /// Requires <c>BindPortTls</c> in 1–65535 (TLS-only listener).
        /// </summary>
        /// <param name="port">Missing or out-of-range TLS port.</param>
        [Theory]
        [InlineData(null)]
        [InlineData(0)]
        [InlineData(-1)]
        [InlineData(65536)]
        public void BindPortTls_must_be_1_to_65535(int? port)
        {
            var options = StorageServerTestOptions.CreateValid();
            options.BindPortTls = port;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static f => f.Contains("BindPortTls", StringComparison.Ordinal));
        }

        /// <summary>
        /// DnsSuffix and Fqdn stay empty until nntpsharedconfig projection fills them.
        /// </summary>
        [Fact]
        public void DnsSuffix_is_empty_until_nntpsharedconfig_publishes_it()
        {
            var options = new StorageServerOptions { ServerId = 1 };
            Assert.Equal(string.Empty, options.DnsSuffix);
            Assert.Equal(string.Empty, options.Fqdn);
        }

        /// <summary>
        /// Generated FQDN is <c>cache{ServerId:00}.{DnsSuffix}</c> with two-or-more digit padding.
        /// </summary>
        /// <param name="serverId">Server identifier used in the cache hostname.</param>
        /// <param name="expected">Expected fully qualified cache hostname.</param>
        [Theory]
        [InlineData(1, "cache01.usenet.ninja")]
        [InlineData(9, "cache09.usenet.ninja")]
        [InlineData(12, "cache12.usenet.ninja")]
        [InlineData(255, "cache255.usenet.ninja")]
        public void Fqdn_uses_cache_prefix_and_two_or_more_digit_id(int serverId, string expected)
        {
            var options = StorageServerTestOptions.CreateValid();
            options.ServerId = serverId;
            Assert.Equal(expected, options.Fqdn);
            Assert.Equal(expected, StorageServerRuntimeOptionsFactory.Create(options).Fqdn);
        }

        /// <summary>
        /// JSON validation does not require DnsSuffix / zone / ACME URL before MySQL projection.
        /// </summary>
        [Fact]
        public void Empty_DnsSuffix_is_not_validated_from_json()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.DnsSuffix = " ";
            options.CloudFlareZoneId = " ";
            options.AcmeDirectoryUrl = string.Empty;
            options.AcmeRenewalThresholdDays = 0;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Succeeded);
        }

        /// <summary>
        /// <c>CacheRequestsWorkerCount</c> defaults to one and passes validation.
        /// </summary>
        [Fact]
        public void CacheRequestsWorkerCount_defaults_to_one()
        {
            var options = StorageServerTestOptions.CreateValid();
            Assert.Equal(StorageServerOptions.DefaultCacheRequestsWorkerCount, options.CacheRequestsWorkerCount);
            Assert.Equal(1, options.CacheRequestsWorkerCount);
            Assert.True(new StorageServerOptionsValidator().Validate(null, options).Succeeded);
        }

        /// <summary>
        /// Rejects <c>CacheRequestsWorkerCount</c> outside the allowed range.
        /// </summary>
        /// <param name="workers">Out-of-range worker count.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        [InlineData(65)]
        public void CacheRequestsWorkerCount_out_of_range_fails(int workers)
        {
            var options = StorageServerTestOptions.CreateValid();
            options.CacheRequestsWorkerCount = workers;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(
                result.Failures!,
                static f => f.Contains(nameof(StorageServerOptions.CacheRequestsWorkerCount), StringComparison.Ordinal));
        }
    }

    /// <summary>
    /// ACME bind-address NIC assignment checks for explicit versus wildcard tokens.
    /// </summary>
    public sealed class StorageServerBindAddressValidationTests
    {
        /// <summary>
        /// Explicit addresses not present on a NIC fail the ACME Cloudflare validator.
        /// </summary>
        [Fact]
        public void Explicit_address_not_on_nic_fails_acme_validator()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.BindAddress = ["198.18.0.99"];
            var acme = StorageServerTestOptions.CreateValidAcme(options);
            acme.BindAddress = ["198.18.0.99"];
            var result = new AcmeCloudflareOptionsValidator(new FakeLocalIpAddressAssignee(assignAll: false))
                .Validate(null, acme);
            Assert.True(result.Failed);
        }

        /// <summary>
        /// Wildcard bind address skips per-NIC assignment checks.
        /// </summary>
        [Fact]
        public void Wildcard_bind_address_passes_acme_validator()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.BindAddress = ["*"];
            var acme = StorageServerTestOptions.CreateValidAcme(options);
            acme.BindAddress = ["*"];
            var result = new AcmeCloudflareOptionsValidator(new FakeLocalIpAddressAssignee(assignAll: false))
                .Validate(null, acme);
            Assert.False(result.Failed);
        }

        /// <summary>
        /// Explicit addresses that are locally assigned pass validation.
        /// </summary>
        [Fact]
        public void Assigned_explicit_address_passes()
        {
            var ip = IPAddress.Parse("198.18.0.10");
            var options = StorageServerTestOptions.CreateValid();
            options.BindAddress = ["198.18.0.10"];
            var acme = StorageServerTestOptions.CreateValidAcme(options);
            acme.BindAddress = ["198.18.0.10"];
            var result = new AcmeCloudflareOptionsValidator(new AssignedLocalIpAddressAssignee(ip))
                .Validate(null, acme);
            Assert.False(result.Failed);
        }
    }

    /// <summary>
    /// Storage-to-ACME adapter projection and TLS-only ACME validator contracts.
    /// </summary>
    public sealed class StorageServerAcmeAdapterTests
    {
        /// <summary>
        /// Adapter copies TLS bind settings, leaves shared FQDN empty until projection, and excludes the news SAN.
        /// </summary>
        [Fact]
        public void Adapter_sets_fqdn_only_sans_and_bind_port_zero()
        {
            var source = StorageServerTestOptions.CreateValid();
            source.BindPort = 0;
            source.ServerId = 12;
            var destination = new AcmeCloudflareOptions();
            StorageServerAcmeCloudflareOptionsAdapter.Apply(
                destination,
                source,
                StorageServerTestOptions.CreateValidConfiguration());

            Assert.Equal(string.Empty, destination.Fqdn);
            Assert.Equal("cache12.usenet.ninja", source.Fqdn);
            Assert.False(destination.IncludeNewsHostnameInCertificate);
            Assert.Equal(0, destination.BindPort);
            Assert.Equal(source.BindPortTls, destination.BindPortTls);

            var names = VectorNNTPD.Common.Acme.CertificateIdentities.ForFqdn(
                source.Fqdn,
                destination.IncludeNewsHostnameInCertificate);
            Assert.Equal(["cache12.usenet.ninja"], names);
            Assert.DoesNotContain("news.usenet.ninja", names);
        }

        /// <summary>
        /// TLS-only validator rejects a zero <c>BindPortTls</c>.
        /// </summary>
        [Fact]
        public void Tls_only_validator_rejects_zero_bind_port_tls()
        {
            var acme = StorageServerTestOptions.CreateValidAcme();
            acme.BindPortTls = 0;
            var result = new TlsOnlyAcmeCloudflareOptionsValidator().Validate(Options.DefaultName, acme);
            Assert.True(result.Failed);
            Assert.Contains("TLS-only", result.Failures!.Single(), StringComparison.Ordinal);
        }
    }
}
