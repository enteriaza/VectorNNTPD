using System.Buffers.Text;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Acme;
using VectorNNTPD.BackFillerService.Hosting;
using VectorNNTPD.BackFillerService.Listener;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Cloudflare;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Networking;

namespace VectorNNTPD.BackFillerService.Tests.Hosting
{
    /// <summary>
    /// BackFiller leaves Cloudflare A and AAAA records untouched while ACME DNS-01 still manages TXT challenges.
    /// </summary>
    public sealed class BackFillerDnsLifecycleTests
    {
        private const string Fqdn = "backfiller01.usenet.ninja";

        /// <summary>BackFiller startup does not create A records when the FQDN has no A record.</summary>
        [Fact]
        public async Task Startup_does_not_create_a_records()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: false);
            await harness.Host.StartAsync();
            try
            {
                Assert.Empty(harness.Dns.Mutations("create", CloudflareDnsRecordTypes.A));
                Assert.DoesNotContain(harness.Dns.Snapshot(), static record => record.Type == CloudflareDnsRecordTypes.A);
                AssertNoAddressMutations(harness.Dns);
            }
            finally
            {
                await harness.Host.StopAsync();
            }
        }

        /// <summary>BackFiller startup does not create AAAA records when the FQDN has no AAAA record.</summary>
        [Fact]
        public async Task Startup_does_not_create_aaaa_records()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: false);
            await harness.Host.StartAsync();
            try
            {
                Assert.Empty(harness.Dns.Mutations("create", CloudflareDnsRecordTypes.AAAA));
                Assert.DoesNotContain(harness.Dns.Snapshot(), static record => record.Type == CloudflareDnsRecordTypes.AAAA);
                AssertNoAddressMutations(harness.Dns);
            }
            finally
            {
                await harness.Host.StopAsync();
            }
        }

        /// <summary>Existing A records keep their identity, content, TTL, and proxy state through startup, refresh, and shutdown.</summary>
        [Fact]
        public async Task Existing_a_records_are_never_updated_or_deleted()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: true);
            await harness.Host.StartAsync();
            await harness.RefreshConfigurationAsync();
            await harness.Host.StopAsync();

            Assert.Empty(harness.Dns.Mutations("update", CloudflareDnsRecordTypes.A));
            Assert.Empty(harness.Dns.Mutations("delete", CloudflareDnsRecordTypes.A));
            Assert.Empty(harness.Dns.Mutations("create", CloudflareDnsRecordTypes.A));
            AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
        }

        /// <summary>Existing AAAA records keep their identity, content, TTL, and proxy state through startup, refresh, and shutdown.</summary>
        [Fact]
        public async Task Existing_aaaa_records_are_never_updated_or_deleted()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: true);
            await harness.Host.StartAsync();
            await harness.RefreshConfigurationAsync();
            await harness.Host.StopAsync();

            Assert.Empty(harness.Dns.Mutations("update", CloudflareDnsRecordTypes.AAAA));
            Assert.Empty(harness.Dns.Mutations("delete", CloudflareDnsRecordTypes.AAAA));
            Assert.Empty(harness.Dns.Mutations("create", CloudflareDnsRecordTypes.AAAA));
            AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
        }

        /// <summary>Shutdown and startup rollback do not delete existing A or AAAA records.</summary>
        [Fact]
        public async Task Shutdown_and_rollback_do_not_delete_address_records()
        {
            await using (var harness = await DnsHost.CreateAsync(seedAddressRecords: true))
            {
                await harness.Host.StartAsync();
                Assert.Equal(CacheListenerState.Running, harness.Host.Services.GetRequiredService<CacheListenerService>().State);
                await harness.Host.StopAsync();
                AssertNoAddressMutations(harness.Dns);
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
            }

            await using (var failed = await DnsHost.CreateAsync(seedAddressRecords: true, failIssuance: true))
            {
                await Assert.ThrowsAnyAsync<Exception>(() => failed.Host.StartAsync());
                AssertNoAddressMutations(failed.Dns);
                AssertExistingAddressRecords(failed.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
                AssertExistingAddressRecords(failed.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
            }

            using var occupied = new TcpListener(IPAddress.Loopback, 0);
            occupied.Start();
            var occupiedPort = ((IPEndPoint)occupied.LocalEndpoint).Port;
            await using (var listenerFailed = await DnsHost.CreateAsync(seedAddressRecords: true, bindPort: occupiedPort))
            {
                await Assert.ThrowsAnyAsync<Exception>(() => listenerFailed.Host.StartAsync());
                AssertNoAddressMutations(listenerFailed.Dns);
                AssertExistingAddressRecords(listenerFailed.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
                AssertExistingAddressRecords(listenerFailed.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
            }
        }

        /// <summary>Configuration refresh does not create, update, or delete A or AAAA records.</summary>
        [Fact]
        public async Task Periodic_refresh_does_not_mutate_address_records()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: true);
            await harness.Host.StartAsync();
            try
            {
                Assert.True(await harness.RefreshConfigurationAsync());
                Assert.True(await harness.RefreshConfigurationAsync());
                var manager = harness.Host.Services.GetRequiredService<AcmeComponentFactory>().GetOrCreateManager();
                Assert.NotNull(manager);
                _ = await manager.RenewIfDueAsync(CancellationToken.None, DateTimeOffset.UtcNow);
                AssertNoAddressMutations(harness.Dns);
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
            }
            finally
            {
                await harness.Host.StopAsync();
            }

            AssertNoAddressMutations(harness.Dns);
        }

        /// <summary>ACME DNS-01 issuance creates the challenge TXT record through the BackFiller Cloudflare client.</summary>
        [Fact]
        public async Task Acme_dns01_creates_txt_challenge_records()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: true);
            await harness.Host.StartAsync();
            try
            {
                var created = harness.Dns.Mutations("create", CloudflareDnsRecordTypes.TXT);
                Assert.NotEmpty(created);
                Assert.All(created, static operation =>
                {
                    Assert.Equal(CloudflareDnsRecordTypes.TXT, operation.Type);
                    Assert.Equal("_acme-challenge." + Fqdn, operation.Name);
                    Assert.False(string.IsNullOrWhiteSpace(operation.Content));
                });
                Assert.True(harness.Dns.TxtLookups > 0);
                AssertNoAddressMutations(harness.Dns);
            }
            finally
            {
                await harness.Host.StopAsync();
            }
        }

        /// <summary>ACME DNS-01 cleanup deletes the challenge TXT record and leaves existing A/AAAA records.</summary>
        [Fact]
        public async Task Acme_dns01_cleanup_deletes_txt_challenge_records()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: true);
            await harness.Host.StartAsync();
            try
            {
                var created = harness.Dns.Mutations("create", CloudflareDnsRecordTypes.TXT);
                var deleted = harness.Dns.Mutations("delete", CloudflareDnsRecordTypes.TXT);
                Assert.NotEmpty(created);
                Assert.Equal(created.Select(static operation => operation.RecordId), deleted.Select(static operation => operation.RecordId));
                Assert.DoesNotContain(harness.Dns.Snapshot(), static record => record.Type == CloudflareDnsRecordTypes.TXT);
                AssertNoAddressMutations(harness.Dns);
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
            }
            finally
            {
                await harness.Host.StopAsync();
            }
        }

        /// <summary>Certificate issuance and renewal both complete through ACME DNS-01 without touching A/AAAA records.</summary>
        [Fact]
        public async Task Certificate_issuance_and_renewal_remain_operational()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: true);
            await harness.Host.StartAsync();
            try
            {
                var manager = harness.Host.Services.GetRequiredService<AcmeComponentFactory>().GetOrCreateManager();
                Assert.NotNull(manager);
                var issued = manager.CurrentMaterial;
                Assert.NotNull(issued);
                Assert.Contains(Fqdn, issued.Domains);
                Assert.Equal(1, harness.Ca.IssuedCertificates);
                Assert.Equal(CacheListenerState.Running, harness.Host.Services.GetRequiredService<CacheListenerService>().State);

                var txtCreatesAfterIssue = harness.Dns.Mutations("create", CloudflareDnsRecordTypes.TXT).Count;
                var txtDeletesAfterIssue = harness.Dns.Mutations("delete", CloudflareDnsRecordTypes.TXT).Count;
                Assert.True(txtCreatesAfterIssue > 0);
                Assert.Equal(txtCreatesAfterIssue, txtDeletesAfterIssue);

                var renewed = await manager.RenewIfDueAsync(
                    CancellationToken.None,
                    issued.NotAfter - TimeSpan.FromDays(1));
                Assert.True(renewed);
                var replacement = manager.CurrentMaterial;
                Assert.NotNull(replacement);
                Assert.NotEqual(issued.PfxBytes, replacement.PfxBytes);
                Assert.Equal(2, harness.Ca.IssuedCertificates);
                Assert.Equal(txtCreatesAfterIssue + 1, harness.Dns.Mutations("create", CloudflareDnsRecordTypes.TXT).Count);
                Assert.Equal(txtDeletesAfterIssue + 1, harness.Dns.Mutations("delete", CloudflareDnsRecordTypes.TXT).Count);
                Assert.DoesNotContain(harness.Dns.Snapshot(), static record => record.Type == CloudflareDnsRecordTypes.TXT);
                AssertNoAddressMutations(harness.Dns);
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.A, "existing-a", "192.0.2.10");
                AssertExistingAddressRecords(harness.Dns, CloudflareDnsRecordTypes.AAAA, "existing-aaaa", "2001:db8::10");
            }
            finally
            {
                await harness.Host.StopAsync();
            }

            AssertNoAddressMutations(harness.Dns);
        }

        /// <summary>The composed BackFiller host keeps the Cloudflare DNS client and does not register A/AAAA management.</summary>
        [Fact]
        public async Task Host_composition_keeps_cloudflare_client_and_omits_address_record_management()
        {
            await using var harness = await DnsHost.CreateAsync(seedAddressRecords: false);
            var services = harness.Host.Services;
            Assert.Same(harness.Dns, services.GetRequiredService<ICloudflareDnsClient>());
            Assert.Null(services.GetService<ICloudflareDnsReconciler>());
            Assert.Null(services.GetService<CloudflareDnsReconciliationService>());
            Assert.Null(services.GetService<IListenerDnsPublication>());
            Assert.Null(services.GetService<IDnsPublicationLease>());

            var application = services.GetServices<IApplicationService>().ToArray();
            Assert.Equal(2, application.Length);
            Assert.IsType<AcmeCertificateApplicationService>(application[0]);
            Assert.IsType<CacheListenerService>(application[1]);
            Assert.DoesNotContain(application, static service => service is CloudflareDnsReconciliationApplicationService);
            Assert.DoesNotContain(
                services.GetServices<IHostedService>(),
                static service => service.GetType().Name.Contains("CloudflareDnsReconciliation", StringComparison.Ordinal));
        }

        private static void AssertNoAddressMutations(InstrumentedCloudflareDnsClient dns)
        {
            Assert.Empty(dns.AddressMutations());
            Assert.DoesNotContain(
                dns.Operations(),
                static operation =>
                    operation.Operation is "create" or "update" or "delete"
                    && InstrumentedCloudflareDnsClient.IsAddressType(operation.Type));
        }

        private static void AssertExistingAddressRecords(
            InstrumentedCloudflareDnsClient dns,
            string type,
            string id,
            string content)
        {
            var record = Assert.Single(dns.Snapshot(), candidate => candidate.Id == id);
            Assert.Equal(type, record.Type);
            Assert.Equal(Fqdn, record.Name);
            Assert.Equal(content, record.Content);
            Assert.Equal(120, record.Ttl);
            Assert.True(record.Proxied);
        }

        private sealed class DnsHost : IAsyncDisposable
        {
            private readonly string _stateDir;

            private DnsHost(IHost host, InstrumentedCloudflareDnsClient dns, FakeAcmeAuthority ca, string stateDir)
            {
                Host = host;
                Dns = dns;
                Ca = ca;
                _stateDir = stateDir;
            }

            internal IHost Host { get; }

            internal InstrumentedCloudflareDnsClient Dns { get; }

            internal FakeAcmeAuthority Ca { get; }

            internal static Task<DnsHost> CreateAsync(bool seedAddressRecords, bool failIssuance = false, int? bindPort = null)
            {
                var stateDir = Directory.CreateTempSubdirectory("bf-dns-lifecycle-").FullName;
                var dns = new InstrumentedCloudflareDnsClient();
                if (seedAddressRecords)
                {
                    dns.Seed(new CloudflareDnsRecord
                    {
                        Id = "existing-a",
                        Type = CloudflareDnsRecordTypes.A,
                        Name = Fqdn,
                        Content = "192.0.2.10",
                        Ttl = 120,
                        Proxied = true,
                    });
                    dns.Seed(new CloudflareDnsRecord
                    {
                        Id = "existing-aaaa",
                        Type = CloudflareDnsRecordTypes.AAAA,
                        Name = Fqdn,
                        Content = "2001:db8::10",
                        Ttl = 120,
                        Proxied = true,
                    });
                }

                var ca = new FakeAcmeAuthority(failIssuance);
                var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder([]);
                var pairs = BackFillerTestOptions.CreateValidConfigurationPairs();
                using var listener = new TcpListener(IPAddress.Loopback, 0);
                listener.Start();
                var port = bindPort ?? ((IPEndPoint)listener.LocalEndpoint).Port;
                listener.Stop();
                pairs["BackFiller:BindPortTls"] = port.ToString();
                pairs["BackFiller:BindAddress:0"] = "127.0.0.1";
                pairs["BackFiller:AcmeStateDir"] = stateDir;
                pairs["BackFiller:AcmeDirectoryUrl"] = FakeAcmeAuthority.DirectoryUrl;
                pairs["BackFiller:Logging:File:LogDir"] = Path.Join(stateDir, "logs");
                builder.Configuration.AddInMemoryCollection(pairs);
                builder.Services.AddSingleton<ILocalIpAddressAssignee>(new FakeLocalIpAddressAssignee(assignAll: true));
                builder.Services.AddSingleton<ICloudflareDnsClient>(dns);
                builder.Services.AddSingleton<VectorNNTPD.BackFillerService.Configuration.IPhysicalMemoryProvider>(
                    new FakePhysicalMemoryProvider(64L * 1024 * 1024 * 1024));
                builder.Services.AddSingleton<IRabbitMqConnectionFactory>(
                    new FakeBackFillerRabbitMqConnectionFactory());
                builder.Services.AddSingleton<IProviderAccountSource>(new FakeProviderAccountSource());
                builder.AddBackFillerHosting();
                SuccessfulNntpDbConnectionFactory.Replace(builder.Services);
                ProviderConfigurationRefreshTestRegistration.UseCompositeRefreshSource(builder.Services);
                builder.Services.RemoveAll<AcmeComponentFactory>();
                builder.Services.AddSingleton<AcmeComponentFactory>(provider =>
                    new TestAcmeComponentFactory(
                        provider.GetRequiredService<IOptions<AcmeCloudflareOptions>>(),
                        dns,
                        ca,
                        provider.GetRequiredService<ILoggerFactory>(),
                        stateDir));

                return Task.FromResult(new DnsHost(builder.Build(), dns, ca, stateDir));
            }

            internal Task<bool> RefreshConfigurationAsync() =>
                Host.Services.GetRequiredService<ProviderAccountConfigurationService>()
                    .RefreshOnceAsync(CancellationToken.None);

            public async ValueTask DisposeAsync()
            {
                Host.Dispose();
                Ca.Dispose();
                try
                {
                    Directory.Delete(_stateDir, recursive: true);
                }
                catch (IOException)
                {
                    // The certificate store may still hold a file briefly after host disposal.
                }

                await Task.CompletedTask;
            }
        }

        /// <summary>BackFiller ACME factory that uses the host Cloudflare client and a local ACME authority.</summary>
        private sealed class TestAcmeComponentFactory : AcmeComponentFactory
        {
            private readonly IOptions<AcmeCloudflareOptions> _options;
            private readonly InstrumentedCloudflareDnsClient _dns;
            private readonly FakeAcmeAuthority _ca;
            private readonly ILoggerFactory _loggerFactory;
            private readonly string _stateDir;
            private readonly object _gate = new();
            private CertificateManager? _manager;

            internal TestAcmeComponentFactory(
                IOptions<AcmeCloudflareOptions> options,
                InstrumentedCloudflareDnsClient dns,
                FakeAcmeAuthority ca,
                ILoggerFactory loggerFactory,
                string stateDir)
                : base(options, dns, ca, loggerFactory)
            {
                _options = options;
                _dns = dns;
                _ca = ca;
                _loggerFactory = loggerFactory;
                _stateDir = stateDir;
            }

            internal override CertificateManager? GetOrCreateManager()
            {
                lock (_gate)
                {
                    if (_manager is not null)
                    {
                        return _manager;
                    }

                    var options = _options.Value;
                    var fqdn = CertificateIdentities.NormalizeFqdn(options.Fqdn);
                    var domains = CertificateIdentities.ForFqdn(fqdn, options.IncludeNewsHostnameInCertificate);
                    var renewalThreshold = TimeSpan.FromDays(options.AcmeRenewalThresholdDays);
                    var store = new CertificateStore(
                        _stateDir,
                        fqdn,
                        options.AcmeCertificatePassword,
                        domains,
                        renewalThreshold);
                    var solver = new Dns01Solver(
                        _dns,
                        options.CloudFlareZoneId,
                        new StoreTxtResolver(_dns),
                        fqdn,
                        _stateDir,
                        propagationTimeout: TimeSpan.FromSeconds(5),
                        propagationInterval: TimeSpan.FromMilliseconds(10));
                    var issuer = new AcmeIssuer(
                        _options,
                        new AccountStore(_stateDir),
                        solver,
                        _ca,
                        _loggerFactory.CreateLogger<AcmeIssuer>(),
                        readinessTimeout: TimeSpan.FromSeconds(5),
                        readinessInterval: TimeSpan.FromMilliseconds(10));
                    _manager = new CertificateManager(
                        fqdn,
                        _stateDir,
                        options.AcmeDirectoryUrl,
                        store,
                        issuer,
                        options.AcmeCertificatePassword,
                        renewalThreshold,
                        _loggerFactory.CreateLogger<CertificateManager>(),
                        options.IncludeNewsHostnameInCertificate);
                    return _manager;
                }
            }
        }

        private sealed class StoreTxtResolver(InstrumentedCloudflareDnsClient dns) : IAuthoritativeTxtResolver
        {
            public Task<IReadOnlyList<string>> LookupTxtAsync(string name, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                dns.TxtLookups++;
                IReadOnlyList<string> values = dns.Snapshot()
                    .Where(record =>
                        string.Equals(record.Type, CloudflareDnsRecordTypes.TXT, StringComparison.OrdinalIgnoreCase)
                        && string.Equals(record.Name.TrimEnd('.'), name.TrimEnd('.'), StringComparison.OrdinalIgnoreCase))
                    .Select(static record => record.Content)
                    .ToArray();
                return Task.FromResult(values);
            }
        }

        /// <summary>Minimal ACME authority that signs the submitted CSR.</summary>
        private sealed class FakeAcmeAuthority : HttpMessageHandler, IHttpClientFactory
        {
            internal const string DirectoryUrl = "http://acme.test/directory";

            private readonly bool _failIssuance;
            private readonly RSA _caKey = RSA.Create(2048);
            private readonly X509Certificate2 _caCertificate;
            private readonly object _gate = new();
            private int _orders;
            private string _domain = Fqdn;
            private string? _certificatePem;
            private bool _challengeSubmitted;
            private bool _finalized;
            private int _nonce;

            internal FakeAcmeAuthority(bool failIssuance)
            {
                _failIssuance = failIssuance;
                var request = new CertificateRequest("CN=BackFiller Test CA", _caKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
                request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
                _caCertificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddYears(5));
            }

            internal int IssuedCertificates { get; private set; }

            public HttpClient CreateClient(string name) => new(this, disposeHandler: false);

            protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                var path = request.RequestUri?.AbsolutePath ?? string.Empty;
                var body = request.Content is null
                    ? string.Empty
                    : await request.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                var payload = DecodePayload(body);
                var response = new HttpResponseMessage(HttpStatusCode.OK);
                response.Headers.TryAddWithoutValidation("Replay-Nonce", "nonce-" + Interlocked.Increment(ref _nonce));

                lock (_gate)
                {
                    if (path.EndsWith("/directory", StringComparison.Ordinal))
                    {
                        response.Content = Json("""
                            {"newNonce":"http://acme.test/nonce","newAccount":"http://acme.test/new-account","newOrder":"http://acme.test/new-order"}
                            """);
                        return response;
                    }

                    if (path.EndsWith("/nonce", StringComparison.Ordinal))
                    {
                        response.Content = new ByteArrayContent([]);
                        return response;
                    }

                    if (path.EndsWith("/new-account", StringComparison.Ordinal))
                    {
                        response.StatusCode = HttpStatusCode.Created;
                        response.Headers.Location = new Uri("http://acme.test/acct/1");
                        response.Content = Json("""{"status":"valid"}""");
                        return response;
                    }

                    if (path.EndsWith("/new-order", StringComparison.Ordinal))
                    {
                        if (_failIssuance)
                        {
                            response.StatusCode = HttpStatusCode.BadRequest;
                            response.Content = Json("""{"type":"urn:ietf:params:acme:error:rejectedIdentifier","detail":"rejected"}""");
                            return response;
                        }

                        _orders++;
                        _challengeSubmitted = false;
                        _finalized = false;
                        _certificatePem = null;
                        using (var order = JsonDocument.Parse(payload))
                        {
                            _domain = order.RootElement.GetProperty("identifiers")[0].GetProperty("value").GetString() ?? Fqdn;
                        }

                        response.StatusCode = HttpStatusCode.Created;
                        response.Headers.Location = new Uri($"http://acme.test/order/{_orders}");
                        response.Content = Json(OrderJson("pending"));
                        return response;
                    }

                    if (path.Contains("/authz/", StringComparison.Ordinal))
                    {
                        var status = _challengeSubmitted ? "valid" : "pending";
                        response.Content = Json(
                            $$"""{"status":"{{status}}","identifier":{"type":"dns","value":"{{_domain}}"},"challenges":[{"type":"dns-01","url":"http://acme.test/chall/{{_orders}}","token":"tok{{_orders}}","status":"{{status}}"}]}""");
                        return response;
                    }

                    if (path.Contains("/chall/", StringComparison.Ordinal))
                    {
                        _challengeSubmitted = true;
                        response.Content = Json($$"""{"type":"dns-01","url":"http://acme.test/chall/{{_orders}}","token":"tok{{_orders}}","status":"valid"}""");
                        return response;
                    }

                    if (path.EndsWith("/finalize", StringComparison.Ordinal))
                    {
                        using var finalize = JsonDocument.Parse(payload);
                        var csr = Base64Url.DecodeFromChars(finalize.RootElement.GetProperty("csr").GetString() ?? string.Empty);
                        _certificatePem = SignCsr(csr);
                        _finalized = true;
                        IssuedCertificates++;
                        response.Content = Json(OrderJson("valid"));
                        return response;
                    }

                    if (path.Contains("/order/", StringComparison.Ordinal))
                    {
                        var status = _finalized ? "valid" : _challengeSubmitted ? "ready" : "pending";
                        response.Content = Json(OrderJson(status));
                        return response;
                    }

                    if (path.Contains("/cert/", StringComparison.Ordinal))
                    {
                        response.Content = new StringContent(_certificatePem ?? string.Empty, Encoding.ASCII, "application/pem-certificate-chain");
                        return response;
                    }

                    response.StatusCode = HttpStatusCode.NotFound;
                    response.Content = Json("{}");
                    return response;
                }
            }

            private string OrderJson(string status)
            {
                var certificate = _finalized ? $",\"certificate\":\"http://acme.test/cert/{_orders}\"" : string.Empty;
                return $$"""{"status":"{{status}}","authorizations":["http://acme.test/authz/{{_orders}}"],"finalize":"http://acme.test/order/{{_orders}}/finalize","identifiers":[{"type":"dns","value":"{{_domain}}"}]{{certificate}}}""";
            }

            private string SignCsr(byte[] csr)
            {
                var request = CertificateRequest.LoadSigningRequest(csr, HashAlgorithmName.SHA256);
                if (!request.CertificateExtensions.OfType<X509SubjectAlternativeNameExtension>().Any())
                {
                    var san = new SubjectAlternativeNameBuilder();
                    san.AddDnsName(_domain);
                    request.CertificateExtensions.Add(san.Build());
                }

                request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
                    [new Oid("1.3.6.1.5.5.7.3.1")],
                    critical: false));
                var serial = BitConverter.GetBytes((long)_orders + DateTimeOffset.UtcNow.UtcTicks);
                using var certificate = request.Create(
                    _caCertificate.SubjectName,
                    X509SignatureGenerator.CreateForRSA(_caKey, RSASignaturePadding.Pkcs1),
                    DateTimeOffset.UtcNow.AddMinutes(-5),
                    DateTimeOffset.UtcNow.AddDays(90),
                    serial);
                return certificate.ExportCertificatePem();
            }

            private static string DecodePayload(string body)
            {
                if (string.IsNullOrWhiteSpace(body))
                {
                    return string.Empty;
                }

                using var document = JsonDocument.Parse(body);
                var encoded = document.RootElement.GetProperty("payload").GetString() ?? string.Empty;
                return encoded.Length == 0 ? string.Empty : Encoding.UTF8.GetString(Base64Url.DecodeFromChars(encoded));
            }

            private static StringContent Json(string json) => new(json, Encoding.UTF8, "application/json");

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    _caCertificate.Dispose();
                    _caKey.Dispose();
                }

                base.Dispose(disposing);
            }
        }

        /// <summary>Counts authoritative TXT lookups performed by the DNS-01 resolver.</summary>
    }
}
