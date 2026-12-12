using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Cloudflare;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Networking;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Hosting
{

    /// <summary>
    /// Cloudflare DNS publication rollback and ownership cleanup around listener bind failures.
    /// </summary>
    public sealed class StorageDnsPublicationRollbackTests
    {
        /// <summary>
        /// Addresses owned by the healthy publisher instance in multi-instance scenarios.
        /// </summary>
        private static readonly IPAddress[] HealthyAddresses = [IPAddress.Parse("198.18.0.66"), IPAddress.Parse("2001:db8::10")];
        /// <summary>
        /// Addresses used by a second/intruding instance that must not clobber healthy records.
        /// </summary>
        private static readonly IPAddress[] IntruderAddresses = [IPAddress.Parse("198.18.0.67"), IPAddress.Parse("2001:db8::11")];

        [Fact]
        /// <summary>
        /// Listener bind failure before publication leaves existing DNS records untouched.
        /// </summary>
        public async Task Bind_failure_before_publication_leaves_existing_records()
        {
            var harness = CreateHarness(HealthyAddresses);
            Seed(harness, "healthy-a", "A", "198.18.0.66", "healthy-aaaa", "AAAA", "2001:db8::10");
            var before = Ids(harness.Client);
            await harness.Service.StartAsync(CancellationToken.None);

            using var blocker = new TcpListener(IPAddress.Loopback, 0);
            blocker.Start();
            var port = ((IPEndPoint)blocker.LocalEndpoint!).Port;
            var published = 0;
            await using var listener = CreateListener(
                port,
                cancellationToken =>
                {
                    Interlocked.Increment(ref published);
                    return harness.Service.PublishAfterListenerBoundAsync(cancellationToken);
                });

            await Assert.ThrowsAsync<SocketException>(() => listener.StartAsync(CancellationToken.None));
            Assert.Equal(0, published);
            Assert.Equal(StorageNntpListenerState.Stopped, listener.State);
            await harness.Service.StopAsync(CancellationToken.None);

            Assert.Equal(before, Ids(harness.Client));
            Assert.Equal(0, harness.Client.CreateCallCount);
            Assert.Equal(0, harness.Client.DeleteCallCount);
        }

        [Fact]
        /// <summary>
        /// Failure after creating one record rolls back only that create and preserves prior healthy records.
        /// </summary>
        public async Task Failure_after_one_created_record_deletes_only_that_record()
        {
            var harness = CreateHarness(IntruderAddresses);
            Seed(harness, "healthy-a", "A", "198.18.0.66", "healthy-aaaa", "AAAA", "2001:db8::10");
            harness.Client.CreateFailType = CloudflareDnsRecordTypes.AAAA;
            await harness.Service.StartAsync(CancellationToken.None);

            await Assert.ThrowsAsync<CloudflareDnsException>(() =>
                harness.Service.PublishAfterListenerBoundAsync(CancellationToken.None));
            await harness.Service.StopAsync(CancellationToken.None);

            var left = harness.Client.Snapshot();
            Assert.Contains(left, static record => record.Id == "healthy-a" && record.Content == "198.18.0.66");
            Assert.Contains(left, static record => record.Id == "healthy-aaaa" && record.Content == "2001:db8::10");
            Assert.DoesNotContain(left, static record => record.Content == "198.18.0.67");
            Assert.DoesNotContain(left, static record => record.Content == "2001:db8::11");
        }

        [Fact]
        /// <summary>
        /// Later startup failure after DNS publication removes the owning instance records during rollback.
        /// </summary>
        public async Task Failure_after_registration_completes_removes_the_owning_instance_records()
        {
            var harness = CreateHarness(HealthyAddresses);
            var publisher = new FakeApplicationService(
                "StorageNntpListener",
                onStart: cancellationToken => harness.Service.PublishAfterListenerBoundAsync(cancellationToken));
            var later = new FakeApplicationService(
                "later",
                onStart: _ => throw new InvalidOperationException("later failed"));
            var manager = new ApplicationServiceManager(
                [new CloudflareDnsReconciliationApplicationService(harness.Service), publisher, later],
                StorageServerTestOptions.CreateValid(),
                NullLogger<ApplicationServiceManager>.Instance);

            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => manager.StartAsync(CancellationToken.None));

            Assert.Equal("later failed", error.Message);
            Assert.Empty(harness.Client.Snapshot());
            Assert.True(harness.Client.CreateCallCount > 0);
            Assert.True(harness.Client.DeleteCallCount > 0);
        }

        [Fact]
        /// <summary>
        /// Graceful manager stop removes DNS records published by the owning instance.
        /// </summary>
        public async Task Graceful_shutdown_of_the_owning_instance_removes_its_records()
        {
            var harness = CreateHarness(HealthyAddresses);
            var listener = new FakeApplicationService(
                "StorageNntpListener",
                onStart: cancellationToken => harness.Service.PublishAfterListenerBoundAsync(cancellationToken));
            var manager = new ApplicationServiceManager(
                [new CloudflareDnsReconciliationApplicationService(harness.Service), listener],
                StorageServerTestOptions.CreateValid(),
                NullLogger<ApplicationServiceManager>.Instance);

            await manager.StartAsync(CancellationToken.None);
            Assert.NotEmpty(harness.Client.Snapshot());

            await manager.StopAsync(CancellationToken.None);

            Assert.Empty(harness.Client.Snapshot());
        }

        [Fact]
        /// <summary>
        /// A second instance bind failure does not delete the healthy instance DNS records.
        /// </summary>
        public async Task Second_instance_bind_failure_leaves_the_healthy_instance_records()
        {
            var client = new FakeCloudflareDnsClient();
            var owner = CreateHarness(HealthyAddresses, client);
            var intruder = CreateHarness(IntruderAddresses, client);
            var port = StorageServerTestOptions.GetFreeTcpPort();
            await owner.Service.StartAsync(CancellationToken.None);
            await using var ownerListener = CreateListener(
                port,
                owner.Service.PublishAfterListenerBoundAsync);
            await ownerListener.StartAsync(CancellationToken.None);
            var owned = Ids(client);
            Assert.NotEmpty(owned);

            await intruder.Service.StartAsync(CancellationToken.None);
            var published = 0;
            await using var intruderListener = CreateListener(
                port,
                cancellationToken =>
                {
                    Interlocked.Increment(ref published);
                    return intruder.Service.PublishAfterListenerBoundAsync(cancellationToken);
                });
            await Assert.ThrowsAsync<SocketException>(() => intruderListener.StartAsync(CancellationToken.None));
            await intruder.Service.StopAsync(CancellationToken.None);

            Assert.Equal(0, published);
            Assert.Equal(StorageNntpListenerState.Running, ownerListener.State);
            Assert.Equal(owned, Ids(client));

            await ownerListener.StopAsync(CancellationToken.None);
            await owner.Service.StopAsync(CancellationToken.None);
            Assert.Empty(client.Snapshot());
        }

        [Fact]
        /// <summary>
        /// Stop without ownership is a no-op for foreign records; owner cleanup is idempotent.
        /// </summary>
        public async Task Cleanup_is_idempotent_and_does_not_remove_another_instance_records()
        {
            var client = new FakeCloudflareDnsClient();
            var owner = CreateHarness(HealthyAddresses, client);
            var other = CreateHarness(IntruderAddresses, client);
            await owner.Service.StartAsync(CancellationToken.None);
            await owner.Service.PublishAfterListenerBoundAsync(CancellationToken.None);
            var owned = Ids(client);

            await other.Service.StartAsync(CancellationToken.None);
            await other.Service.StopAsync(CancellationToken.None);
            Assert.Equal(owned, Ids(client));

            var deletesAfterOther = client.DeleteCallCount;
            await owner.Service.StopAsync(CancellationToken.None);
            Assert.Empty(client.Snapshot());
            var deletesAfterOwner = client.DeleteCallCount;
            Assert.True(deletesAfterOwner > deletesAfterOther);

            await owner.Service.StopAsync(CancellationToken.None);
            Assert.Equal(deletesAfterOwner, client.DeleteCallCount);
            Assert.Empty(client.Snapshot());
        }

        [Fact]
        /// <summary>
        /// Failure after creating only an AAAA removes that record and keeps the pre-seeded A.
        /// </summary>
        public async Task Failure_after_only_an_aaaa_record_is_created_removes_that_record()
        {
            var harness = CreateHarness(IntruderAddresses);
            harness.Client.Seed(Record("kept-a", "A", harness.Fqdn, "198.18.0.67", ttl: 300));
            harness.Client.MutationsBeforeListFailure = 1;
            harness.Client.FailListAfterMutationsException = new CloudflareDnsException("list failed after create");
            await harness.Service.StartAsync(CancellationToken.None);

            await Assert.ThrowsAsync<CloudflareDnsException>(() =>
                harness.Service.PublishAfterListenerBoundAsync(CancellationToken.None));
            await harness.Service.StopAsync(CancellationToken.None);

            var left = harness.Client.Snapshot();
            Assert.Contains(left, static record => record.Id == "kept-a" && record.Content == "198.18.0.67");
            Assert.DoesNotContain(left, static record => record.Type == "AAAA");
        }

        [Fact]
        /// <summary>
        /// Failure after a managed A update restores prior TTL and removes a created AAAA.
        /// </summary>
        public async Task Failure_after_a_managed_update_restores_the_previous_ttl_and_removes_the_created_aaaa()
        {
            var harness = CreateHarness(IntruderAddresses);
            harness.Client.Seed(Record("kept-a", "A", harness.Fqdn, "198.18.0.67", ttl: 120));
            harness.Client.MutationsBeforeListFailure = 2;
            harness.Client.FailListAfterMutationsException = new CloudflareDnsException("list failed after update");
            await harness.Service.StartAsync(CancellationToken.None);

            await Assert.ThrowsAsync<CloudflareDnsException>(() =>
                harness.Service.PublishAfterListenerBoundAsync(CancellationToken.None));
            await harness.Service.StopAsync(CancellationToken.None);

            var left = harness.Client.Snapshot();
            var kept = Assert.Single(left);
            Assert.Equal("kept-a", kept.Id);
            Assert.Equal(120, kept.Ttl);
        }

        [Fact]
        /// <summary>
        /// Delete failure mid-reconcile does not remove the newly desired record.
        /// </summary>
        public async Task Failure_after_stale_deletion_begins_does_not_remove_the_desired_record()
        {
            var harness = CreateHarness([IPAddress.Parse("198.18.0.67")]);
            harness.Client.Seed(Record("stale-a", "A", harness.Fqdn, "198.18.0.66", ttl: 300));
            harness.Client.DeleteException = new CloudflareDnsException("delete failed");
            await harness.Service.StartAsync(CancellationToken.None);

            await Assert.ThrowsAsync<CloudflareDnsException>(() =>
                harness.Service.PublishAfterListenerBoundAsync(CancellationToken.None));
            await harness.Service.StopAsync(CancellationToken.None);

            var left = harness.Client.Snapshot();
            Assert.Contains(left, static record => record.Id == "stale-a");
            Assert.Contains(left, static record => record.Content == "198.18.0.67");
        }

        [Fact]
        /// <summary>
        /// Overlapped stop of a non-owner does not clear the publisher's records.
        /// </summary>
        public async Task Overlapped_stop_without_ownership_does_not_remove_the_publisher_records()
        {
            var client = new FakeCloudflareDnsClient();
            var owner = CreateHarness(HealthyAddresses, client);
            var other = CreateHarness(IntruderAddresses, client);
            await owner.Service.StartAsync(CancellationToken.None);
            await other.Service.StartAsync(CancellationToken.None);

            await Task.WhenAll(
                owner.Service.PublishAfterListenerBoundAsync(CancellationToken.None),
                other.Service.StopAsync(CancellationToken.None));

            Assert.NotEmpty(client.Snapshot());
            await owner.Service.StopAsync(CancellationToken.None);
            Assert.Empty(client.Snapshot());
            await owner.Service.StopAsync(CancellationToken.None);
            Assert.Empty(client.Snapshot());
        }

        /// <summary>
        /// Creates a reconciliation service harness bound to the given addresses.
        /// </summary>
        /// <param name="addresses">Desired bind addresses for the harness.</param>
        /// <param name="client">Optional shared fake Cloudflare client.</param>
        /// <returns>Harness with client, service, and FQDN.</returns>
        private static DnsHarness CreateHarness(IPAddress[] addresses, FakeCloudflareDnsClient? client = null)
        {
            client ??= new FakeCloudflareDnsClient();
            var options = StorageServerTestOptions.CreateValid();
            options.BindAddress = addresses.Select(static address => address.ToString()).ToArray();
            var acme = StorageServerTestOptions.CreateValidAcme(options);
            var resolver = new BindAddressResolver(
                new AssignedLocalIpAddressAssignee(addresses),
                NullLogger<BindAddressResolver>.Instance);
            var reconciler = new CloudflareDnsReconciler(
                client,
                Options.Create(acme),
                NullLogger<CloudflareDnsReconciler>.Instance);
            var service = new CloudflareDnsReconciliationService(
                Options.Create(acme),
                resolver,
                reconciler,
                NullLogger<CloudflareDnsReconciliationService>.Instance,
                new ListenerBoundDnsPublicationLease());
            return new DnsHarness(client, service, acme.Fqdn);
        }

        /// <summary>
        /// Seeds two DNS records on the harness client for the harness FQDN.
        /// </summary>
        /// <param name="harness">DNS harness under test.</param>
        /// <param name="firstId">First record id.</param>
        /// <param name="firstType">First record type.</param>
        /// <param name="firstContent">First record content.</param>
        /// <param name="secondId">Second record id.</param>
        /// <param name="secondType">Second record type.</param>
        /// <param name="secondContent">Second record content.</param>
        private static void Seed(
            DnsHarness harness,
            string firstId,
            string firstType,
            string firstContent,
            string secondId,
            string secondType,
            string secondContent)
        {
            harness.Client.Seed(
                Record(firstId, firstType, harness.Fqdn, firstContent),
                Record(secondId, secondType, harness.Fqdn, secondContent));
        }

        /// <summary>
        /// Builds a CloudflareDnsRecord test value.
        /// </summary>
        /// <param name="id">Record id.</param>
        /// <param name="type">DNS type.</param>
        /// <param name="fqdn">Record name.</param>
        /// <param name="content">Record content.</param>
        /// <param name="ttl">TTL seconds.</param>
        /// <returns>Record instance.</returns>
        private static CloudflareDnsRecord Record(string id, string type, string fqdn, string content, int ttl = 300) =>
            new()
            {
                Id = id,
                Type = type,
                Name = fqdn,
                Content = content,
                Ttl = ttl,
                Proxied = false,
            };

        /// <summary>
        /// Creates a TLS listener service wired to invoke DNS publication after bind.
        /// </summary>
        /// <param name="port">Loopback TLS bind port.</param>
        /// <param name="publish">Publication callback after successful bind.</param>
        /// <returns>Configured listener service.</returns>
        private static StorageNntpListenerService CreateListener(int port, Func<CancellationToken, Task> publish)
        {
            var identity = StorageServerTestOptions.CreateValid();
            identity.BindAddress = ["127.0.0.1"];
            identity.BindPortTls = port;
            var acme = StorageServerTestOptions.CreateValidAcme(identity);
            var runtime = StorageServerRuntimeOptionsFactory.Create(identity, acme);
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            return new StorageNntpListenerService(
                runtime,
                TestListenerCertificates.CreatePublishedProvider(),
                readiness,
                NullLogger<StorageNntpListenerService>.Instance,
                publishAfterBind: publish);
        }

        /// <summary>
        /// Binds an ephemeral loopback TCP listener and returns its port holder.
        /// </summary>
        /// <returns>Disposable loopback port fixture.</returns>
        private static LoopbackPort BindLoopback()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return new LoopbackPort(listener, ((IPEndPoint)listener.LocalEndpoint!).Port);
        }

        /// <summary>
        /// Ordered record ids currently held by the fake client.
        /// </summary>
        /// <param name="client">Fake Cloudflare client.</param>
        /// <returns>Sorted record id array.</returns>
        private static string[] Ids(FakeCloudflareDnsClient client) =>
            client.Snapshot().Select(static record => record.Id).Order(StringComparer.Ordinal).ToArray();

        /// <summary>
        /// Ordered record ids from a record snapshot.
        /// </summary>
        /// <param name="records">Record list.</param>
        /// <returns>Sorted record id array.</returns>
        private static string[] Ids(IReadOnlyList<CloudflareDnsRecord> records) =>
            records.Select(static record => record.Id).Order(StringComparer.Ordinal).ToArray();

        /// <summary>
        /// Bundles fake Cloudflare client, reconciliation service, and FQDN for a scenario.
        /// </summary>
        /// <param name="client">Fake DNS client.</param>
        /// <param name="service">Reconciliation service under test.</param>
        /// <param name="fqdn">Cache FQDN for seeded records.</param>
        private sealed class DnsHarness(FakeCloudflareDnsClient client, CloudflareDnsReconciliationService service, string fqdn)
        {
            /// <summary>Fake Cloudflare DNS client.</summary>
            public FakeCloudflareDnsClient Client { get; } = client;

            /// <summary>Reconciliation service under test.</summary>
            public CloudflareDnsReconciliationService Service { get; } = service;

            /// <summary>FQDN used for seeded and published records.</summary>
            public string Fqdn { get; } = fqdn;
        }

        /// <summary>
        /// Holds a started loopback TcpListener and exposes its port until dispose.
        /// </summary>
        /// <param name="listener">Started listener owning the port.</param>
        /// <param name="port">Bound port number.</param>
        private sealed class LoopbackPort(TcpListener listener, int port) : IDisposable
        {
            /// <summary>Bound loopback port.</summary>
            public int Port { get; } = port;

            /// <summary>Stops the underlying TcpListener.</summary>
            public void Dispose() => listener.Stop();
        }
    }
}
