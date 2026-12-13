using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Cloudflare;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Acme;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.StorageService.Hosting.Systemd;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Logging;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.NntpDb;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Tests.Hosting
{

    /// <summary>
    /// DI composition and startup-order contracts for AddStorageServerHosting.
    /// </summary>
    public sealed class StorageServerHostCompositionTests
    {
        [Fact]
        /// <summary>
        /// Registers the expected hosted services, Common lifecycle stack, and ordered IApplicationService graph.
        /// </summary>
        public void AddStorageServerHosting_registers_expected_service_graph()
        {
            using var host = CreateHost(replaceAcme: false, replaceRabbitMq: true);

            var hosted = host.Services.GetServices<IHostedService>()
                .Where(static service => service.GetType().Assembly == typeof(StorageServerServiceCollectionExtensions).Assembly)
                .ToArray();
            Assert.Equal(4, hosted.Length);
            Assert.IsType<SystemdLifecycleNotifier>(hosted[0]);
            Assert.IsType<SystemdWatchdogService>(hosted[1]);
            Assert.IsType<StorageServerHostedService>(hosted[2]);
            Assert.IsType<PrometheusPushExporterHostedService>(hosted[3]);
            Assert.Same(
                host.Services.GetRequiredService<PrometheusPushExporterHostedService>(),
                hosted[3]);
            Assert.IsType<StoragePrometheusMetrics>(host.Services.GetRequiredService<IStoragePrometheusMetrics>());

            Assert.NotNull(host.Services.GetRequiredService<IApplicationHealth>());
            Assert.Same(
                host.Services.GetRequiredService<ApplicationHealth>(),
                host.Services.GetRequiredService<IApplicationHealth>());
            var observation = Assert.IsType<AcmeCertificateWatchdog>(
                host.Services.GetRequiredService<IAcmeCertificateObservation>());
            Assert.Same(observation, host.Services.GetRequiredService<IAcmeCertificateObservation>());
            Assert.Single(host.Services.GetServices<IAcmeCertificateObservation>());
            Assert.NotNull(host.Services.GetRequiredService<ISystemdNotifyBridge>());
            Assert.NotNull(host.Services.GetRequiredService<ISystemdRuntime>());
            Assert.NotNull(host.Services.GetRequiredService<ApplicationLifecycle>());
            Assert.NotNull(host.Services.GetRequiredService<ApplicationServiceManager>());
            Assert.NotNull(host.Services.GetRequiredService<StorageServerHostShutdown>());
            var runtimeSource = host.Services.GetRequiredService<StorageServerRuntimeOptionsSource>();
            Assert.False(runtimeSource.IsPublished);
            Assert.NotNull(host.Services.GetRequiredService<IRabbitMqService>());
            Assert.Same(
                host.Services.GetRequiredService<RabbitMqService>(),
                host.Services.GetRequiredService<IRabbitMqService>());

            var application = host.Services.GetServices<IApplicationService>().ToArray();
            Assert.Equal(14, application.Length);
            Assert.IsType<NntpDbService>(application[0]);
            Assert.IsType<StorageServerSharedConfigurationService>(application[1]);
            Assert.IsType<CloudflareDnsReconciliationApplicationService>(application[2]);
            Assert.IsType<RabbitMqService>(application[3]);
            Assert.IsType<StorageCacheRequestsConsumerService>(application[4]);
            Assert.IsType<StorageVolumeHealthMonitorService>(application[5]);
            Assert.IsType<SmartMonitoringService>(application[6]);
            Assert.IsType<StorageCapacityMonitorService>(application[7]);
            Assert.IsType<VectorNNTPD.StorageService.Storage.Hot.HotArticleDatastoreService>(application[8]);
            Assert.IsType<VectorNNTPD.StorageService.Storage.Hot.HotSegmentMigrationService>(application[9]);
            Assert.IsType<VectorNNTPD.StorageService.Storage.Reconciliation.StorageReconciliationCoordinatorService>(application[10]);
            Assert.IsType<AcmeCertificateApplicationService>(application[11]);
            Assert.Same(host.Services.GetRequiredService<StorageNntpListenerService>(), application[12]);
            Assert.IsType<StorageServerAdvertisementPublisherService>(application[13]);
            Assert.IsType<StorageNntpListenerService>(host.Services.GetRequiredService<StorageNntpListenerService>());
            Assert.IsType<StorageCapacitySnapshotState>(host.Services.GetRequiredService<IStorageCapacityReader>());
            Assert.NotNull(host.Services.GetRequiredService<StorageServerAdvertisementPublisherService>());
            Assert.NotNull(host.Services.GetRequiredService<StorageCacheRequestsConsumerService>());
            Assert.NotNull(host.Services.GetRequiredService<IStorageFleetRegistry>());
            Assert.NotNull(host.Services.GetRequiredService<IStorageVolumeRegistry>());
            Assert.NotNull(host.Services.GetRequiredService<SmartMonitoringService>());
            Assert.NotNull(host.Services.GetRequiredService<VectorNNTPD.StorageService.Storage.Hot.Segments.IJbodMigrationDestinationHealth>());
            Assert.NotNull(host.Services.GetRequiredService<VectorNNTPD.StorageService.Storage.Hot.Segments.IColdJbodCapacityCoordinator>());
            Assert.IsType<VectorNNTPD.StorageService.Storage.Index.NullStorageSqliteIndex>(
                host.Services.GetRequiredService<VectorNNTPD.StorageService.Storage.Index.IStorageSqliteIndex>());
            // Ban resurrected file-per-article / segment-pool spool types (durable index is StorageIndex).
            Assert.DoesNotContain(
                typeof(StorageServerServiceCollectionExtensions).Assembly.GetTypes(),
                static type =>
                    type.Name is "HotArticleStore"
                        or "SegmentHotArticleStore"
                        or "ISegmentHotArticleStore"
                        or "MemoryDumpHotArticleStoreAdapter"
                        or "HotArticleBackgroundDurabilityService"
                        or "StorageCacheBroadcastConsumerService"
                        or "StorageCacheBroadcastTopology"
                    || type.Name.Contains("AcceptedArticle", StringComparison.Ordinal)
                    || type.Name.Contains("SpoolShard", StringComparison.Ordinal)
                    || type.Name.Contains("SegmentPool", StringComparison.Ordinal));

            // Production TAKETHIS uses MemoryDumpSegmentStore directly as IHotArticleStore.
            var segmentStore = host.Services.GetRequiredService<VectorNNTPD.StorageService.Storage.Hot.Segments.MemoryDumpSegmentStore>();
            Assert.Same(
                segmentStore,
                host.Services.GetRequiredService<VectorNNTPD.StorageService.Storage.Hot.IHotArticleStore>());
            var spool = host.Services.GetRequiredService<IOptions<StorageSpoolOptions>>().Value;
            Assert.Equal(spool.RWCache.MaxBytes, segmentStore.RetentionMaxBytes);
            Assert.Equal(
                Path.GetFullPath(spool.RWCache.Path),
                Path.GetFullPath(segmentStore.RetentionRootDirectory));
        }

        [Fact]
        /// <summary>
        /// StorageServer:StorageSpool:RWCache:MaxBytes configuration reaches MemoryDumpSegmentStore.RetentionMaxBytes.
        /// </summary>
        public void HotMaxBytes_EnvironmentOverride_ReachesMemoryDumpStore()
        {
            using var host = CreateHost(
                replaceAcme: false,
                replaceRabbitMq: true,
                configure: builder =>
                {
                    builder.Configuration.AddInMemoryCollection(
                        new Dictionary<string, string?>
                        {
                            ["StorageServer:StorageSpool:RWCache:MaxBytes"] = "1234567890",
                        });
                });

            var store = host.Services.GetRequiredService<VectorNNTPD.StorageService.Storage.Hot.Segments.MemoryDumpSegmentStore>();
            Assert.Equal(1234567890L, store.RetentionMaxBytes);
            Assert.Equal(
                1234567890L,
                host.Services.GetRequiredService<IOptions<StorageSpoolOptions>>().Value.RWCache.MaxBytes);
        }

        [Fact]
        /// <summary>
        /// RabbitMQ infrastructure registration does not open connections during DI Build.
        /// </summary>
        public void AddRabbitMqInfrastructure_does_not_connect_during_registration()
        {
            var factory = new FakeStorageServerRabbitMqConnectionFactory();
            var builder = Host.CreateApplicationBuilder([]);
            var pairs = StorageServerTestOptions.CreateValidConfigurationPairs();
            pairs["StorageServer:BindPortTls"] = GetFreePort().ToString();
            pairs["StorageServer:BindAddress:0"] = "*";
            builder.Configuration.AddInMemoryCollection(pairs);
            builder.Services.AddSingleton<ILocalIpAddressAssignee>(new FakeLocalIpAddressAssignee(assignAll: true));
            builder.Services.AddSingleton<ICloudflareDnsReconciler>(new NoOpCloudflareDnsReconciler());
            builder.ConfigureStorageServerLogging();
            builder.ConfigureStorageServerPlatformHosting();
            builder.AddStorageServerHosting();
            builder.Services.AddSingleton<IRabbitMqConnectionFactory>(factory);

            using var host = builder.Build();

            Assert.NotNull(host.Services.GetRequiredService<IRabbitMqService>());
            Assert.NotNull(host.Services.GetRequiredService<RabbitMqService>());
            Assert.Equal(0, factory.ConnectCount);
        }

        [Fact]
        /// <summary>
        /// Published runtime options is a singleton whose FQDN and shutdown timeout match host options.
        /// </summary>
        public async Task Runtime_options_snapshot_is_singleton_with_cache_fqdn()
        {
            using var host = CreateHost();
            await host.StartAsync();
            try
            {
                var first = host.Services.GetRequiredService<StorageServerRuntimeOptions>();
                var second = host.Services.GetRequiredService<StorageServerRuntimeOptions>();
                Assert.Same(first, second);
                Assert.Equal("cache01.usenet.ninja", first.Fqdn);
                var shared = host.Services.GetRequiredService<IOptions<StorageServerOptions>>().Value;
                Assert.Equal("usenet.ninja", shared.DnsSuffix);
                Assert.Equal("https://acme-staging-v02.api.letsencrypt.org/directory", shared.AcmeDirectoryUrl);
                Assert.Equal(21, shared.AcmeRenewalThresholdDays);
                Assert.Equal("0123456789abcdef0123456789abcdef", shared.CloudFlareZoneId);
                Assert.Equal(0, first.BindPort);
                Assert.Equal(
                    first.GracefulShutdownTimeout,
                    host.Services.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout);
            }
            finally
            {
                await host.StopAsync();
            }
        }

        [Fact]
        /// <summary>
        /// With ACME/RabbitMQ stubbed, the host reaches Running with listener after ACME and stops cleanly.
        /// </summary>
        public async Task Host_starts_application_services_in_order_when_acme_and_rabbitmq_are_stubbed()
        {
            using var host = CreateHost(replaceAcme: true, replaceRabbitMq: true);
            await host.StartAsync();
            try
            {
                Assert.Equal(
                    ApplicationState.Running,
                    host.Services.GetRequiredService<ApplicationLifecycle>().State);
                var application = host.Services.GetServices<IApplicationService>().ToArray();
                Assert.Equal(14, application.Length);
                Assert.IsType<NntpDbService>(application[0]);
                Assert.IsType<StorageServerSharedConfigurationService>(application[1]);
                Assert.IsType<CloudflareDnsReconciliationApplicationService>(application[2]);
                Assert.False(host.Services.GetRequiredService<IDnsPublicationLease>().PublishDuringStart);
                Assert.IsType<RabbitMqService>(application[3]);
                Assert.IsType<StorageCacheRequestsConsumerService>(application[4]);
                Assert.IsType<StorageVolumeHealthMonitorService>(application[5]);
                Assert.IsType<SmartMonitoringService>(application[6]);
                Assert.IsType<StorageCapacityMonitorService>(application[7]);
                Assert.IsType<VectorNNTPD.StorageService.Storage.Hot.HotArticleDatastoreService>(application[8]);
                var migration = Assert.IsType<VectorNNTPD.StorageService.Storage.Hot.HotSegmentMigrationService>(application[9]);
                Assert.Equal(1, migration.WorkerCount);
                Assert.IsType<VectorNNTPD.StorageService.Storage.Reconciliation.StorageReconciliationCoordinatorService>(application[10]);
                Assert.IsType<ImmediateAcmeReadyApplicationService>(application[11]);
                var listener = host.Services.GetRequiredService<StorageNntpListenerService>();
                Assert.Same(listener, application[12]);
                Assert.IsType<StorageServerAdvertisementPublisherService>(application[13]);
                Assert.Equal(StorageNntpListenerState.Running, listener.State);
                Assert.True(host.Services.GetRequiredService<IRabbitMqService>().IsReady);
            }
            finally
            {
                await host.StopAsync();
            }

            Assert.Equal(
                ApplicationState.Stopped,
                host.Services.GetRequiredService<ApplicationLifecycle>().State);
            Assert.Equal(
                StorageNntpListenerState.Stopped,
                host.Services.GetRequiredService<StorageNntpListenerService>().State);
        }

        [Fact]
        /// <summary>
        /// Common retains CacheFleetTopology exchange names and excludes legacy NNTPD / backfiller.storage topology types.
        /// </summary>
        public void Common_assembly_contains_shared_cache_fleet_contract_not_nntpd_topology_types()
        {
            var common = typeof(RabbitMqService).Assembly;
            Assert.Null(common.GetType("VectorNNTP.NNTPD.RabbitMq.OverviewDbTopology"));
            Assert.Null(common.GetType("VectorNNTP.NNTPD.RabbitMq.BackfillArticleRetrievalTopology"));
            Assert.Null(common.GetType("VectorNNTPD.Common.Messaging.RabbitMq.OverviewDbTopology"));
            Assert.NotNull(common.GetType("VectorNNTPD.Common.Messaging.Cache.CacheFleetTopology"));
            Assert.DoesNotContain(
                common.GetManifestResourceNames(),
                static name => name.Contains("backfiller.storage", StringComparison.OrdinalIgnoreCase));

            var cacheFleet = common.GetType("VectorNNTPD.Common.Messaging.Cache.CacheFleetTopology");
            Assert.NotNull(cacheFleet);
            Assert.Equal(
                "cache.requests",
                cacheFleet.GetField(
                    "RequestsExchangeName",
                    System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)
                    ?.GetRawConstantValue());
            Assert.Equal(
                "cache.broadcast",
                cacheFleet.GetField(
                    "BroadcastExchangeName",
                    System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)
                    ?.GetRawConstantValue());
            Assert.Null(
                cacheFleet.GetField(
                    "StorageFleetQueuePrefix",
                    System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static));
            Assert.Null(
                cacheFleet.GetMethod(
                    "BuildStorageServerFleetQueueName",
                    System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static));

            // Scan remaining const strings for the excluded topology name. Some literal
            // metadata entries throw NotSupportedException from GetRawConstantValue on
            // certain runtimes; skip those rather than assuming every IsLiteral field
            // has a retrievable constant blob.
            var topologyNames = common.GetTypes()
                .Where(static type => type.Namespace?.StartsWith(
                    "Coverlet.Core.Instrumentation",
                    StringComparison.Ordinal) != true)
                .SelectMany(static type => type.GetFields(
                    System.Reflection.BindingFlags.Public
                    | System.Reflection.BindingFlags.NonPublic
                    | System.Reflection.BindingFlags.Static
                    | System.Reflection.BindingFlags.Instance))
                .Where(static field => field.FieldType == typeof(string) && field.IsLiteral)
                .Select(static field =>
                {
                    try
                    {
                        return field.GetRawConstantValue() as string;
                    }
                    catch (NotSupportedException)
                    {
                        return null;
                    }
                })
                .Where(static value => !string.IsNullOrEmpty(value))
                .ToArray();
            Assert.DoesNotContain(topologyNames, static value => value == "backfiller.storage");
        }

        [Fact]
        /// <summary>
        /// StorageService assembly does not reference VectorNNTP.NNTPD.
        /// </summary>
        public void StorageServer_assembly_does_not_reference_NNTPD()
        {
            var referenced = typeof(StorageServerServiceCollectionExtensions).Assembly
                .GetReferencedAssemblies()
                .Select(static name => name.Name);

            Assert.DoesNotContain("VectorNNTP.NNTPD", referenced);
        }

        /// <summary>
        /// Builds a Storage test host with optional ACME/RabbitMQ replacements and configuration overlays.
        /// </summary>
        /// <param name="replaceAcme">When true, swaps ACME for ImmediateAcmeReadyApplicationService.</param>
        /// <param name="replaceRabbitMq">When true, registers FakeStorageServerRabbitMqConnectionFactory.</param>
        /// <param name="configure">Optional extra HostApplicationBuilder configuration.</param>
        /// <returns>Built host instance.</returns>
        private static IHost CreateHost(
            bool replaceAcme = true,
            bool replaceRabbitMq = true,
            Action<HostApplicationBuilder>? configure = null)
        {
            var builder = Host.CreateApplicationBuilder([]);
            var pairs = StorageServerTestOptions.CreateValidConfigurationPairs();
            var tlsPort = GetFreePort();
            pairs["StorageServer:BindPortTls"] = tlsPort.ToString();
            pairs["StorageServer:BindAddress:0"] = "*";
            builder.Configuration.AddInMemoryCollection(pairs);
            configure?.Invoke(builder);
            builder.Services.AddSingleton<ILocalIpAddressAssignee>(new FakeLocalIpAddressAssignee(assignAll: true));
            builder.Services.AddSingleton<ICloudflareDnsReconciler>(new NoOpCloudflareDnsReconciler());
            builder.ConfigureStorageServerLogging();
            builder.ConfigureStorageServerPlatformHosting();
            builder.AddStorageServerHosting();
            StorageServerTestOptions.UseTestJbodPhysicalDiskIdentity(builder.Services);
            builder.Services.AddSingleton<INntpDbConnectionFactory, FakeNntpDbConnectionFactory>();
            if (replaceRabbitMq)
            {
                builder.Services.AddSingleton<IRabbitMqConnectionFactory, FakeStorageServerRabbitMqConnectionFactory>();
            }

            if (replaceAcme)
            {
                ReplaceAcmeApplicationServiceWithImmediateReady(builder.Services);
            }

            return builder.Build();
        }

        /// <summary>
        /// Replaces AcmeCertificateApplicationService registration with ImmediateAcmeReadyApplicationService.
        /// </summary>
        /// <param name="services">Service collection after AddStorageServerHosting.</param>
        private static void ReplaceAcmeApplicationServiceWithImmediateReady(IServiceCollection services)
        {
            for (var i = 0; i < services.Count; i++)
            {
                if (services[i].ServiceType == typeof(IApplicationService)
                    && services[i].ImplementationType == typeof(AcmeCertificateApplicationService))
                {
                    services[i] = ServiceDescriptor.Singleton<IApplicationService, ImmediateAcmeReadyApplicationService>();
                }
            }
        }

        /// <summary>
        /// Reserves an ephemeral loopback TCP port for BindPortTls.
        /// </summary>
        /// <returns>Unused local TCP port.</returns>
        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }
    }
}
