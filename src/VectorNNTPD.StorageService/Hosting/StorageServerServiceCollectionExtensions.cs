using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Cloudflare;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.Acme;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Hosting.Systemd;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.NntpDb;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Reconciliation;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Hosting
{

    /// <summary>
    /// Extension methods for registering VectorNNTPD.StorageService hosting services.
    /// </summary>
    public static class StorageServerServiceCollectionExtensions
    {
        /// <summary>
        /// Adds StorageServer host services: configuration, validation, ACME/Cloudflare, RabbitMQ connectivity, and lifecycle.
        /// </summary>
        /// <remarks>
        /// Application service start order:
        /// NntpDB → nntpsharedconfig → Cloudflare DNS → RabbitMQ (connectivity) →
        /// shared cache consumer (<c>cache.{fqdn}</c> bound to requests+broadcast) →
        /// StorageVolumeHealthMonitor → SmartMonitoring → StorageCapacityMonitor →
        /// HotArticleDatastore → HotSegmentMigration → StorageReconciliation →
        /// ACME → NNTP feed listener → AdvertisementPublisher.
        /// Shutdown is that order reversed. Hot persistence uses
        /// <see cref="MemoryDumpSegmentStore"/> with the SQLite article index for startup recovery.
        /// </remarks>
        /// <param name="builder">Host application builder receiving Storage DI registrations.</param>
        /// <returns>The same <paramref name="builder"/> for chaining.</returns>
        public static HostApplicationBuilder AddStorageServerHosting(this HostApplicationBuilder builder)
        {
            ArgumentNullException.ThrowIfNull(builder);

            builder.Services.TryAddSingleton<ILocalIpAddressAssignee, NetworkInterfaceLocalIpAddressAssignee>();
            builder.Services.TryAddSingleton(TimeProvider.System);

            builder.Services
                .AddOptions<StorageServerOptions>()
                .BindConfiguration(StorageServerOptions.SectionName)
                .PostConfigure(static options =>
                {
                    if (options.BindAddress is null || options.BindAddress.Length == 0)
                    {
                        options.BindAddress = ["*"];
                    }
                    else
                    {
                        for (var i = 0; i < options.BindAddress.Length; i++)
                        {
                            options.BindAddress[i] = options.BindAddress[i]?.Trim() ?? string.Empty;
                        }
                    }
                })
                .ValidateOnStart();
            builder.Services.AddSingleton<IValidateOptions<StorageServerOptions>, StorageServerOptionsValidator>();

            builder.Services
                .AddOptions<StorageSpoolOptions>()
                .BindConfiguration(StorageSpoolOptions.SectionName)
                .ValidateOnStart();
            builder.Services.AddSingleton<IValidateOptions<StorageSpoolOptions>, StorageSpoolOptionsValidator>();

            builder.Services
                .AddOptions<StorageIndexOptions>()
                .BindConfiguration(StorageIndexOptions.SectionName)
                .ValidateDataAnnotations()
                .ValidateOnStart();
            builder.Services.TryAddSingleton<IStorageSqliteIndex>(static sp =>
            {
                var opts = sp.GetRequiredService<IOptions<StorageIndexOptions>>().Value;
                return opts.Enabled
                    ? new StorageSqliteIndex(
                        sp.GetRequiredService<IOptions<StorageIndexOptions>>(),
                        sp.GetRequiredService<IOptions<StorageServerOptions>>())
                    : new NullStorageSqliteIndex();
            });

            VectorNNTPD.Common.Hosting.RabbitMqOptionsServiceCollectionExtensions
                .AddMysqlExclusiveRabbitMqOptions(builder.Services);
            builder.Services.AddSingleton<IValidateOptions<RabbitMqOptions>, RabbitMqOptionsValidator>();
            builder.Services.AddNntpDbOptions();

            builder.Services
                .AddOptions<AcmeCloudflareOptions>()
                .Configure<IOptions<StorageServerOptions>, IConfiguration>(
                    static (acme, storage, configuration) =>
                    {
                        StorageServerAcmeCloudflareOptionsAdapter.Apply(acme, storage.Value, configuration);
                    })
                .ValidateOnStart()
                .PostConfigure(static acme =>
                {
                    AcmeCloudflareOptionsValidator.NormalizeBindAddresses(acme);
                    acme.AcmeStateDir = ApplicationLocalPath.ResolveApplicationLocalPath(
                        acme.AcmeStateDir,
                        AppContext.BaseDirectory);
                    acme.AcmeDirectoryUrl = string.Empty;
                    acme.AcmeRenewalThresholdDays = 0;
                    acme.CloudFlareZoneId = string.Empty;
                    acme.DnsSuffix = string.Empty;
                    acme.Fqdn = string.Empty;
                    acme.AcmeEmail = string.Empty;
                    acme.AcmeCertificatePassword = string.Empty;
                    acme.CloudFlareApiKey = string.Empty;
                });
            builder.Services.AddSingleton<IValidateOptions<AcmeCloudflareOptions>>(static provider =>
                new AcmeCloudflareOptionsValidator(
                    provider.GetRequiredService<ILocalIpAddressAssignee>(),
                    validateSharedDatabaseFields: false,
                    validateSharedCredentials: false));
            builder.Services.AddSingleton<IValidateOptions<AcmeCloudflareOptions>, TlsOnlyAcmeCloudflareOptionsValidator>();
            builder.Services.AddSingleton<IDnsPublicationLease, ListenerBoundDnsPublicationLease>();
            // TimeProvider and ApplicationHealth must be registered before ACME observation so the
            // watchdog can resolve them; ApplicationHealth uses Lazy<ApplicationLifecycle> to avoid a
            // cycle with the application-service graph that includes ACME.
            builder.Services.TryAddSingleton(TimeProvider.System);
            builder.Services.AddSingleton(static provider =>
                new ApplicationHealth(
                    new Lazy<ApplicationLifecycle>(provider.GetRequiredService<ApplicationLifecycle>),
                    provider.GetRequiredService<TimeProvider>()));
            builder.Services.AddSingleton<IApplicationHealth>(static provider =>
                provider.GetRequiredService<ApplicationHealth>());
            builder.Services.AddSingleton<IAcmeCertificateObservation>(static provider =>
                new AcmeCertificateWatchdog(
                    provider.GetRequiredService<ApplicationHealth>(),
                    provider.GetRequiredService<ILogger<AcmeCertificateWatchdog>>(),
                    provider.GetRequiredService<TimeProvider>()));
            builder.Services.AddAcmeCloudflareInfrastructure();

            builder.Services.TryAddSingleton<StorageServerRuntimeOptionsSource>();
            builder.Services.AddSingleton(static provider =>
                provider.GetRequiredService<StorageServerRuntimeOptionsSource>().Current);

            builder.Services.AddOptions<HostOptions>()
                .PostConfigure<IOptions<StorageServerOptions>>(static (host, options) =>
                {
                    host.ShutdownTimeout = options.Value.GracefulShutdownTimeout;
                });
            builder.Services.TryAddSingleton<IRabbitMqConnectionNameProvider>(static sp =>
                new DelegateRabbitMqConnectionNameProvider(() =>
                    RabbitMqRuntimeOptions.GetDefaultConnectionName(
                        ApplicationJsonConfiguration.EntryAssemblyName,
                        sp.GetRequiredService<IOptions<StorageServerOptions>>().Value.Fqdn)));
            builder.Services.AddRabbitMqInfrastructure();

            builder.Services.TryAddSingleton<IFileSystemCapacityProbe, DriveInfoFileSystemCapacityProbe>();
            builder.Services.TryAddSingleton<IStorageVolumeInventoryStore, SqliteStorageVolumeInventoryStore>();
            builder.Services.TryAddSingleton<StorageVolumeRegistry>();
            builder.Services.TryAddSingleton<IStorageVolumeRegistry>(static sp =>
                sp.GetRequiredService<StorageVolumeRegistry>());
            builder.Services.TryAddSingleton<IStorageDeviceDiscovery>(static sp =>
                StorageDeviceDiscoveryFactory.Create(sp.GetRequiredService<IFileSystemCapacityProbe>()));
            builder.Services.TryAddSingleton<IStorageMountInspector>(static _ =>
                StorageDeviceDiscoveryFactory.CreateMountInspector());
            builder.Services.TryAddSingleton(static sp =>
                new StorageVolumeRecoveryCoordinator(
                    sp.GetRequiredService<StorageVolumeRegistry>(),
                    sp.GetRequiredService<IStorageDeviceDiscovery>(),
                    sp.GetRequiredService<IOptions<StorageSpoolOptions>>().Value.VolumeRecoveryMaxConcurrency <= 0
                        ? 2
                        : sp.GetRequiredService<IOptions<StorageSpoolOptions>>().Value.VolumeRecoveryMaxConcurrency));
            builder.Services.TryAddSingleton<StorageVolumeProvisioning>();
            builder.Services.TryAddSingleton<StorageVolumeHealthMonitorService>();
            builder.Services.AddStorageSmartMonitoring();
            builder.Services.TryAddSingleton<StorageCapacitySnapshotState>();
            builder.Services.TryAddSingleton<IStorageCapacityReader>(static sp =>
                sp.GetRequiredService<StorageCapacitySnapshotState>());
            builder.Services.TryAddSingleton<IStorageFleetRegistry, StorageFleetRegistry>();
            builder.Services.TryAddSingleton<StorageCapacityMonitorService>();
            builder.Services.TryAddSingleton(static sp =>
            {
                var spool = sp.GetRequiredService<IOptions<StorageSpoolOptions>>().Value;
                var rwCache = spool.RWCache
                    ?? throw new InvalidOperationException("StorageServer:StorageSpool:RWCache is required.");
                var roCacheEntries = spool.ROCache ?? [];
                var cold = new List<(string VolumeId, string JbodPath)>(roCacheEntries.Length);
                for (var i = 0; i < roCacheEntries.Length; i++)
                {
                    var entry = roCacheEntries[i];
                    if (entry is null || string.IsNullOrWhiteSpace(entry.Path))
                    {
                        continue;
                    }

                    var volumeId = string.IsNullOrWhiteSpace(entry.VolumeId)
                        ? "jbod-" + i.ToString("0000")
                        : entry.VolumeId.Trim();
                    cold.Add((volumeId, Path.GetFullPath(entry.Path.Trim())));
                }

                return new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = Path.GetFullPath(rwCache.Path.Trim()),
                        LogicalMaxBytes = rwCache.MaxBytes,
                        PersistenceMode = rwCache.FlushToDiskOnPublish
                            ? MemoryDumpPersistenceMode.FlushBeforePublish
                            : MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sp.GetService<ILoggerFactory>()?.CreateLogger(typeof(MemoryDumpSegmentStore).FullName!),
                    sp.GetRequiredService<IStorageSqliteIndex>(),
                    cold);
            });
            builder.Services.TryAddSingleton<IHotArticleStore>(static sp =>
                sp.GetRequiredService<MemoryDumpSegmentStore>());
            builder.Services.TryAddSingleton<HotArticleDatastoreService>();
            builder.Services.TryAddSingleton<IJbodPhysicalDiskIdentityResolver, JbodPhysicalDiskIdentityResolver>();
            builder.Services.TryAddSingleton<IJbodMigrationDestinationHealth, JbodMigrationDestinationHealth>();
            builder.Services.TryAddSingleton<IColdJbodCapacityCoordinator, ColdJbodCapacityCoordinator>();
            builder.Services.TryAddSingleton<HotSegmentMigrationMetrics>();
            builder.Services.TryAddSingleton<HotSegmentMigrationService>();
            builder.Services
                .AddOptions<StorageReconciliationOptions>()
                .BindConfiguration(StorageReconciliationOptions.SectionName)
                .ValidateOnStart();
            builder.Services.AddSingleton<IValidateOptions<StorageReconciliationOptions>, StorageReconciliationOptionsValidator>();
            builder.Services.TryAddSingleton<StorageReconciliationCoordinatorService>();
            builder.Services.TryAddSingleton<StorageServerAdvertisementPublisherService>();
            builder.Services.TryAddSingleton<StorageCacheRequestsConsumerService>();

            builder.Services.TryAddSingleton<INntpDbConnectionFactory, MySqlNntpDbConnectionFactory>();
            builder.Services.TryAddSingleton<NntpDbService>();
            builder.Services.TryAddSingleton<StorageServerSharedConfigurationService>();
            builder.Services.TryAddSingleton<INntpSharedConfigurationCatalogue>(static provider =>
                provider.GetRequiredService<StorageServerSharedConfigurationService>());

            // Startup order: NntpDB → nntpsharedconfig → Cloudflare → RabbitMQ →
            // shared cache consumer (requests+broadcast) → VolumeHealthMonitor → SmartMonitoring →
            // CapacityMonitor → HotArticleDatastore → HotSegmentMigration → StorageReconciliation →
            // ACME → Listener → AdvertisementPublisher.
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, NntpDbService>(static provider =>
                    provider.GetRequiredService<NntpDbService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageServerSharedConfigurationService>(static provider =>
                    provider.GetRequiredService<StorageServerSharedConfigurationService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, CloudflareDnsReconciliationApplicationService>());
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, RabbitMqService>(static sp =>
                    sp.GetRequiredService<RabbitMqService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageCacheRequestsConsumerService>(static sp =>
                    sp.GetRequiredService<StorageCacheRequestsConsumerService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageVolumeHealthMonitorService>(static sp =>
                    sp.GetRequiredService<StorageVolumeHealthMonitorService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, SmartMonitoringService>(static sp =>
                    sp.GetRequiredService<SmartMonitoringService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageCapacityMonitorService>(static sp =>
                    sp.GetRequiredService<StorageCapacityMonitorService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, HotArticleDatastoreService>(static sp =>
                    sp.GetRequiredService<HotArticleDatastoreService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, HotSegmentMigrationService>(static sp =>
                    sp.GetRequiredService<HotSegmentMigrationService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageReconciliationCoordinatorService>(static sp =>
                    sp.GetRequiredService<StorageReconciliationCoordinatorService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, AcmeCertificateApplicationService>());
            builder.Services.AddSingleton(static provider =>
            {
                var dns = provider.GetRequiredService<CloudflareDnsReconciliationService>();
                return new StorageNntpListenerService(
                    provider.GetRequiredService<StorageServerRuntimeOptionsSource>(),
                    provider.GetRequiredService<Common.Networking.Certificates.ITlsCertificateContextProvider>(),
                    provider.GetRequiredService<IAcmeCertificateReadiness>(),
                    provider.GetRequiredService<ILogger<StorageNntpListenerService>>(),
                    publishAfterBind: dns.PublishAfterListenerBoundAsync,
                    hotStore: provider.GetRequiredService<IHotArticleStore>());
            });
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageNntpListenerService>(static provider =>
                    provider.GetRequiredService<StorageNntpListenerService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, StorageServerAdvertisementPublisherService>(static sp =>
                    sp.GetRequiredService<StorageServerAdvertisementPublisherService>()));

            builder.Services.AddSingleton<IApplicationLifecycleOptions>(static sp =>
                sp.GetRequiredService<IOptions<StorageServerOptions>>().Value);
            builder.Services.AddSingleton<ApplicationServiceManager>();
            builder.Services.AddSingleton<ApplicationLifecycle>(static sp => new ApplicationLifecycle(
                sp.GetRequiredService<ApplicationServiceManager>(),
                sp.GetRequiredService<IApplicationLifecycleOptions>(),
                sp.GetRequiredService<ILogger<ApplicationLifecycle>>()));
            builder.Services.AddSingleton<StorageServerHostShutdown>();

            builder.Services.TryAddSingleton<ISystemdNotifyBridge, SystemdNotifyBridge>();
            builder.Services.TryAddSingleton<ISystemdRuntime, SystemdRuntime>();

            builder.Services.AddSingleton<SystemdLifecycleNotifier>();
            builder.Services.AddHostedService(static provider =>
                provider.GetRequiredService<SystemdLifecycleNotifier>());
            builder.Services.AddHostedService<SystemdWatchdogService>();
            builder.Services.AddHostedService<StorageServerHostedService>();

            // Prometheus export is last so ambient metrics install after the application lifecycle is Running
            // and are uninstalled first on host stop.
            builder.Services.AddSingleton<IStoragePrometheusMetrics>(static provider =>
                new StoragePrometheusMetrics(ResolvePrometheusInstance(provider)));
            builder.Services.AddSingleton(static provider =>
                new PrometheusPushExporterHostedService(
                    provider.GetRequiredService<INntpSharedConfigurationCatalogue>(),
                    provider.GetRequiredService<IStoragePrometheusMetrics>(),
                    provider.GetRequiredService<MemoryDumpSegmentStore>(),
                    provider.GetRequiredService<HotSegmentMigrationMetrics>(),
                    provider.GetRequiredService<IStorageVolumeRegistry>(),
                    provider.GetRequiredService<StorageCapacitySnapshotState>(),
                    provider.GetRequiredService<ILogger<PrometheusPushExporterHostedService>>(),
                    TimeProvider.System,
                    runtimeSource: provider.GetRequiredService<StorageServerRuntimeOptionsSource>()));
            builder.Services.AddHostedService(static provider =>
                provider.GetRequiredService<PrometheusPushExporterHostedService>());

            return builder;
        }

        /// <summary>
        /// Resolves the Prometheus <c>instance</c> label: the published runtime FQDN, else the bound options FQDN,
        /// else <c>cache{ServerId:00}</c>.
        /// </summary>
        /// <param name="provider">Service provider.</param>
        /// <returns>Non-empty instance label value.</returns>
        /// <remarks>
        /// Hosted services are constructed before the application lifecycle publishes the runtime snapshot, so the
        /// generated FQDN (which needs the <c>nntpsharedconfig</c> DNS suffix) is typically unavailable here and the
        /// <c>cache{ServerId:00}</c> fallback is used.
        /// </remarks>
        private static string ResolvePrometheusInstance(IServiceProvider provider)
        {
            var source = provider.GetRequiredService<StorageServerRuntimeOptionsSource>();
            if (source.IsPublished && !string.IsNullOrWhiteSpace(source.Current.Fqdn))
            {
                return source.Current.Fqdn;
            }

            var options = provider.GetRequiredService<IOptions<StorageServerOptions>>().Value;
            var fqdn = options.Fqdn;
            if (!string.IsNullOrWhiteSpace(fqdn))
            {
                return fqdn;
            }

            return options.ServerId is { } serverId
                ? StorageServerOptions.ApplicationPrefix + serverId.ToString("00", System.Globalization.CultureInfo.InvariantCulture)
                : StorageServerOptions.ApplicationPrefix;
        }

        /// <summary>
        /// Registers Windows Service and systemd lifetime support and keeps console formatting on Serilog.
        /// </summary>
        /// <param name="builder">Host application builder.</param>
        /// <returns>The same <paramref name="builder"/> for chaining.</returns>
        /// <remarks>
        /// Also registers <c>VECTOR__*</c> environment variables and aligns
        /// <see cref="HostOptions.ShutdownTimeout"/> with <c>StorageServer:GracefulShutdownTimeout</c>
        /// when that key is present.
        /// </remarks>
        public static HostApplicationBuilder ConfigureStorageServerPlatformHosting(this HostApplicationBuilder builder)
        {
            ArgumentNullException.ThrowIfNull(builder);

            builder.Configuration.AddVectorEnvironmentVariables();

            builder.Services.AddWindowsService(options =>
            {
                options.ServiceName = ApplicationJsonConfiguration.EntryAssemblyName;
            });

            builder.Services.AddSystemd();
            RemoveObsoleteMicrosoftConsoleFormatterConfiguration(builder.Services);

            builder.Services.Configure<HostOptions>(options =>
            {
                options.BackgroundServiceExceptionBehavior = BackgroundServiceExceptionBehavior.StopHost;

                var shutdown = builder.Configuration.GetSection(StorageServerOptions.SectionName)
                    .GetValue<TimeSpan?>("GracefulShutdownTimeout");
                if (shutdown is { } timeout)
                {
                    options.ShutdownTimeout = timeout;
                }
            });

            return builder;
        }

        /// <summary>
        /// Removes Microsoft console formatter options that <c>AddSystemd()</c> may register
        /// so Serilog remains the sole console formatter.
        /// </summary>
        /// <param name="services">Service collection to scrub.</param>
        public static void RemoveObsoleteMicrosoftConsoleFormatterConfiguration(IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);

            for (var i = services.Count - 1; i >= 0; i--)
            {
                if (IsMicrosoftConsoleLoggerOptionsConfiguration(services[i]))
                {
                    services.RemoveAt(i);
                }
            }
        }

        /// <summary>
        /// Returns whether a service descriptor configures Microsoft <see cref="ConsoleLoggerOptions"/>.
        /// </summary>
        /// <param name="descriptor">Candidate DI descriptor.</param>
        /// <returns>
        /// <see langword="true"/> for <see cref="IConfigureOptions{TOptions}"/>,
        /// <see cref="IPostConfigureOptions{TOptions}"/>, or <see cref="IValidateOptions{TOptions}"/>
        /// closed over <see cref="ConsoleLoggerOptions"/>.
        /// </returns>
        public static bool IsMicrosoftConsoleLoggerOptionsConfiguration(ServiceDescriptor descriptor)
        {
            ArgumentNullException.ThrowIfNull(descriptor);

            var serviceType = descriptor.ServiceType;
            if (!serviceType.IsGenericType)
            {
                return false;
            }

            var definition = serviceType.GetGenericTypeDefinition();
            if (definition != typeof(IConfigureOptions<>)
                && definition != typeof(IPostConfigureOptions<>)
                && definition != typeof(IValidateOptions<>))
            {
                return false;
            }

            return serviceType.GenericTypeArguments[0] == typeof(ConsoleLoggerOptions);
        }
    }
}
