using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Membership;

using VectorNNTPD.OverviewDbService.NntpDb;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Registers OverviewDB host services: configuration, MySQL placement, store ownership,
    /// membership listener, RabbitMQ numbering consume, optional RabbitMQ logging, and the Common lifecycle.
    /// </summary>
    /// <remarks>
    /// Membership start order: NntpDB → placement catalogue → RabbitMQ → OverviewStore → locator shards → locator listener → membership listener → NMOB consumer.
    /// Group-less Message-ID lookup is registered as an in-process API. It is not an NNTP command.
    /// RabbitMQ is required because numbered catalogue ingest consumes NumberingService NMOB.
    /// Optional RabbitMQ logging remains gated by <c>OverviewDb:Logging:RabbitMQ:Enabled</c>.
    /// OverviewDB does not declare <c>overviewdb.queue</c>. Shutdown is that order reversed. systemd and health checks are not registered.
    /// </remarks>
    internal static class OverviewDbServiceCollectionExtensions
    {
        /// <summary>Adds OverviewDB hosting, membership listener, optional RabbitMQ logging, and the Common lifecycle stack.</summary>
        /// <param name="builder">Host application builder receiving OverviewDB DI registrations.</param>
        /// <returns>The same <paramref name="builder"/> for chaining.</returns>
        public static HostApplicationBuilder AddOverviewDbHosting(this HostApplicationBuilder builder)
        {
            ArgumentNullException.ThrowIfNull(builder);

            builder.Configuration.AddVectorEnvironmentVariables();

            builder.Services
                .AddOptions<OverviewDbOptions>()
                .BindConfiguration(OverviewDbOptions.SectionName)
                .ValidateOnStart();
            builder.Services.AddSingleton<IValidateOptions<OverviewDbOptions>, OverviewDbOptionsValidator>();

            RabbitMqOptionsServiceCollectionExtensions.AddMysqlExclusiveRabbitMqOptions(builder.Services);
            builder.Services.AddSingleton<IValidateOptions<RabbitMqOptions>, RabbitMqOptionsValidator>();
            NntpDbServiceCollectionExtensions.AddNntpDbOptions(builder.Services);

            builder.Services.AddOptions<HostOptions>()
                .PostConfigure<IOptions<OverviewDbOptions>>(static (host, options) =>
                {
                    host.ShutdownTimeout = options.Value.GracefulShutdownTimeout;
                });

            builder.Services.TryAddSingleton<IRabbitMqConnectionNameProvider>(static _ =>
                new DelegateRabbitMqConnectionNameProvider(static () =>
                    RabbitMqRuntimeOptions.GetDefaultConnectionName(
                        ApplicationJsonConfiguration.EntryAssemblyName,
                        Environment.MachineName)));
            RabbitMqServiceCollectionExtensions.AddRabbitMqInfrastructure(builder.Services);

            builder.Services.TryAddSingleton<INntpDbConnectionFactory, MySqlNntpDbConnectionFactory>();
            builder.Services.TryAddSingleton<NntpDbService>();
            builder.Services.TryAddSingleton<IOverviewDbPlacementCatalogue>(static provider =>
            {
                var options = provider.GetRequiredService<IOptions<OverviewDbOptions>>().Value;
                if (options.ServerId is not int serverId)
                {
                    throw new InvalidOperationException("OverviewDb:ServerId is required.");
                }

                return new MySqlOverviewDbPlacementCatalogue(
                    provider.GetRequiredService<NntpDbService>(),
                    serverId);
            });
            builder.Services.TryAddSingleton<OverviewDbPlacementCatalogueService>();
            builder.Services.TryAddSingleton<OverviewDbSharedConfigurationService>();
            builder.Services.TryAddSingleton<INntpSharedConfigurationCatalogue>(static provider =>
                provider.GetRequiredService<OverviewDbSharedConfigurationService>());
            builder.Services.TryAddSingleton<OverviewDbRabbitMqConnectionObserver>();

            builder.Services.AddSingleton<OverviewStoreHolder>();
            builder.Services.AddSingleton<OverviewStoreApplicationService>();
            builder.Services.AddSingleton<LocatorShardHost>();
            builder.Services.AddSingleton<LocatorShardApplicationService>();
            builder.Services.AddSingleton(static _ => new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)));
            builder.Services.AddSingleton(static _ => new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10)));
            builder.Services.AddSingleton<OverviewLocatorPublisher>(static sp =>
                new OverviewLocatorPublisher(
                    sp.GetRequiredService<IOverviewDbPlacementCatalogue>(),
                    sp.GetRequiredService<LocatorShardHost>(),
                    sp.GetRequiredService<OverviewLocatorRpcClient>(),
                    sp.GetRequiredService<ILogger<OverviewLocatorPublisher>>()));
            builder.Services.AddSingleton<IOverviewLocatorPublisher>(static sp =>
                sp.GetRequiredService<OverviewLocatorPublisher>());
            builder.Services.AddSingleton<OverviewMessageIdLookup>(static sp =>
                new OverviewMessageIdLookup(
                    sp.GetRequiredService<IOverviewDbPlacementCatalogue>(),
                    sp.GetRequiredService<LocatorShardHost>(),
                    sp.GetRequiredService<OverviewLocatorRpcClient>(),
                    sp.GetRequiredService<OverviewStoreHolder>(),
                    sp.GetRequiredService<OverviewMembershipRpcClient>(),
                    sp.GetRequiredService<ILogger<OverviewMessageIdLookup>>()));
            builder.Services.AddSingleton<IOverviewMessageIdLookup>(static sp =>
                sp.GetRequiredService<OverviewMessageIdLookup>());
            builder.Services.AddSingleton<OverviewLocatorRebuild>(static sp =>
                new OverviewLocatorRebuild(
                    sp.GetRequiredService<IOverviewDbPlacementCatalogue>(),
                    sp.GetRequiredService<LocatorShardHost>(),
                    sp.GetRequiredService<OverviewStoreHolder>(),
                    sp.GetRequiredService<OverviewLocatorRpcClient>(),
                    sp.GetRequiredService<IOptions<OverviewDbOptions>>(),
                    sp.GetRequiredService<ILogger<OverviewLocatorRebuild>>()));
            builder.Services.AddSingleton<IOverviewLocatorRebuild>(static sp =>
                sp.GetRequiredService<OverviewLocatorRebuild>());
            builder.Services.AddSingleton<OverviewLocatorRebuildOperatorService>();
            builder.Services.AddSingleton<OverviewLocatorMovement>(static sp =>
                new OverviewLocatorMovement(
                    sp.GetRequiredService<IOverviewDbPlacementCatalogue>(),
                    sp.GetRequiredService<LocatorShardHost>(),
                    sp.GetRequiredService<OverviewLocatorRpcClient>(),
                    sp.GetRequiredService<IOptions<OverviewDbOptions>>(),
                    sp.GetRequiredService<ILogger<OverviewLocatorMovement>>()));
            builder.Services.AddSingleton<IOverviewLocatorMovement>(static sp =>
                sp.GetRequiredService<OverviewLocatorMovement>());
            builder.Services.AddSingleton<OverviewLocatorMovementOperatorService>();
            builder.Services.AddSingleton<OverviewLocatorListenerService>();
            builder.Services.AddSingleton<OverviewMembershipListenerService>();
            builder.Services.AddSingleton<OverviewDbNumberingConsumerService>();

            builder.Services.TryAddSingleton<OverviewDbOptionalRabbitMqLoggingService>();

            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, NntpDbService>(static sp =>
                    sp.GetRequiredService<NntpDbService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewDbPlacementCatalogueService>(static sp =>
                    sp.GetRequiredService<OverviewDbPlacementCatalogueService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewDbOptionalRabbitMqLoggingService>(static sp =>
                    sp.GetRequiredService<OverviewDbOptionalRabbitMqLoggingService>()));

            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewStoreApplicationService>(static sp =>
                    sp.GetRequiredService<OverviewStoreApplicationService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, LocatorShardApplicationService>(static sp =>
                    sp.GetRequiredService<LocatorShardApplicationService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewLocatorRebuildOperatorService>(static sp =>
                    sp.GetRequiredService<OverviewLocatorRebuildOperatorService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewLocatorListenerService>(static sp =>
                    sp.GetRequiredService<OverviewLocatorListenerService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewLocatorMovementOperatorService>(static sp =>
                    sp.GetRequiredService<OverviewLocatorMovementOperatorService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewMembershipListenerService>(static sp =>
                    sp.GetRequiredService<OverviewMembershipListenerService>()));
            builder.Services.TryAddEnumerable(
                ServiceDescriptor.Singleton<IApplicationService, OverviewDbNumberingConsumerService>(static sp =>
                    sp.GetRequiredService<OverviewDbNumberingConsumerService>()));

            builder.Services.AddSingleton<IApplicationLifecycleOptions>(static sp =>
                sp.GetRequiredService<IOptions<OverviewDbOptions>>().Value);
            builder.Services.AddSingleton<ApplicationServiceManager>();
            builder.Services.AddSingleton<ApplicationLifecycle>(static sp => new ApplicationLifecycle(
                sp.GetRequiredService<ApplicationServiceManager>(),
                sp.GetRequiredService<IApplicationLifecycleOptions>(),
                sp.GetRequiredService<ILogger<ApplicationLifecycle>>()));
            builder.Services.AddSingleton<OverviewDbHostShutdown>();
            builder.Services.AddHostedService<OverviewDbHostedService>();

            return builder;
        }
    }
}
