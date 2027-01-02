using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Console;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Heartbeat;
using VectorNNTPD.NumberingService.Callbacks;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Diagnostics.Prometheus;
using VectorNNTPD.NumberingService.Hosting.Systemd;
using VectorNNTPD.NumberingService.NntpDb;
using VectorNNTPD.NumberingService.Simulator;

namespace VectorNNTPD.NumberingService.Hosting
{
    /// <summary>Registers NumberingService hosting.</summary>
    internal static class NumberingServiceCollectionExtensions
    {
        /// <summary>Adds configuration, MySQL, RabbitMQ, checkpoints, runtime, and optional simulator.</summary>
        /// <param name="builder">Generic Host builder that already has logging and JSON configuration.</param>
        /// <param name="simulatorOnly">
        /// When <see langword="true"/>, starts <see cref="OverviewDbSimulator"/> instead of
        /// <see cref="NumberingRuntime"/> and publishes the heartbeat without a runtime source.
        /// </param>
        /// <returns>The same builder after numbering services and the Common lifecycle stack are registered.</returns>
        /// <remarks>
        /// Application-service start order is NntpDB, shared numbering configuration, RabbitMQ, Redis,
        /// then either the simulator or <see cref="NumberingRuntime"/>, then the heartbeat publisher.
        /// The production catalogue is <see cref="NumberingCatalogue"/>.
        /// </remarks>
        internal static HostApplicationBuilder AddNumberingHosting(this HostApplicationBuilder builder, bool simulatorOnly)
        {
            builder.Configuration.AddVectorEnvironmentVariables();
            builder.Services.AddOptions<NumberingOptions>().BindConfiguration(NumberingOptions.SectionName).ValidateOnStart();
            builder.Services.AddSingleton<IValidateOptions<NumberingOptions>, NumberingOptionsValidator>();
            builder.Services.AddOptions<SimulatorOptions>().BindConfiguration(SimulatorOptions.SectionName).ValidateOnStart();
            builder.Services.AddSingleton<IValidateOptions<SimulatorOptions>, SimulatorOptionsValidator>();

            RabbitMqOptionsServiceCollectionExtensions.AddMysqlExclusiveRabbitMqOptions(builder.Services);
            builder.Services.AddSingleton<IValidateOptions<RabbitMqOptions>, RabbitMqOptionsValidator>();
            NntpDbServiceCollectionExtensions.AddNntpDbOptions(builder.Services);

            builder.Services.TryAddSingleton<IRabbitMqConnectionNameProvider>(_ =>
                new DelegateRabbitMqConnectionNameProvider(() =>
                    RabbitMqRuntimeOptions.GetDefaultConnectionName(
                        ApplicationJsonConfiguration.EntryAssemblyName,
                        Environment.MachineName)));
            // Client properties (application, application_version, connected_at, machine, os_version,
            // platform, process_id, runtime) and ClientProvidedName are applied by Common
            // RabbitMqClientConnectionFactory. NumberingService has no ServerId/FQDN, so the
            // connection name uses the machine name, matching OverviewDbService.
            RabbitMqServiceCollectionExtensions.AddRabbitMqInfrastructure(builder.Services);
            RedisServiceCollectionExtensions.AddRedisInfrastructure(builder.Services);

            builder.Services.TryAddSingleton<INntpDbConnectionFactory, MySqlNntpDbConnectionFactory>();
            builder.Services.TryAddSingleton<NntpDbService>();
            builder.Services.AddSingleton<NumberingSharedConfigurationService>();
            builder.Services.AddSingleton<NumberingMetrics>();
            builder.Services.AddSingleton<SimulatorMetrics>();
            builder.Services.AddSingleton<INumberingCatalogue>(sp =>
            {
                var options = sp.GetRequiredService<IOptions<NumberingOptions>>().Value;
                var directory = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
                return new NumberingCatalogue(sp.GetRequiredService<NntpDbService>(), directory);
            });
            builder.Services.AddSingleton(sp =>
            {
                var options = sp.GetRequiredService<IOptions<NumberingOptions>>().Value;
                var directory = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
                return new MembershipIndex(
                    directory,
                    options.IdentityRetention,
                    options.BloomFilterMemoryBytes,
                    options.BloomFilterFalsePositiveRate,
                    options.MembershipCleanupBatchSize,
                    TimeProvider.System,
                    sp.GetRequiredService<NumberingMetrics>());
            });
            builder.Services.AddSingleton(sp =>
            {
                var options = sp.GetRequiredService<IOptions<NumberingOptions>>().Value;
                var directory = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
                return new NumberingCheckpointStore(directory, options.CheckpointPartitionCount);
            });
            builder.Services.AddSingleton(sp =>
            {
                var options = sp.GetRequiredService<IOptions<NumberingOptions>>().Value;
                return new NumberingAllocator(
                    sp.GetRequiredService<INumberingCatalogue>(),
                    options,
                    TimeProvider.System,
                    sp.GetRequiredService<MembershipIndex>(),
                    sp.GetRequiredService<NumberingMetrics>(),
                    sp.GetRequiredService<ILogger<NumberingAllocator>>());
            });
            builder.Services.AddSingleton(sp => new NumberingCallbackApplier(
                sp.GetRequiredService<NumberingAllocator>(),
                sp.GetRequiredService<MembershipIndex>()));
            builder.Services.AddSingleton<NumberingRuntime>();
            builder.Services.AddSingleton(sp =>
            {
                var options = sp.GetRequiredService<IOptions<SimulatorOptions>>().Value;
                var directory = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
                return new SimulatorStore(directory);
            });
            builder.Services.AddSingleton<OverviewDbSimulator>();
            builder.Services.AddSingleton(sp => new NumberingHeartbeatService(
                sp.GetRequiredService<IRedisService>(),
                sp.GetRequiredService<ILogger<NumberingHeartbeatService>>(),
                simulatorOnly ? null : sp.GetRequiredService<NumberingRuntime>(),
                metrics: sp.GetRequiredService<NumberingMetrics>()));

            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, NntpDbService>(sp => sp.GetRequiredService<NntpDbService>()));
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, NumberingSharedConfigurationService>(sp => sp.GetRequiredService<NumberingSharedConfigurationService>()));
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, RabbitMqService>(sp => sp.GetRequiredService<RabbitMqService>()));
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, RedisService>(sp => sp.GetRequiredService<RedisService>()));
            if (simulatorOnly)
            {
                builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, OverviewDbSimulator>(sp => sp.GetRequiredService<OverviewDbSimulator>()));
            }
            else
            {
                builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, NumberingRuntime>(sp => sp.GetRequiredService<NumberingRuntime>()));
            }

            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IApplicationService, NumberingHeartbeatService>(sp => sp.GetRequiredService<NumberingHeartbeatService>()));

            builder.Services.AddSingleton<IApplicationLifecycleOptions>(sp => sp.GetRequiredService<IOptions<NumberingOptions>>().Value);
            builder.Services.AddSingleton<ApplicationServiceManager>();
            builder.Services.AddSingleton(sp => new ApplicationLifecycle(
                sp.GetRequiredService<ApplicationServiceManager>(),
                sp.GetRequiredService<IApplicationLifecycleOptions>(),
                sp.GetRequiredService<ILogger<ApplicationLifecycle>>()));
            builder.Services.AddSingleton<NumberingHostShutdown>();
            builder.Services.AddSingleton<IApplicationHealth, ApplicationHealth>();
            builder.Services.TryAddSingleton<ISystemdNotifyBridge, SystemdNotifyBridge>();
            builder.Services.TryAddSingleton<ISystemdRuntime, SystemdRuntime>();

            // Register systemd lifecycle notifier before the main hosted service so it is
            // constructed and subscribed before application startup transitions occur.
            builder.Services.AddSingleton<SystemdLifecycleNotifier>();
            builder.Services.AddHostedService(static sp => sp.GetRequiredService<SystemdLifecycleNotifier>());
            builder.Services.AddHostedService<SystemdWatchdogService>();
            builder.Services.AddHostedService<NumberingHostedService>();
            builder.Services.AddSingleton(static _ => new NumberingPrometheusMetrics(Environment.MachineName));
            builder.Services.AddSingleton(provider =>
                new PrometheusPushExporterHostedService(
                    provider.GetRequiredService<NumberingSharedConfigurationService>(),
                    provider.GetRequiredService<NumberingPrometheusMetrics>(),
                    provider.GetRequiredService<NumberingMetrics>(),
                    provider.GetRequiredService<ILogger<PrometheusPushExporterHostedService>>(),
                    simulatorOnly ? null : provider.GetRequiredService<NumberingRuntime>(),
                    provider.GetRequiredService<MembershipIndex>()));
            builder.Services.AddHostedService(static provider =>
                provider.GetRequiredService<PrometheusPushExporterHostedService>());
            return builder;
        }

        /// <summary>
        /// Configures Windows Service and Linux systemd hosting without preventing interactive console execution.
        /// </summary>
        /// <param name="builder">The host application builder.</param>
        /// <returns>The same <paramref name="builder"/> instance.</returns>
        /// <remarks>
        /// <c>AddSystemd()</c> activates systemd lifetime and notify support only when the process is a systemd
        /// service or <c>NOTIFY_SOCKET</c> is set. Console formatter options registered by <c>AddSystemd()</c>
        /// are removed because Serilog owns console output. Signal handling remains with the Generic Host.
        /// </remarks>
        internal static HostApplicationBuilder ConfigureNumberingPlatformHosting(this HostApplicationBuilder builder)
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

                var shutdown = builder.Configuration.GetSection(NumberingOptions.SectionName)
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
        internal static void RemoveObsoleteMicrosoftConsoleFormatterConfiguration(IServiceCollection services)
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
        internal static bool IsMicrosoftConsoleLoggerOptionsConfiguration(ServiceDescriptor descriptor)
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
