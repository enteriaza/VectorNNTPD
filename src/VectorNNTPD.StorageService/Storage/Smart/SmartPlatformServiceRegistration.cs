using System.Runtime.InteropServices;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart.Linux;
using VectorNNTPD.StorageService.Storage.Smart.Windows;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Registers SMART monitoring services for the current OS.</summary>
    public static class SmartPlatformServiceRegistration
    {
        /// <summary>Adds SMART options, platform discovery/transport, collector, and monitor.</summary>
        public static IServiceCollection AddStorageSmartMonitoring(this IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);

            services.AddOptions<StorageSmartOptions>()
                .BindConfiguration(StorageSmartOptions.SectionName)
                .ValidateOnStart();
            services.AddSingleton<IValidateOptions<StorageSmartOptions>, StorageSmartOptionsValidator>();

            services.TryAddSingleton<SmartHealthEvaluator>();
            services.TryAddSingleton<ISmartObservationStore, SqliteSmartObservationStore>();
            services.TryAddSingleton<SmartVolumeHealthPolicy>();
            services.TryAddSingleton<ISmartDeviceCollector, SmartDeviceCollector>();
            services.TryAddSingleton<SmartMonitoringService>();

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                services.TryAddSingleton<ISmartCommandTransport, LinuxSmartCommandTransport>();
                services.TryAddSingleton<ISmartDeviceDiscovery, LinuxSmartDeviceDiscovery>();
            }
            else if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                services.TryAddSingleton<ISmartCommandTransport, WindowsSmartCommandTransport>();
                services.TryAddSingleton<ISmartDeviceDiscovery, WindowsSmartDeviceDiscovery>();
            }
            else
            {
                services.TryAddSingleton<ISmartCommandTransport, UnsupportedSmartCommandTransport>();
                services.TryAddSingleton<ISmartDeviceDiscovery, EmptySmartDeviceDiscovery>();
            }

            return services;
        }
    }

    /// <summary>Empty discovery for unsupported OS platforms.</summary>
    internal sealed class EmptySmartDeviceDiscovery : ISmartDeviceDiscovery
    {
        /// <inheritdoc />
        public string PlatformName => "unsupported";

        /// <inheritdoc />
        public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken) => [];
    }

    /// <summary>Transport that reports pass-through unsupported.</summary>
    internal sealed class UnsupportedSmartCommandTransport : ISmartCommandTransport
    {
        /// <inheritdoc />
        public Task<SmartTransportResponse> AtaSmartReadDataAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(Unsupported());

        /// <inheritdoc />
        public Task<SmartTransportResponse> AtaSmartReadThresholdsAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(Unsupported());

        /// <inheritdoc />
        public Task<SmartAtaReturnStatusResponse> AtaSmartReturnStatusAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(new SmartAtaReturnStatusResponse(
                SmartCollectionStatus.PassThroughUnsupported,
                0,
                0,
                "Platform unsupported."));

        /// <inheritdoc />
        public Task<SmartTransportResponse> NvmeSmartHealthLogAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(Unsupported());

        /// <summary>Returns a PassThroughUnsupported transport response.</summary>
        /// <returns>Unsupported response with empty payload.</returns>
        private static SmartTransportResponse Unsupported() =>
            new(SmartCollectionStatus.PassThroughUnsupported, [], "Platform unsupported.");
    }
}
