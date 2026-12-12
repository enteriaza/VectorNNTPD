using Microsoft.Extensions.Options;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Validates <see cref="StorageSmartOptions"/> intervals, thresholds, and retention.
    /// </summary>
    public sealed class StorageSmartOptionsValidator : IValidateOptions<StorageSmartOptions>
    {
        /// <summary>
        /// Validates monitoring/collection timeouts, concurrency, retention, temperature and wear
        /// thresholds, transport backoff, and ATA pending-sector ordering.
        /// </summary>
        /// <param name="name">Options instance name; unused.</param>
        /// <param name="options">Bound SMART options.</param>
        /// <returns>Success, or a failure listing each violated constraint.</returns>
        public ValidateOptionsResult Validate(string? name, StorageSmartOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();

            if (options.MonitoringInterval <= TimeSpan.Zero || options.MonitoringInterval > TimeSpan.FromHours(24))
            {
                failures.Add($"{nameof(StorageSmartOptions.MonitoringInterval)} must be in (0, 24h].");
            }

            if (options.DeviceCollectionTimeout <= TimeSpan.Zero || options.DeviceCollectionTimeout > TimeSpan.FromMinutes(5))
            {
                failures.Add($"{nameof(StorageSmartOptions.DeviceCollectionTimeout)} must be in (0, 5m].");
            }

            if (options.MaxConcurrentCollections < 1 || options.MaxConcurrentCollections > 32)
            {
                failures.Add($"{nameof(StorageSmartOptions.MaxConcurrentCollections)} must be between 1 and 32.");
            }

            if (options.ObservationRetentionDays < 30 || options.ObservationRetentionDays > 3660)
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.ObservationRetentionDays)} must be between 30 and 3660.");
            }

            if (options.WarningTemperatureCelsius < 0 || options.WarningTemperatureCelsius > 120)
            {
                failures.Add($"{nameof(StorageSmartOptions.WarningTemperatureCelsius)} must be between 0 and 120.");
            }

            if (options.TemperatureWarningHysteresisCelsius < 0
                || options.TemperatureWarningHysteresisCelsius > options.WarningTemperatureCelsius)
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.TemperatureWarningHysteresisCelsius)} must be between 0 and {nameof(StorageSmartOptions.WarningTemperatureCelsius)}.");
            }

            if (options.CriticalTemperatureCelsius < options.WarningTemperatureCelsius
                || options.CriticalTemperatureCelsius > 130)
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.CriticalTemperatureCelsius)} must be >= warning and <= 130.");
            }

            if (options.TransportFailureBackoffInitial <= TimeSpan.Zero
                || options.TransportFailureBackoffInitial > TimeSpan.FromHours(1))
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.TransportFailureBackoffInitial)} must be in (0, 1h].");
            }

            if (options.TransportFailureBackoffMaximum < options.TransportFailureBackoffInitial
                || options.TransportFailureBackoffMaximum > TimeSpan.FromHours(6))
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.TransportFailureBackoffMaximum)} must be >= initial and <= 6h.");
            }

            if (options.NvmePercentageUsedWarning < 1 || options.NvmePercentageUsedWarning > 100)
            {
                failures.Add($"{nameof(StorageSmartOptions.NvmePercentageUsedWarning)} must be 1–100.");
            }

            if (options.NvmePercentageUsedCritical < options.NvmePercentageUsedWarning
                || options.NvmePercentageUsedCritical > 100)
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.NvmePercentageUsedCritical)} must be >= warning and <= 100.");
            }

            if (options.PendingSectorCriticalThreshold < options.PendingSectorWarningThreshold)
            {
                failures.Add(
                    $"{nameof(StorageSmartOptions.PendingSectorCriticalThreshold)} must be >= warning threshold.");
            }

            return failures.Count == 0
                ? ValidateOptionsResult.Success
                : ValidateOptionsResult.Fail(failures);
        }
    }
}
