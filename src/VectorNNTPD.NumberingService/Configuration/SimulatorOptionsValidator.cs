using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Configuration
{
    /// <summary>
    /// Validates development <see cref="SimulatorOptions"/>.
    /// Failures are accumulated and returned; this validator does not throw for invalid settings.
    /// </summary>
    /// <remarks>
    /// Delay and failure-injection flags are not range-checked here.
    /// </remarks>
    public sealed class SimulatorOptionsValidator : IValidateOptions<SimulatorOptions>
    {
        /// <inheritdoc />
        /// <exception cref="ArgumentNullException"><paramref name="options"/> is null.</exception>
        public ValidateOptionsResult Validate(string? name, SimulatorOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();
            try
            {
                _ = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
            }
            catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
            {
                failures.Add("OverviewDbSimulator:DataDirectory is invalid.");
            }

            if (options.MaxConcurrentProcessing < 1 || options.Prefetch < 1)
            {
                failures.Add("OverviewDbSimulator concurrency and prefetch must be positive.");
            }

            if (options.PublishConfirmTimeout is null || options.PublishConfirmTimeout <= TimeSpan.Zero)
            {
                failures.Add("OverviewDbSimulator:PublishConfirmTimeout is required.");
            }

            if (options.PublicationTombstoneLimit is null or < 1)
            {
                failures.Add("OverviewDbSimulator:PublicationTombstoneLimit is required.");
            }

            if (options.MaxNmobBodyBytes is null or < NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength
                || options.MaxNmcbBodyBytes is null or < NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength)
            {
                failures.Add("OverviewDbSimulator batch body maxima are required.");
            }

            if (options.MaxBatchRecords < 1 || options.BatchLingerMs < 0)
            {
                failures.Add("OverviewDbSimulator batch record and linger settings are invalid.");
            }

            return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
        }
    }
}
