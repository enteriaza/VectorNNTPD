using Microsoft.Extensions.Options;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>Validates <see cref="BackFillerIcmpProbeOptions"/>.</summary>
    internal sealed class BackFillerIcmpProbeOptionsValidator : IValidateOptions<BackFillerIcmpProbeOptions>
    {
        /// <inheritdoc />
        public ValidateOptionsResult Validate(string? name, BackFillerIcmpProbeOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();
            if (options.IntervalSeconds is < BackFillerIcmpProbeOptions.MinimumIntervalSeconds
                or > BackFillerIcmpProbeOptions.MaximumIntervalSeconds)
            {
                failures.Add(
                    $"{nameof(BackFillerIcmpProbeOptions.IntervalSeconds)} must be between " +
                    $"{BackFillerIcmpProbeOptions.MinimumIntervalSeconds} and " +
                    $"{BackFillerIcmpProbeOptions.MaximumIntervalSeconds}.");
            }

            if (options.TimeoutMilliseconds is < BackFillerIcmpProbeOptions.MinimumTimeoutMilliseconds
                or > BackFillerIcmpProbeOptions.MaximumTimeoutMilliseconds)
            {
                failures.Add(
                    $"{nameof(BackFillerIcmpProbeOptions.TimeoutMilliseconds)} must be between " +
                    $"{BackFillerIcmpProbeOptions.MinimumTimeoutMilliseconds} and " +
                    $"{BackFillerIcmpProbeOptions.MaximumTimeoutMilliseconds}.");
            }

            return failures.Count == 0
                ? ValidateOptionsResult.Success
                : ValidateOptionsResult.Fail(failures);
        }
    }
}
