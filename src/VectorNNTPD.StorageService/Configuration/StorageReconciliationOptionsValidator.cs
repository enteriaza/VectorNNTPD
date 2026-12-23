using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Startup validator for <see cref="StorageReconciliationOptions"/> (paths need not exist).
    /// </summary>
    public sealed class StorageReconciliationOptionsValidator : IValidateOptions<StorageReconciliationOptions>
    {
        /// <summary>
        /// Validates progress file name, non-negative pacing/backoff values, and transient-failure threshold.
        /// </summary>
        /// <param name="name">Options instance name; unused.</param>
        /// <param name="options">Bound reconciliation options.</param>
        /// <returns>Success, or a failure listing each violated constraint.</returns>
        public ValidateOptionsResult Validate(string? name, StorageReconciliationOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();

            if (string.IsNullOrWhiteSpace(options.ProgressFileName))
            {
                failures.Add($"{nameof(StorageReconciliationOptions.ProgressFileName)} is required.");
            }
            else
            {
                try
                {
                    _ = StorageRelativePath.RequireSingleRelativeSegment(options.ProgressFileName);
                }
                catch (ArgumentException)
                {
                    failures.Add($"{nameof(StorageReconciliationOptions.ProgressFileName)} must be a single file name within {nameof(StorageReconciliationOptions.ProgressDirectory)}.");
                }
            }

            if (options.MaxBytesPerSecond < 0)
            {
                failures.Add($"{nameof(StorageReconciliationOptions.MaxBytesPerSecond)} must be >= 0.");
            }

            if (options.PauseBetweenFiles < TimeSpan.Zero)
            {
                failures.Add($"{nameof(StorageReconciliationOptions.PauseBetweenFiles)} must be >= 0.");
            }

            if (options.UnavailableBackoff < TimeSpan.Zero)
            {
                failures.Add($"{nameof(StorageReconciliationOptions.UnavailableBackoff)} must be >= 0.");
            }

            if (options.TransientFailureThreshold < 1)
            {
                failures.Add($"{nameof(StorageReconciliationOptions.TransientFailureThreshold)} must be >= 1.");
            }

            return failures.Count == 0
                ? ValidateOptionsResult.Success
                : ValidateOptionsResult.Fail(failures);
        }
    }
}
