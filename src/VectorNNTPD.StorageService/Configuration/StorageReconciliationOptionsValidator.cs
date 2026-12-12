using Microsoft.Extensions.Options;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>Validates <see cref="StorageReconciliationOptions"/>.</summary>
    public sealed class StorageReconciliationOptionsValidator : IValidateOptions<StorageReconciliationOptions>
    {
        /// <inheritdoc />
        public ValidateOptionsResult Validate(string? name, StorageReconciliationOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();

            if (string.IsNullOrWhiteSpace(options.ProgressFileName))
            {
                failures.Add($"{nameof(StorageReconciliationOptions.ProgressFileName)} is required.");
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
