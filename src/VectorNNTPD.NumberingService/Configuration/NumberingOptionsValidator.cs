using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Configuration
{
    /// <summary>
    /// Validates <see cref="NumberingOptions"/> before recovery and allocation.
    /// Failures are accumulated and returned; this validator does not throw for invalid settings.
    /// </summary>
    public sealed class NumberingOptionsValidator : IValidateOptions<NumberingOptions>
    {
        /// <inheritdoc />
        /// <exception cref="ArgumentNullException"><paramref name="options"/> is null.</exception>
        public ValidateOptionsResult Validate(string? name, NumberingOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();
            try
            {
                _ = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
            }
            catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
            {
                failures.Add("Numbering:DataDirectory is invalid.");
            }

            if (options.RangeSizeOrdinary < 1
                || options.RangeSizeModerate < options.RangeSizeOrdinary
                || options.RangeSizeBusy < options.RangeSizeModerate
                || options.RangeSizeVeryBusy < options.RangeSizeBusy)
            {
                failures.Add("Numbering range sizes must be positive and non-decreasing.");
            }

            if (options.RangeReplenishThreshold < 1 || options.RangeReplenishThreshold >= options.RangeSizeOrdinary)
            {
                failures.Add("Numbering:RangeReplenishThreshold must be positive and less than RangeSizeOrdinary.");
            }

            if (options.AllocatorPartitionCount is < 1 or > 4096 || options.CheckpointPartitionCount is < 1 or > 4096)
            {
                failures.Add("Numbering partition counts must be 1 through 4096.");
            }

            if (options.CheckpointIntervalMs < 1 || options.CheckpointCompactionIntervalMs < 1)
            {
                failures.Add("Numbering checkpoint interval and compaction interval must be positive.");
            }

            if (options.IdentityRetention < TimeSpan.Zero)
            {
                failures.Add("Numbering:IdentityRetention cannot be negative.");
            }
            else if (options.IdentityRetention > TimeSpan.Zero)
            {
                failures.Add("Numbering:IdentityRetention must be 00:00:00. Finite membership expiry is unsafe while OverviewDB catalogue membership and replay have no proven bound.");
            }

            if (options.BloomFilterMemoryBytes < 8 || options.BloomFilterMemoryBytes / 8 > Array.MaxLength)
            {
                failures.Add("Numbering:BloomFilterMemoryBytes must be at least 8 and fit in the Bloom bit array.");
            }

            if (options.BloomFilterFalsePositiveRate is <= 0 or >= 1)
            {
                failures.Add("Numbering:BloomFilterFalsePositiveRate must be between 0 and 1.");
            }

            if (options.MembershipCleanupBatchSize < 1)
            {
                failures.Add("Numbering:MembershipCleanupBatchSize must be at least 1.");
            }

            if (options.PublishConfirmWindow is < 1 or > 128)
            {
                failures.Add("Numbering:PublishConfirmWindow must be 1 through 128.");
            }

            if (options.PublishConfirmTimeout is null || options.PublishConfirmTimeout <= TimeSpan.Zero)
            {
                failures.Add("Numbering:PublishConfirmTimeout is required.");
            }

            if (options.PublicationTombstoneLimit is null or < 1)
            {
                failures.Add("Numbering:PublicationTombstoneLimit is required.");
            }

            if (options.MaxNmibBodyBytes is null or < NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength
                || options.MaxNmobBodyBytes is null or < NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength
                || options.MaxNmcbBodyBytes is null or < NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength)
            {
                failures.Add("Numbering batch body maxima are required.");
            }

            if (options.MaxBatchRecords < 1 || options.BatchLingerMs < 0)
            {
                failures.Add("Numbering batch record and linger settings are invalid.");
            }

            if (options.Prefetch < 1 || options.MaxInFlight < 1 || options.LeaseSeconds < 1 || options.CallbackBacklogLimit < 1)
            {
                failures.Add("Numbering prefetch, in-flight, lease, and callback backlog settings must be positive.");
            }

            HostLoggingValidation.AppendFailures(
                options.Logging ?? new HostLoggingOptions(),
                "Numbering:Logging",
                failures);

            return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
        }
    }
}
