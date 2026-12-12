using Microsoft.Extensions.Options;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Validates <see cref="StorageSpoolOptions"/> without requiring paths to exist or be mounted.
    /// </summary>
    public sealed class StorageSpoolOptionsValidator : IValidateOptions<StorageSpoolOptions>
    {
        /// <summary>
        /// Validates hot/JBOD layout, monitor interval, inventory directory, I/O gate bounds,
        /// volume ids, hot≠JBOD path uniqueness, and nested migration settings.
        /// </summary>
        /// <param name="name">Options instance name; unused.</param>
        /// <param name="options">Bound spool options.</param>
        /// <returns>Success, or a failure listing each violated constraint.</returns>
        public ValidateOptionsResult Validate(string? name, StorageSpoolOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();

            if (options.Hot is null)
            {
                failures.Add($"{nameof(StorageSpoolOptions.Hot)} is required.");
            }
            else
            {
                if (string.IsNullOrWhiteSpace(options.Hot.Directory))
                {
                    failures.Add($"{nameof(StorageSpoolOptions.Hot)}.{nameof(StorageHotSpoolOptions.Directory)} is required.");
                }

                if (options.Hot.MaxBytes <= 0)
                {
                    failures.Add($"{nameof(StorageSpoolOptions.Hot)}.{nameof(StorageHotSpoolOptions.MaxBytes)} must be positive.");
                }
            }

            if (options.Jbod is null || options.Jbod.Length == 0)
            {
                failures.Add($"{nameof(StorageSpoolOptions.Jbod)} must contain at least one path.");
            }
            else
            {
                var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                for (var i = 0; i < options.Jbod.Length; i++)
                {
                    var entry = options.Jbod[i];
                    if (entry is null || string.IsNullOrWhiteSpace(entry.Path))
                    {
                        failures.Add($"{nameof(StorageSpoolOptions.Jbod)}[{i}].{nameof(StorageJbodSpoolOptions.Path)} is required.");
                        continue;
                    }

                    var key = StoragePathNormalization.NormalizeForComparison(entry.Path);
                    if (!seen.Add(key))
                    {
                        failures.Add($"{nameof(StorageSpoolOptions.Jbod)} contains duplicate path '{entry.Path.Trim()}'.");
                    }
                }
            }

            if (options.MonitorInterval <= TimeSpan.Zero || options.MonitorInterval > TimeSpan.FromHours(1))
            {
                failures.Add($"{nameof(StorageSpoolOptions.MonitorInterval)} must be greater than zero and at most one hour.");
            }

            if (string.IsNullOrWhiteSpace(options.InventoryDirectory))
            {
                failures.Add($"{nameof(StorageSpoolOptions.InventoryDirectory)} is required.");
            }

            if (options.VolumeIoMaxOutstanding < 1 || options.VolumeIoMaxOutstanding > 4096)
            {
                failures.Add($"{nameof(StorageSpoolOptions.VolumeIoMaxOutstanding)} must be between 1 and 4096.");
            }

            if (options.VolumeIoRecoveringMaxOutstanding < 1
                || options.VolumeIoRecoveringMaxOutstanding > options.VolumeIoMaxOutstanding)
            {
                failures.Add(
                    $"{nameof(StorageSpoolOptions.VolumeIoRecoveringMaxOutstanding)} must be between 1 and {nameof(StorageSpoolOptions.VolumeIoMaxOutstanding)}.");
            }

            if (options.VolumeTransientFailureThreshold < 1 || options.VolumeTransientFailureThreshold > 100)
            {
                failures.Add($"{nameof(StorageSpoolOptions.VolumeTransientFailureThreshold)} must be between 1 and 100.");
            }

            if (options.ControllerCorrelatedLossThreshold < 2 || options.ControllerCorrelatedLossThreshold > 64)
            {
                failures.Add($"{nameof(StorageSpoolOptions.ControllerCorrelatedLossThreshold)} must be between 2 and 64.");
            }

            if (options.VolumeRecoveryMaxConcurrency < 1 || options.VolumeRecoveryMaxConcurrency > 64)
            {
                failures.Add($"{nameof(StorageSpoolOptions.VolumeRecoveryMaxConcurrency)} must be between 1 and 64.");
            }

            if (options.Jbod is { Length: > 0 })
            {
                var seenIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                for (var i = 0; i < options.Jbod.Length; i++)
                {
                    var entry = options.Jbod[i];
                    if (entry is null || string.IsNullOrWhiteSpace(entry.VolumeId))
                    {
                        continue;
                    }

                    if (!Storage.Volumes.StorageVolumeId.TryParse(entry.VolumeId, out _))
                    {
                        failures.Add(
                            $"{nameof(StorageSpoolOptions.Jbod)}[{i}].{nameof(StorageJbodSpoolOptions.VolumeId)} must match 'jbod-NNNN'.");
                        continue;
                    }

                    if (!seenIds.Add(entry.VolumeId.Trim()))
                    {
                        failures.Add(
                            $"{nameof(StorageSpoolOptions.Jbod)} contains duplicate VolumeId '{entry.VolumeId.Trim()}'.");
                    }
                }
            }

            if (options.Hot is not null
                && !string.IsNullOrWhiteSpace(options.Hot.Directory)
                && options.Jbod is { Length: > 0 })
            {
                var hotKey = StoragePathNormalization.NormalizeForComparison(options.Hot.Directory);
                foreach (var entry in options.Jbod)
                {
                    if (entry is null || string.IsNullOrWhiteSpace(entry.Path))
                    {
                        continue;
                    }

                    var jbodKey = StoragePathNormalization.NormalizeForComparison(entry.Path);
                    if (string.Equals(hotKey, jbodKey, StringComparison.OrdinalIgnoreCase))
                    {
                        failures.Add(
                            $"{nameof(StorageSpoolOptions.Hot)}.{nameof(StorageHotSpoolOptions.Directory)} must not match a {nameof(StorageSpoolOptions.Jbod)} path.");
                        break;
                    }
                }
            }

            var migration = options.Hot?.Migration;
            if (migration is not null)
            {
                if (migration.CopyBufferBytes < 64 * 1024 || migration.CopyBufferBytes > 64 * 1024 * 1024)
                {
                    failures.Add(
                        $"{nameof(StorageSpoolOptions.Hot)}.{nameof(StorageHotSpoolOptions.Migration)}.{nameof(HotSegmentMigrationOptions.CopyBufferBytes)} must be between 64 KiB and 64 MiB.");
                }

                if (migration.PollInterval <= TimeSpan.Zero || migration.PollInterval > TimeSpan.FromHours(1))
                {
                    failures.Add(
                        $"{nameof(StorageSpoolOptions.Hot)}.{nameof(StorageHotSpoolOptions.Migration)}.{nameof(HotSegmentMigrationOptions.PollInterval)} must be greater than zero and at most one hour.");
                }

                if (migration.RetryBackoff < TimeSpan.Zero || migration.RetryBackoff > TimeSpan.FromHours(1))
                {
                    failures.Add(
                        $"{nameof(StorageSpoolOptions.Hot)}.{nameof(StorageHotSpoolOptions.Migration)}.{nameof(HotSegmentMigrationOptions.RetryBackoff)} must be between zero and one hour.");
                }
            }

            return failures.Count == 0
                ? ValidateOptionsResult.Success
                : ValidateOptionsResult.Fail(failures);
        }
    }

    /// <summary>Normalizes storage paths for duplicate detection without creating directories.</summary>
    internal static class StoragePathNormalization
    {
        /// <summary>
        /// Trims whitespace, expands rooted paths via
        /// <see cref="Path.GetFullPath(string)"/> when possible,
        /// and strips trailing directory separators for case-insensitive comparison keys.
        /// </summary>
        /// <param name="path">Non-empty candidate path.</param>
        /// <returns>Comparison key; keeps the trimmed form when the OS cannot expand the path.</returns>
        internal static string NormalizeForComparison(string path)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(path);
            var trimmed = path.Trim();
            try
            {
                if (Path.IsPathRooted(trimmed))
                {
                    trimmed = Path.GetFullPath(trimmed);
                }
            }
            catch (Exception)
            {
                // Keep the trimmed form when the OS cannot expand the path.
            }

            return trimmed.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        }
    }
}
