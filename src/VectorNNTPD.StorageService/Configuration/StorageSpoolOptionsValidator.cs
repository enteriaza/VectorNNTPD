using Microsoft.Extensions.Options;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Validates <see cref="StorageSpoolOptions"/> without requiring paths to exist or be mounted.
    /// </summary>
    public sealed class StorageSpoolOptionsValidator : IValidateOptions<StorageSpoolOptions>
    {
        /// <summary>
        /// Validates RWCache/ROCache layout, monitor interval, I/O gate bounds, volume ids,
        /// RWCache≠ROCache path uniqueness, and nested migration settings.
        /// </summary>
        /// <param name="name">Options instance name; unused.</param>
        /// <param name="options">Bound spool options.</param>
        /// <returns>Success, or a failure listing each violated constraint.</returns>
        public ValidateOptionsResult Validate(string? name, StorageSpoolOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var failures = new List<string>();

            if (options.RWCache is null)
            {
                failures.Add($"{nameof(StorageSpoolOptions.RWCache)} is required.");
            }
            else
            {
                if (string.IsNullOrWhiteSpace(options.RWCache.Path))
                {
                    failures.Add($"{nameof(StorageSpoolOptions.RWCache)}.{nameof(StorageRWCacheOptions.Path)} is required.");
                }

                if (options.RWCache.MaxBytes <= 0)
                {
                    failures.Add($"{nameof(StorageSpoolOptions.RWCache)}.{nameof(StorageRWCacheOptions.MaxBytes)} must be positive.");
                }
            }

            if (options.ROCache is null || options.ROCache.Length == 0)
            {
                failures.Add($"{nameof(StorageSpoolOptions.ROCache)} must contain at least one path.");
            }
            else
            {
                var seen = new HashSet<string>(StoragePathNormalization.ComparisonComparer);
                for (var i = 0; i < options.ROCache.Length; i++)
                {
                    var entry = options.ROCache[i];
                    if (entry is null || string.IsNullOrWhiteSpace(entry.Path))
                    {
                        failures.Add($"{nameof(StorageSpoolOptions.ROCache)}[{i}].{nameof(StorageROCacheOptions.Path)} is required.");
                        continue;
                    }

                    var key = StoragePathNormalization.NormalizeForComparison(entry.Path);
                    if (!seen.Add(key))
                    {
                        failures.Add($"{nameof(StorageSpoolOptions.ROCache)} contains duplicate path '{entry.Path.Trim()}'.");
                    }
                }
            }

            if (options.MonitorInterval <= TimeSpan.Zero || options.MonitorInterval > TimeSpan.FromHours(1))
            {
                failures.Add($"{nameof(StorageSpoolOptions.MonitorInterval)} must be greater than zero and at most one hour.");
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

            if (options.ROCache is { Length: > 0 })
            {
                var seenIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                for (var i = 0; i < options.ROCache.Length; i++)
                {
                    var entry = options.ROCache[i];
                    if (entry is null || string.IsNullOrWhiteSpace(entry.VolumeId))
                    {
                        continue;
                    }

                    if (!Storage.Volumes.StorageVolumeId.TryParse(entry.VolumeId, out _))
                    {
                        failures.Add(
                            $"{nameof(StorageSpoolOptions.ROCache)}[{i}].{nameof(StorageROCacheOptions.VolumeId)} must match 'jbod-NNNN'.");
                        continue;
                    }

                    if (!seenIds.Add(entry.VolumeId.Trim()))
                    {
                        failures.Add(
                            $"{nameof(StorageSpoolOptions.ROCache)} contains duplicate VolumeId '{entry.VolumeId.Trim()}'.");
                    }
                }
            }

            if (options.RWCache is not null
                && !string.IsNullOrWhiteSpace(options.RWCache.Path)
                && options.ROCache is { Length: > 0 })
            {
                var rwKey = StoragePathNormalization.NormalizeForComparison(options.RWCache.Path);
                foreach (var entry in options.ROCache)
                {
                    if (entry is null || string.IsNullOrWhiteSpace(entry.Path))
                    {
                        continue;
                    }

                    var roKey = StoragePathNormalization.NormalizeForComparison(entry.Path);
                    if (StoragePathNormalization.ComparisonComparer.Equals(rwKey, roKey))
                    {
                        failures.Add(
                            $"{nameof(StorageSpoolOptions.RWCache)}.{nameof(StorageRWCacheOptions.Path)} must not match a {nameof(StorageSpoolOptions.ROCache)} path.");
                        break;
                    }
                }
            }

            var migration = options.RWCache?.Migration;
            if (migration is not null)
            {
                if (migration.CopyBufferBytes < 64 * 1024 || migration.CopyBufferBytes > 64 * 1024 * 1024)
                {
                    failures.Add(
                        $"{nameof(StorageSpoolOptions.RWCache)}.{nameof(StorageRWCacheOptions.Migration)}.{nameof(HotSegmentMigrationOptions.CopyBufferBytes)} must be between 64 KiB and 64 MiB.");
                }

                if (migration.PollInterval <= TimeSpan.Zero || migration.PollInterval > TimeSpan.FromHours(1))
                {
                    failures.Add(
                        $"{nameof(StorageSpoolOptions.RWCache)}.{nameof(StorageRWCacheOptions.Migration)}.{nameof(HotSegmentMigrationOptions.PollInterval)} must be greater than zero and at most one hour.");
                }

                if (migration.RetryBackoff < TimeSpan.Zero || migration.RetryBackoff > TimeSpan.FromHours(1))
                {
                    failures.Add(
                        $"{nameof(StorageSpoolOptions.RWCache)}.{nameof(StorageRWCacheOptions.Migration)}.{nameof(HotSegmentMigrationOptions.RetryBackoff)} must be between zero and one hour.");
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
        /// Path equality for duplicate detection: case-insensitive on Windows (NTFS default),
        /// ordinal on Unix so distinct case-sensitive paths are not collapsed.
        /// </summary>
        internal static StringComparer ComparisonComparer { get; } =
            OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;

        /// <summary>
        /// Trims whitespace, expands rooted paths via
        /// <see cref="Path.GetFullPath(string)"/> when possible,
        /// and strips trailing <c>/</c> and <c>\</c> separators for comparison keys.
        /// </summary>
        /// <remarks>
        /// Both slash forms are stripped on every OS so operator config that uses a trailing
        /// backslash (common in Windows examples) still matches the same location on Linux,
        /// where <see cref="Path.AltDirectorySeparatorChar"/> is not <c>\</c>.
        /// </remarks>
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
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Keep the trimmed form when the OS cannot expand the path.
            }

            // Explicit '/' and '\\' — do not rely solely on Path.*SeparatorChar (Unix Alt is '/').
            return trimmed.TrimEnd('/', '\\');
        }
    }
}
