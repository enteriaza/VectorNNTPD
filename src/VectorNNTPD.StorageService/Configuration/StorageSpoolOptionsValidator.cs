using Microsoft.Extensions.Options;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>Validates <see cref="StorageSpoolOptions"/> without requiring paths to exist.</summary>
    public sealed class StorageSpoolOptionsValidator : IValidateOptions<StorageSpoolOptions>
    {
        /// <inheritdoc />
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

            return failures.Count == 0
                ? ValidateOptionsResult.Success
                : ValidateOptionsResult.Fail(failures);
        }
    }

    /// <summary>Normalizes storage paths for duplicate detection without creating directories.</summary>
    internal static class StoragePathNormalization
    {
        /// <summary>Trims, optionally expands rooted paths, and strips trailing separators.</summary>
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
