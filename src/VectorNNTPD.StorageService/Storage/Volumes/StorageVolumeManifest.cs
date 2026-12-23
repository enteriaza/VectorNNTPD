using System.Text.Json;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Optional on-filesystem volume manifest (validation aid; inventory remains authoritative).
    /// </summary>
    public static class StorageVolumeManifest
    {
        /// <summary>Relative manifest file name under the volume root.</summary>
        public const string FileName = ".vectornntp-volume.json";

        /// <summary>Attempts to read a manifest from <paramref name="volumeRoot"/>.</summary>
        public static bool TryRead(string volumeRoot, out StorageVolumeManifestDocument? document, out string? error)
        {
            document = null;
            error = null;
            try
            {
                var path = StorageRelativePath.CombineUnder(volumeRoot, FileName);
                if (!File.Exists(path))
                {
                    error = "manifest-missing";
                    return false;
                }

                var bytes = File.ReadAllBytes(path);
                document = JsonSerializer.Deserialize<StorageVolumeManifestDocument>(
                    bytes,
                    StorageVolumeInventoryJson.Options);
                if (document is null)
                {
                    error = "manifest-null";
                    return false;
                }

                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or JsonException)
            {
                error = ex.GetType().Name;
                return false;
            }
        }

        /// <summary>
        /// Writes a manifest after explicit provisioning. Not used during normal startup.
        /// </summary>
        public static void Write(string volumeRoot, StorageVolumeManifestDocument document)
        {
            ArgumentNullException.ThrowIfNull(document);
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeRoot);
            Directory.CreateDirectory(volumeRoot);
            var path = StorageRelativePath.CombineUnder(volumeRoot, FileName);
            var bytes = JsonSerializer.SerializeToUtf8Bytes(document, StorageVolumeInventoryJson.Options);
            var temp = path + ".tmp";
            File.WriteAllBytes(temp, bytes);
            File.Move(temp, path, overwrite: true);
        }

        /// <summary>Validates manifest against inventory expectations.</summary>
        public static bool MatchesInventory(
            StorageVolumeManifestDocument manifest,
            StorageVolumeRuntime runtime,
            out string? error)
        {
            ArgumentNullException.ThrowIfNull(manifest);
            ArgumentNullException.ThrowIfNull(runtime);
            error = null;
            if (!string.Equals(manifest.VolumeId, runtime.VolumeId.Value, StringComparison.OrdinalIgnoreCase))
            {
                error = "manifest VolumeId mismatch";
                return false;
            }

            if (manifest.Generation != runtime.Generation)
            {
                error = "manifest generation mismatch";
                return false;
            }

            if (runtime.ExpectedWwn is not null
                && !string.Equals(Normalize(manifest.Wwn), runtime.ExpectedWwn, StringComparison.Ordinal))
            {
                error = "manifest WWN mismatch";
                return false;
            }

            if (runtime.ExpectedFilesystemUuid is not null
                && !string.Equals(
                    Normalize(manifest.FilesystemUuid),
                    runtime.ExpectedFilesystemUuid,
                    StringComparison.Ordinal))
            {
                error = "manifest filesystem UUID mismatch";
                return false;
            }

            return true;
        }

        /// <summary>Trims and lowercases identity strings; empty becomes null.</summary>
        /// <param name="value">Raw identity text.</param>
        /// <returns>Normalized text, or null when blank.</returns>
        private static string? Normalize(string? value) =>
            string.IsNullOrWhiteSpace(value) ? null : value.Trim().ToLowerInvariant();
    }
}
