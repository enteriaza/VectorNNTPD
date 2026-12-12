using System.Text.Json;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Crash-safe authoritative volume inventory persisted off the managed disks.
    /// </summary>
    /// <remarks>
    /// Writes use temp-file + atomic rename. A partially written update never becomes authoritative.
    /// The inventory must not live solely on a JBOD volume it describes.
    /// </remarks>
    public interface IStorageVolumeInventoryStore
    {
        /// <summary>Loads the inventory, creating an empty document when absent.</summary>
        StorageVolumeInventoryDocument Load();

        /// <summary>Atomically replaces the inventory document.</summary>
        void Save(StorageVolumeInventoryDocument document);

        /// <summary>Resolved inventory file path.</summary>
        string InventoryFilePath { get; }
    }

    /// <summary>File-backed <see cref="IStorageVolumeInventoryStore"/>.</summary>
    public sealed class FileStorageVolumeInventoryStore : IStorageVolumeInventoryStore
    {
        /// <summary>Resolved inventory directory (not on JBOD).</summary>
        private readonly string _directory;
        /// <summary>Authoritative volumes.json path.</summary>
        private readonly string _filePath;
        /// <summary>Serializes load/save.</summary>
        private readonly Lock _sync = new();

        /// <summary>Creates a store under <see cref="StorageSpoolOptions.InventoryDirectory"/>.</summary>
        public FileStorageVolumeInventoryStore(IOptions<StorageSpoolOptions> options)
        {
            ArgumentNullException.ThrowIfNull(options);
            var configured = options.Value.InventoryDirectory?.Trim();
            if (string.IsNullOrWhiteSpace(configured))
            {
                configured = StorageSpoolOptions.DefaultInventoryDirectory;
            }

            _directory = Path.IsPathRooted(configured)
                ? Path.GetFullPath(configured)
                : Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, configured));
            _filePath = Path.Combine(_directory, "volumes.json");
        }

        /// <summary>Test constructor with an explicit directory.</summary>
        internal FileStorageVolumeInventoryStore(string directory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(directory);
            _directory = Path.GetFullPath(directory);
            _filePath = Path.Combine(_directory, "volumes.json");
        }

        /// <inheritdoc />
        public string InventoryFilePath => _filePath;

        /// <inheritdoc />
        public StorageVolumeInventoryDocument Load()
        {
            lock (_sync)
            {
                if (!File.Exists(_filePath))
                {
                    return new StorageVolumeInventoryDocument
                    {
                        Version = 1,
                        UpdatedAtUtc = DateTimeOffset.UtcNow,
                        Volumes = [],
                    };
                }

                var bytes = File.ReadAllBytes(_filePath);
                var document = JsonSerializer.Deserialize<StorageVolumeInventoryDocument>(
                    bytes,
                    StorageVolumeInventoryJson.Options);
                if (document is null)
                {
                    throw new InvalidDataException($"Inventory file '{_filePath}' deserialized to null.");
                }

                document.Volumes ??= [];
                return document;
            }
        }

        /// <inheritdoc />
        public void Save(StorageVolumeInventoryDocument document)
        {
            ArgumentNullException.ThrowIfNull(document);
            document.UpdatedAtUtc = DateTimeOffset.UtcNow;
            document.Version = document.Version <= 0 ? 1 : document.Version;
            document.Volumes ??= [];

            lock (_sync)
            {
                Directory.CreateDirectory(_directory);
                var payload = JsonSerializer.SerializeToUtf8Bytes(document, StorageVolumeInventoryJson.Options);
                var tempPath = _filePath + "." + Guid.NewGuid().ToString("N") + ".tmp";
                try
                {
                    File.WriteAllBytes(tempPath, payload);
                    File.Move(tempPath, _filePath, overwrite: true);
                }
                finally
                {
                    if (File.Exists(tempPath))
                    {
                        try
                        {
                            File.Delete(tempPath);
                        }
                        catch (Exception)
                        {
                        }
                    }
                }
            }
        }
    }
}
