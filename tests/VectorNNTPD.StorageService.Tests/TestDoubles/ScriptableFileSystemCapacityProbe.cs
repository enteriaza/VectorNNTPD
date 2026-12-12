using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>Scriptable filesystem capacity for cold 80% policy tests.</summary>
    internal sealed class ScriptableFileSystemCapacityProbe : IFileSystemCapacityProbe
    {
        /// <summary>
        /// Exposes Available for test assertions and scripting.
        /// </summary>
        public bool Available { get; set; } = true;

        /// <summary>
        /// Exposes TotalBytes for test assertions and scripting.
        /// </summary>
        public long TotalBytes { get; set; } = 1_000_000_000;

        /// <summary>
        /// Exposes AvailableBytes for test assertions and scripting.
        /// </summary>
        public long AvailableBytes { get; set; } = 1_000_000_000;

        /// <summary>
        /// Exposes Error for test assertions and scripting.
        /// </summary>
        public string? Error { get; set; }

        /// <inheritdoc />
        public FileSystemCapacity Probe(string path)
        {
            if (!Available)
            {
                return new FileSystemCapacity(
                    path,
                    Available: false,
                    0,
                    0,
                    0,
                    string.Empty,
                    Error ?? "scripted-unavailable");
            }

            var used = TotalBytes >= AvailableBytes ? TotalBytes - AvailableBytes : 0;
            return new FileSystemCapacity(
                path,
                Available: true,
                TotalBytes,
                AvailableBytes,
                used,
                "scripted-volume",
                null);
        }
    }
}