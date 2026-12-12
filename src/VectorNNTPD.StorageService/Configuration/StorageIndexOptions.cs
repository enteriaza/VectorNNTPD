using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Persistent SQLite article/segment index options under <see cref="SectionName"/>.
    /// </summary>
    public sealed class StorageIndexOptions
    {
        /// <summary>JSON / options section name bound by the host.</summary>
        public const string SectionName = "StorageIndex";

        /// <summary>Default index directory name under the application base directory.</summary>
        public const string DefaultDirectory = "storage-index";

        /// <summary>Default SQLite database file name within <see cref="Directory"/>.</summary>
        public const string DefaultFileName = "articles.db";

        /// <summary>
        /// Gets or sets the directory for the SQLite database (system volume; not a JBOD disk).
        /// Relative paths resolve against <see cref="AppContext.BaseDirectory"/>.
        /// </summary>
        [Required]
        public string Directory { get; set; } = DefaultDirectory;

        /// <summary>Gets or sets the SQLite database file name within <see cref="Directory"/>.</summary>
        [Required]
        public string FileName { get; set; } = DefaultFileName;

        /// <summary>
        /// When false, the index opens in a no-op mode (tests that do not exercise durability).
        /// Production and Development enable the index.
        /// </summary>
        public bool Enabled { get; set; } = true;

        /// <summary>
        /// SQLite <c>synchronous</c> pragma for WAL mode. Default <c>NORMAL</c>: durable across
        /// process crash with WAL; not a substitute for segment-file durability ordering.
        /// </summary>
        public string Synchronous { get; set; } = "NORMAL";

        /// <summary>Busy timeout in milliseconds for lock contention.</summary>
        [Range(0, 600_000)]
        public int BusyTimeoutMs { get; set; } = 5_000;
    }
}
