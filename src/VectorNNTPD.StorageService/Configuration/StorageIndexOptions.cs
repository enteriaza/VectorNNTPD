using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Persistent SQLite article/segment index options under <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// The database file is always <c>{StorageServer:DbDir}/ArticlesDB.sqlite</c>. There is no
    /// per-database path override on this section.
    /// </remarks>
    public sealed class StorageIndexOptions
    {
        /// <summary>JSON / options section name bound by the host.</summary>
        public const string SectionName = "StorageIndex";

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
