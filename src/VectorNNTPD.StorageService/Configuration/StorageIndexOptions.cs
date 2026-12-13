using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Persistent SQLite article/segment index options under <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// Bound from base <c>VectorNNTPD.StorageService.json</c> as <c>StorageServer:ArticleDB</c>.
    /// The database file is always <c>{StorageServer:DbDir}/ArticlesDB.sqlite</c>. There is no
    /// per-database path override on this section.
    /// </remarks>
    public sealed class StorageIndexOptions
    {
        /// <summary>JSON / options section path bound by the host.</summary>
        public const string SectionName = "StorageServer:ArticleDB";

        /// <summary>
        /// When false, the index opens in a no-op mode (tests that do not exercise durability).
        /// Base JSON enables the index under <c>StorageServer:ArticleDB</c>.
        /// </summary>
        public bool Enabled { get; set; } = true;

        /// <summary>
        /// SQLite <c>synchronous</c> pragma for WAL mode. Default <c>NORMAL</c>: committed
        /// transactions survive process crash; sudden OS/power loss can lose the last committed
        /// transaction(s) still only in the WAL (SQLite WAL+NORMAL contract). Not a substitute for
        /// segment-file durability ordering.
        /// </summary>
        public string Synchronous { get; set; } = "NORMAL";

        /// <summary>Busy timeout in milliseconds for lock contention.</summary>
        [Range(0, 600_000)]
        public int BusyTimeoutMs { get; set; } = 5_000;
    }
}
