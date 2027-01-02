using System.Buffers.Binary;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>
    /// Non-invasive snapshot of a SQLite WAL index. Reads <c>*-shm</c> without issuing a checkpoint.
    /// </summary>
    /// <param name="MxFrame">Highest WAL frame currently in the index.</param>
    /// <param name="BackfilledFrames">Frames already copied into the main database.</param>
    /// <param name="PageSize">Database page size recorded in the WAL index.</param>
    internal readonly record struct SqliteWalIndexSnapshot(uint MxFrame, uint BackfilledFrames, ushort PageSize)
    {
        /// <summary>Gets frames that have not yet been copied into the main database.</summary>
        internal uint RemainingFrames => MxFrame >= BackfilledFrames ? MxFrame - BackfilledFrames : 0;

        /// <summary>
        /// Reads the WAL-index header from <paramref name="databasePath"/> + <c>-shm</c>.
        /// Returns <see langword="false"/> when the SHM file is absent or a torn header cannot be read.
        /// </summary>
        /// <param name="databasePath">Path to the SQLite main database file.</param>
        /// <param name="snapshot">The observed WAL-index counters when the read succeeds.</param>
        /// <returns><see langword="true"/> when a consistent snapshot was read.</returns>
        internal static bool TryRead(string databasePath, out SqliteWalIndexSnapshot snapshot)
        {
            snapshot = default;
            var shmPath = databasePath + "-shm";
            if (!File.Exists(shmPath))
            {
                return false;
            }

            Span<byte> buffer = stackalloc byte[136];
            for (var attempt = 0; attempt < 8; attempt++)
            {
                try
                {
                    using var stream = new FileStream(shmPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
                    if (stream.Length < buffer.Length)
                    {
                        return false;
                    }

                    var read = stream.Read(buffer);
                    if (read < buffer.Length)
                    {
                        continue;
                    }
                }
                catch (IOException)
                {
                    continue;
                }

                var firstMx = BinaryPrimitives.ReadUInt32LittleEndian(buffer.Slice(16, 4));
                var secondMx = BinaryPrimitives.ReadUInt32LittleEndian(buffer.Slice(64, 4));
                var firstPage = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(14, 2));
                var secondPage = BinaryPrimitives.ReadUInt16LittleEndian(buffer.Slice(62, 2));
                if (firstMx != secondMx || firstPage != secondPage || firstPage == 0)
                {
                    continue;
                }

                var backfilled = BinaryPrimitives.ReadUInt32LittleEndian(buffer.Slice(96, 4));
                snapshot = new SqliteWalIndexSnapshot(firstMx, backfilled, firstPage);
                return true;
            }

            return false;
        }
    }
}
