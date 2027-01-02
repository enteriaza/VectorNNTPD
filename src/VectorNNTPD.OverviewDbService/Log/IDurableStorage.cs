namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>
    /// Platform durability operations used by the append log.
    /// </summary>
    public interface IDurableStorage
    {
        /// <summary>
        /// Flushes file data to stable storage.
        /// </summary>
        /// <param name="stream">Open segment stream.</param>
        void FlushFile(FileStream stream);

        /// <summary>
        /// Flushes the directory entry for a newly created or replaced name.
        /// </summary>
        /// <param name="directory">Directory that contains the segment.</param>
        void FlushDirectory(string directory);
    }
}
