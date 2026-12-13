namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Outcome of a best-effort NNTP shutdown notification (<c>400</c>) on a Storage feed session.
    /// </summary>
    internal enum StorageShutdownNotifyResult
    {
        /// <summary>A complete <c>400</c> response line was flushed through the session response writer.</summary>
        Written = 0,

        /// <summary>Another notify attempt is in progress or already finished for this session.</summary>
        AlreadyAttempted = 1,

        /// <summary>
        /// No safe write was possible (no writer, budget expired, connection failed, or write fault).
        /// Force-close should follow.
        /// </summary>
        Skipped = 2,
    }
}
