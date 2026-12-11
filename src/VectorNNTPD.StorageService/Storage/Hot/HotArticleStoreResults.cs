namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>Outcome of publishing an article into the hot datastore.</summary>
    public enum HotArticlePublishStatus
    {
        /// <summary>Article was written and atomically published.</summary>
        Published = 0,

        /// <summary>An article with the same hashed id already existed; bytes were not rewritten.</summary>
        AlreadyExists = 1,

        /// <summary>Article exceeded the maximum permitted size.</summary>
        TooLarge = 2,

        /// <summary>Write or publish failed.</summary>
        Failed = 3,

        /// <summary>Operation was cancelled.</summary>
        Cancelled = 4,

        /// <summary>Datastore is not ready for ingestion.</summary>
        Unavailable = 5,
    }

    /// <summary>Result of a hot publish attempt.</summary>
    /// <param name="Status">Terminal status.</param>
    /// <param name="AbsolutePath">Segment locator (`seg:{id}@{offset}+{len}`) when Published or AlreadyExists.</param>
    /// <param name="ByteCount">Article byte length when known.</param>
    /// <param name="Detail">Non-secret diagnostic detail.</param>
    public readonly record struct HotArticlePublishResult(
        HotArticlePublishStatus Status,
        string? AbsolutePath,
        long ByteCount,
        string? Detail);

    /// <summary>Outcome of opening an article for sequential read.</summary>
    public enum HotArticleOpenStatus
    {
        /// <summary>Article stream is open.</summary>
        Found = 0,

        /// <summary>No published article for the hashed id.</summary>
        NotFound = 1,

        /// <summary>Datastore unavailable.</summary>
        Unavailable = 2,
    }

    /// <summary>Read-open result. Caller owns <see cref="Stream"/> when found.</summary>
    /// <param name="Status">Open outcome.</param>
    /// <param name="Stream">Readable payload stream when found; caller owns disposal.</param>
    /// <param name="AbsolutePath">Segment locator when found; not a per-article filesystem path.</param>
    public readonly record struct HotArticleOpenResult(
        HotArticleOpenStatus Status,
        Stream? Stream,
        string? AbsolutePath);
}
