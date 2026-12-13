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
    /// <param name="AbsolutePath">
    /// Segment locator (<c>seg:{id}@{offset}+{len}</c>) when
    /// <see cref="HotArticlePublishStatus.Published"/> or
    /// <see cref="HotArticlePublishStatus.AlreadyExists"/>; otherwise <see langword="null"/>.
    /// Not a per-article filesystem path.
    /// </param>
    /// <param name="ByteCount">Article byte length when known; otherwise zero.</param>
    /// <param name="Detail">Non-secret diagnostic detail; never credentials or article payloads.</param>
    public readonly record struct HotArticlePublishResult(
        HotArticlePublishStatus Status,
        string? AbsolutePath,
        long ByteCount,
        string? Detail);

    /// <summary>Outcome of opening an article for sequential read.</summary>
    /// <remarks>
    /// Unified across RAM-resident, published hot, and published cold locations.
    /// Callers must not treat <see cref="Unavailable"/> (temporary) or
    /// <see cref="StorageError"/> (I/O) as a durable miss.
    /// Volume-registry / IoGate Failed state does not itself produce these statuses;
    /// they arise from store readiness or the article's own path open failure.
    /// </remarks>
    public enum HotArticleOpenStatus
    {
        /// <summary>Article stream is open (RAM, hot disk, or cold disk).</summary>
        Found = 0,

        /// <summary>No article for the hashed id in the in-memory published index.</summary>
        NotFound = 1,

        /// <summary>
        /// Temporarily unavailable: store not ready, or a cold-tier path/volume fault that may recover.
        /// </summary>
        Unavailable = 2,

        /// <summary>
        /// Storage I/O failed while resolving an indexed article (for example a missing hot segment file).
        /// Distinct from <see cref="NotFound"/>.
        /// </summary>
        StorageError = 3,
    }

    /// <summary>Read-open result. Caller owns <see cref="Stream"/> when found.</summary>
    /// <param name="Status">Open outcome.</param>
    /// <param name="Stream">
    /// Readable <see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/> stream when
    /// <see cref="HotArticleOpenStatus.Found"/>; caller owns disposal. Otherwise <see langword="null"/>.
    /// </param>
    /// <param name="AbsolutePath">Segment locator when found; not a per-article filesystem path.</param>
    /// <param name="Tier">
    /// Tier that served a <see cref="HotArticleOpenStatus.Found"/> read, as one of the
    /// <c>StoragePrometheusTiers</c> constants (<c>ram</c>, <c>rwcache</c>, <c>rocache</c>); otherwise
    /// <see langword="null"/>. Diagnostic label only; callers must not branch protocol behavior on it.
    /// </param>
    public readonly record struct HotArticleOpenResult(
        HotArticleOpenStatus Status,
        Stream? Stream,
        string? AbsolutePath,
        string? Tier = null);
}
