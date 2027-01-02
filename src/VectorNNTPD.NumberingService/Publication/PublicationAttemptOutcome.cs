namespace VectorNNTPD.NumberingService.Publication
{
    /// <summary>Terminal outcomes of one publication attempt.</summary>
    /// <remarks>
    /// An attempt leaves active outstanding state only once. A late confirm after timeout or channel retirement cannot
    /// change a previously settled <see cref="Uncertain"/> outcome.
    /// </remarks>
    internal enum PublicationAttemptStatus
    {
        /// <summary>Positive confirm, no matching return, known successful, while still active.</summary>
        Succeeded = 1,

        /// <summary>Mandatory return or negative confirm processed while the attempt was active.</summary>
        Failed = 2,

        /// <summary>Timeout, channel loss, or otherwise unknown outcome.</summary>
        Uncertain = 3,
    }

    /// <summary>Result of one serialized publication-attempt transition.</summary>
    /// <param name="PublisherChannelGeneration">Local publisher-channel generation.</param>
    /// <param name="PublishSequence">Channel-local publish sequence.</param>
    /// <param name="Status">Terminal status.</param>
    /// <param name="LogicalPublication">Caller-owned logical publication identity.</param>
    internal readonly record struct PublicationAttemptOutcome(
        long PublisherChannelGeneration,
        ulong PublishSequence,
        PublicationAttemptStatus Status,
        object LogicalPublication);
}
