namespace VectorNNTPD.ReaderService.Session.Commands
{
    /// <summary>Source-generated log messages for ARTICLE/HEAD/BODY/STAT BackFiller retrieval.</summary>
    internal static partial class ArticleRetrievalLogMessages
    {
        [LoggerMessage(
            EventId = 2610,
            Level = LogLevel.Warning,
            Message = "Article retrieval transfer unavailable ({Outcome}): {Detail}")]
        public static partial void TransferUnavailable(ILogger logger, string Outcome, string? Detail);

        [LoggerMessage(
            EventId = 2611,
            Level = LogLevel.Warning,
            Message = "Storage NNTP article fetch failed for {Fqdn}:{ListenerPort} request {RequestId}")]
        public static partial void StorageNntpFetchFailed(ILogger logger, Exception ex, string Fqdn, int ListenerPort, Guid RequestId);

        [LoggerMessage(
            EventId = 2612,
            Level = LogLevel.Warning,
            Message = "Storage NNTP article fetch unsuccessful ({Kind}): {Detail}")]
        public static partial void StorageNntpFetchUnsuccessful(ILogger logger, string Kind, string? Detail);

        [LoggerMessage(
            EventId = 2613,
            Level = LogLevel.Warning,
            Message = "Fetched ArticleRecord identity mismatch: {Detail}")]
        public static partial void IdentityMismatch(ILogger logger, string? Detail);

        [LoggerMessage(
            EventId = 2614,
            Level = LogLevel.Debug,
            Message = "BackFiller article ingest not admitted ({Result}) for {MessageId}")]
        public static partial void IngestNotAdmitted(ILogger logger, string Result, string MessageId);

        [LoggerMessage(
            EventId = 2615,
            Level = LogLevel.Warning,
            Message = "BackFiller article ingest failed after successful retrieval")]
        public static partial void IngestFailed(ILogger logger, Exception ex);

        [LoggerMessage(
            EventId = 2616,
            Level = LogLevel.Debug,
            Message = "Storage article lookup {Outcome} articleId={ArticleId} requestId={RequestId}")]
        public static partial void StorageLookupCompleted(
            ILogger logger,
            string Outcome,
            string ArticleId,
            Guid RequestId);

        [LoggerMessage(
            EventId = 2617,
            Level = LogLevel.Debug,
            Message = "Storage candidate selected articleId={ArticleId} requestId={RequestId} serverId={ServerId} attempt={Attempt}")]
        public static partial void StorageCandidateSelected(
            ILogger logger,
            string ArticleId,
            Guid RequestId,
            int ServerId,
            int Attempt);

        [LoggerMessage(
            EventId = 2618,
            Level = LogLevel.Debug,
            Message = "Storage candidate failed articleId={ArticleId} requestId={RequestId} serverId={ServerId} attempt={Attempt} kind={Kind} acceptedDataBytes={AcceptedDataBytes} failoverEligible={FailoverEligible}")]
        public static partial void StorageCandidateFailed(
            ILogger logger,
            string ArticleId,
            Guid RequestId,
            int ServerId,
            int Attempt,
            string Kind,
            int AcceptedDataBytes,
            bool FailoverEligible);

        [LoggerMessage(
            EventId = 2619,
            Level = LogLevel.Debug,
            Message = "Storage candidate exhausted articleId={ArticleId} requestId={RequestId} attempt={Attempt}")]
        public static partial void StorageCandidateExhausted(
            ILogger logger,
            string ArticleId,
            Guid RequestId,
            int Attempt);

        [LoggerMessage(
            EventId = 2858,
            Level = LogLevel.Warning,
            Message = "BackFiller NNTP article fetch failed for {Fqdn}:{ListenerPort} request {RequestId}")]
        public static partial void BackFillerNntpFetchFailed(
            ILogger logger,
            Exception ex,
            string Fqdn,
            int ListenerPort,
            Guid RequestId);

        [LoggerMessage(
            EventId = 2859,
            Level = LogLevel.Warning,
            Message = "BackFiller NNTP article fetch unsuccessful ({Kind}): {Detail}")]
        public static partial void BackFillerNntpFetchUnsuccessful(ILogger logger, string Kind, string? Detail);

        /// <summary>
        /// Article Work Success was confirmed, but CacheListener collection returned NotFound (for example retention
        /// expiry) or an identity mismatch. The customer receives temporary, not NotFound.
        /// </summary>
        /// <param name="logger">Destination logger.</param>
        /// <param name="Kind">Fetch kind string (typically <c>NotFound</c>).</param>
        /// <param name="Detail">Diagnostic text without article payload.</param>
        [LoggerMessage(
            EventId = 2860,
            Level = LogLevel.Warning,
            Message = "BackFiller NNTP post-Success collection failed ({Kind}): {Detail}; answering temporary")]
        public static partial void BackFillerNntpPostSuccessCollectionFailed(ILogger logger, string Kind, string? Detail);

        /// <summary>
        /// The fixed BackFiller retrieval budget elapsed while the customer was still connected.
        /// </summary>
        /// <remarks>
        /// Before Success the command answers <c>430</c>; after Success it answers <c>400</c>. Distinct from
        /// customer disconnect and shutdown, which are not logged here.
        /// </remarks>
        /// <param name="logger">Destination logger.</param>
        /// <param name="Stage"><c>ArticleWorkLookup</c> or <c>BackFillerNntpFetch</c>.</param>
        /// <param name="MessageId">Requested Message-ID.</param>
        /// <param name="RequestId">Article Work request id; empty when expiry happened before a Success.</param>
        /// <param name="ElapsedMs">Monotonic time since the retrieval started.</param>
        /// <param name="LimitMs">The hard limit in milliseconds.</param>
        /// <param name="CustomerStatus"><c>not-found</c> or <c>temporary</c>.</param>
        [LoggerMessage(
            EventId = 2845,
            Level = LogLevel.Warning,
            Message = "BackFiller retrieval deadline expired at {Stage} (messageId={MessageId}, requestId={RequestId}, elapsedMs={ElapsedMs}, limitMs={LimitMs}); answering {CustomerStatus}")]
        public static partial void RetrievalDeadlineExpired(
            ILogger logger,
            string Stage,
            string MessageId,
            Guid RequestId,
            long ElapsedMs,
            long LimitMs,
            string CustomerStatus);
    }
}
