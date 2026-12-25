namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Durable publisher-side publication state of one frozen newsgroup membership.
    /// </summary>
    /// <remarks>
    /// Transitions are append-only. A frozen partition, generation, article number, or
    /// producer sequence is never rewritten to a different value. Stale generation fails
    /// closed and leaves the original assignment in place.
    /// </remarks>
    internal enum OverviewJournalMembershipState : byte
    {
        /// <summary>The frozen target exists; the writable tail has not been resolved.</summary>
        Unresolved = 0,

        /// <summary>Partition, server, newsgroup identity, and generation are frozen.</summary>
        Resolved = 1,

        /// <summary>The partition producer sequence is frozen. The article number may still be unknown.</summary>
        Assigned = 2,

        /// <summary>Publication was attempted. The remote outcome may be ambiguous.</summary>
        Attempted = 3,

        /// <summary>OverviewDB confirmed the membership durable or already present.</summary>
        Committed = 4,

        /// <summary>The last attempt failed and remains retryable with the frozen assignment.</summary>
        FailedRetryable = 5,

        /// <summary>The membership cannot be published under the current contract.</summary>
        Rejected = 6,
    }
}
