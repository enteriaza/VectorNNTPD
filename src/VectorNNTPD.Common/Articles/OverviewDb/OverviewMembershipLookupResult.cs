namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>Authoritative membership lookup result used before any ingest retry.</summary>
    internal sealed class OverviewMembershipLookupResult
    {
        /// <summary>Lookup outcome. Only <see cref="OverviewMembershipLookupStatus.ConfirmedAbsent"/> permits ingest.</summary>
        public required OverviewMembershipLookupStatus Status { get; init; }

        /// <summary>Durable membership when <see cref="Status"/> is <see cref="OverviewMembershipLookupStatus.Present"/>.</summary>
        public OverviewMembershipLookup? Membership { get; init; }

        /// <summary>Failure reason when the identity is not confirmed present or absent.</summary>
        public string? FailureReason { get; init; }

        /// <summary>Creates a present result with the original durable assignment.</summary>
        /// <param name="membership">Original durable membership.</param>
        /// <returns>A present lookup result.</returns>
        public static OverviewMembershipLookupResult Present(OverviewMembershipLookup membership)
        {
            ArgumentNullException.ThrowIfNull(membership);
            return new OverviewMembershipLookupResult
            {
                Status = OverviewMembershipLookupStatus.Present,
                Membership = membership,
            };
        }

        /// <summary>Creates a confirmed-absence result.</summary>
        /// <returns>A confirmed-absence lookup result.</returns>
        public static OverviewMembershipLookupResult Absent() =>
            new() { Status = OverviewMembershipLookupStatus.ConfirmedAbsent };

        /// <summary>Creates a fail-closed lookup result that must not be treated as absence.</summary>
        /// <param name="status">Non-absence failure status.</param>
        /// <param name="reason">Failure reason without article payload.</param>
        /// <returns>A fail-closed lookup result.</returns>
        public static OverviewMembershipLookupResult Fail(OverviewMembershipLookupStatus status, string reason)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(reason);
            if (status is OverviewMembershipLookupStatus.Present or OverviewMembershipLookupStatus.ConfirmedAbsent)
            {
                throw new ArgumentOutOfRangeException(nameof(status), "A failure result cannot report presence or confirmed absence.");
            }

            return new OverviewMembershipLookupResult
            {
                Status = status,
                FailureReason = reason,
            };
        }
    }
}
