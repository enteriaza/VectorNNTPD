namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Group-less Message-ID resolution result.
    /// </summary>
    /// <remarks>
    /// Locator discovery is not membership authority. <see cref="OverviewMessageIdLookupStatus.Found"/>
    /// is returned only after every locator reference has been verified against the live partition owner.
    /// Incomplete outcomes never include a partial membership list.
    /// </remarks>
    public sealed class OverviewMessageIdLookupResult
    {
        /// <summary>Classified outcome.</summary>
        public required OverviewMessageIdLookupStatus Status { get; init; }

        /// <summary>Exact Message-ID octets used for the lookup. Empty when the input was invalid.</summary>
        public byte[] MessageId { get; init; } = [];

        /// <summary>Verified memberships. Empty unless <see cref="Status"/> is <see cref="OverviewMessageIdLookupStatus.Found"/>.</summary>
        public OverviewMessageIdMembership[] Memberships { get; init; } = [];

        /// <summary>Diagnostic reason. Empty on Found or NotFound.</summary>
        public string? FailureReason { get; init; }

        /// <summary>Creates a complete Found result.</summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="memberships">Verified memberships.</param>
        /// <returns>A complete Found result.</returns>
        public static OverviewMessageIdLookupResult Found(byte[] messageId, OverviewMessageIdMembership[] memberships)
        {
            ArgumentNullException.ThrowIfNull(messageId);
            ArgumentNullException.ThrowIfNull(memberships);
            return new OverviewMessageIdLookupResult
            {
                Status = OverviewMessageIdLookupStatus.Found,
                MessageId = messageId.ToArray(),
                Memberships = memberships,
            };
        }

        /// <summary>Creates a confirmed NotFound result.</summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <returns>A confirmed absence result.</returns>
        public static OverviewMessageIdLookupResult NotFound(byte[] messageId)
        {
            ArgumentNullException.ThrowIfNull(messageId);
            return new OverviewMessageIdLookupResult
            {
                Status = OverviewMessageIdLookupStatus.NotFound,
                MessageId = messageId.ToArray(),
            };
        }

        /// <summary>Creates a fail-closed result that must not be treated as absence or complete presence.</summary>
        /// <param name="status">Non-success status.</param>
        /// <param name="messageId">Exact Message-ID octets, or empty when invalid.</param>
        /// <param name="reason">Failure reason without article payload or filesystem paths.</param>
        /// <returns>A fail-closed lookup result.</returns>
        public static OverviewMessageIdLookupResult Fail(
            OverviewMessageIdLookupStatus status,
            byte[] messageId,
            string reason)
        {
            ArgumentNullException.ThrowIfNull(messageId);
            ArgumentException.ThrowIfNullOrWhiteSpace(reason);
            if (status is OverviewMessageIdLookupStatus.Found or OverviewMessageIdLookupStatus.NotFound)
            {
                throw new ArgumentOutOfRangeException(nameof(status), "A failure result cannot report Found or NotFound.");
            }

            return new OverviewMessageIdLookupResult
            {
                Status = status,
                MessageId = messageId.ToArray(),
                FailureReason = reason,
            };
        }
    }
}
