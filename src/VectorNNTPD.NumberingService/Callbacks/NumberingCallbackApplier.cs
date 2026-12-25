using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Callbacks
{
    /// <summary>Applies generation-aware OverviewDB callbacks to in-memory allocator state.</summary>
    /// <remarks>
    /// Confirmation requires a durable identity whose retained group and Message-ID octets match exactly,
    /// whose allocation generation matches the callback, and, except for <see cref="NmcbEventKind.DuplicateIdentity"/>,
    /// whose article number matches. Availability is applied only when the callback version is newer
    /// than the group's last applied version. Callback apply does not wait for a disk flush.
    /// </remarks>
    internal sealed class NumberingCallbackApplier
    {
        /// <summary>In-memory allocator whose availability watermarks are updated.</summary>
        private readonly NumberingAllocator _allocator;

        /// <summary>Membership index used to confirm a matching allocation.</summary>
        private readonly MembershipIndex _identities;

        /// <summary>Creates the callback applier.</summary>
        /// <param name="allocator">In-memory allocator whose availability watermarks are updated.</param>
        /// <param name="identities">Membership index used to confirm a matching allocation.</param>
        internal NumberingCallbackApplier(NumberingAllocator allocator, MembershipIndex identities)
        {
            _allocator = allocator;
            _identities = identities;
        }

        /// <summary>Applies or classifies a callback. Duplicate events are harmless.</summary>
        /// <param name="callback">Decoded NMCB record.</param>
        /// <returns>
        /// Always <see langword="true"/>. An unmatched identity, stale generation, or older availability
        /// version is ignored rather than reported as a failure.
        /// </returns>
        /// <remarks>
        /// <see cref="NmcbEventKind.Committed"/> and <see cref="NmcbEventKind.DuplicateIdentity"/> may mark a
        /// live allocation <see cref="AllocationState.Confirmed"/>.
        /// Availability is attempted for <see cref="NmcbEventKind.Committed"/>, <see cref="NmcbEventKind.Removed"/>,
        /// <see cref="NmcbEventKind.GroupSnapshot"/>, <see cref="NmcbEventKind.CurrentState"/>, and
        /// <see cref="NmcbEventKind.DuplicateIdentity"/>. This method does not compare the callback
        /// owner generation, and it does not write MySQL or <c>nntpgroups.count_high</c>.
        /// </remarks>
        internal bool TryApply(NmcbFrame callback)
        {
            if (callback.EventKind is NmcbEventKind.Committed or NmcbEventKind.DuplicateIdentity)
            {
                Span<byte> identity = stackalloc byte[NumberingLimits.IdentityLength];
                NumberingIdentity.WriteIdentity(callback.GroupHash, callback.MessageIdHash, identity);
                _ = _identities.TryGetConfirmation(identity, callback.GroupOctets, callback.MessageIdOctets, out var articleNumber, out var allocationGeneration)
                    && allocationGeneration == callback.AllocationGeneration
                    && (callback.EventKind == NmcbEventKind.DuplicateIdentity || articleNumber == callback.ArticleNumber);
            }

            if (callback.EventKind is NmcbEventKind.Committed
                or NmcbEventKind.Removed
                or NmcbEventKind.GroupSnapshot
                or NmcbEventKind.CurrentState
                or NmcbEventKind.DuplicateIdentity)
            {
                _allocator.TryApplyAvailability(callback.GroupHash, callback.AvailableHigh, callback.AvailabilityVersion);
            }

            return true;
        }
    }
}
