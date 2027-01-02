using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Callbacks
{
    /// <summary>Applies generation-aware OverviewDB callbacks to in-memory allocator state.</summary>
    /// <remarks>
    /// Confirmation requires a durable identity whose retained group and Message-ID octets match exactly,
    /// whose allocation generation matches the callback, and, except for <see cref="NmcbEventKind.DuplicateIdentity"/>,
    /// whose article number matches. Availability is applied only when the callback version is newer
    /// than the group's last applied version. Callback apply waits for the membership confirmation commit.
    /// The first matching committed or duplicate callback persists <see cref="AllocationState.Confirmed"/>.
    /// Settlement still treats unmatched identities as successful applies.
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
        /// <see cref="NmcbEventKind.Committed"/> and <see cref="NmcbEventKind.DuplicateIdentity"/> mark a
        /// live allocation <see cref="AllocationState.Confirmed"/> on the first match.
        /// Availability is attempted for <see cref="NmcbEventKind.Committed"/>, <see cref="NmcbEventKind.Removed"/>,
        /// <see cref="NmcbEventKind.GroupSnapshot"/>, <see cref="NmcbEventKind.CurrentState"/>, and
        /// <see cref="NmcbEventKind.DuplicateIdentity"/>. This method does not compare the callback
        /// owner generation, and it does not write MySQL or <c>nntpgroups.count_high</c>.
        /// </remarks>
        internal bool TryApply(NmcbFrame callback)
        {
            _ = Apply(callback);
            return true;
        }

        /// <summary>Applies a callback and reports whether a committed or duplicate identity matched.</summary>
        /// <param name="callback">Decoded NMCB record.</param>
        /// <returns>
        /// Confirmation outcome used for metrics. Settlement still treats every apply as successful
        /// because an unmatched identity, stale generation, or older availability version is ignored.
        /// </returns>
        internal CallbackApplyResult Apply(NmcbFrame callback)
        {
            var results = ApplyBatch([callback]);
            return results[0];
        }

        /// <summary>
        /// Applies every callback in one delivery, then persists first confirmations in a single membership write batch.
        /// </summary>
        /// <param name="callbacks">Decoded NMCB records from one delivery.</param>
        /// <returns>Per-record apply outcomes aligned with <paramref name="callbacks"/>.</returns>
        /// <remarks>
        /// Matching callbacks that have already been confirmed remain successful applies and do not report
        /// <see cref="CallbackApplyResult.FirstConfirmed"/>. Confirmation is persisted before the runtime ACKs the delivery.
        /// </remarks>
        internal CallbackApplyResult[] ApplyBatch(IReadOnlyList<NmcbFrame> callbacks)
        {
            ArgumentNullException.ThrowIfNull(callbacks);
            var results = new CallbackApplyResult[callbacks.Count];
            var marks = new List<MembershipConfirmMark>(callbacks.Count);
            var markIndexes = new List<int>(callbacks.Count);
            Span<byte> identity = stackalloc byte[NumberingLimits.IdentityLength];
            for (var i = 0; i < callbacks.Count; i++)
            {
                var callback = callbacks[i];
                var lookedUp = false;
                var confirmed = false;
                MembershipConfirmation confirmation = default;
                if (callback.EventKind is NmcbEventKind.Committed or NmcbEventKind.DuplicateIdentity)
                {
                    lookedUp = true;
                    NumberingIdentity.WriteIdentity(callback.GroupHash, callback.MessageIdHash, identity);
                    confirmed = _identities.TryGetConfirmation(identity, callback.GroupOctets, callback.MessageIdOctets, out confirmation)
                        && confirmation.AllocationGeneration == callback.AllocationGeneration
                        && (callback.EventKind == NmcbEventKind.DuplicateIdentity || confirmation.ArticleNumber == callback.ArticleNumber);
                    if (confirmed)
                    {
                        marks.Add(new MembershipConfirmMark(
                            callback.GroupOctets,
                            callback.MessageIdOctets,
                            confirmation.ProducerId,
                            confirmation.ProducerSeq));
                        markIndexes.Add(i);
                    }
                }

                if (callback.EventKind is NmcbEventKind.Committed
                    or NmcbEventKind.Removed
                    or NmcbEventKind.GroupSnapshot
                    or NmcbEventKind.CurrentState
                    or NmcbEventKind.DuplicateIdentity)
                {
                    _allocator.TryApplyAvailability(callback.GroupHash, callback.AvailableHigh, callback.AvailabilityVersion);
                }

                results[i] = new CallbackApplyResult(
                    confirmed,
                    lookedUp,
                    FirstConfirmed: false,
                    ArticleCompleted: false,
                    confirmation.ProducerId,
                    confirmation.ProducerSeq,
                    confirmation.AllocatedUnixMs,
                    confirmation.State);
            }

            if (marks.Count == 0)
            {
                return results;
            }

            var outcomes = _identities.MarkConfirmed(marks);
            for (var i = 0; i < outcomes.Length; i++)
            {
                if (!outcomes[i].FirstConfirmed)
                {
                    continue;
                }

                var index = markIndexes[i];
                var previous = results[index];
                results[index] = previous with
                {
                    FirstConfirmed = true,
                    ArticleCompleted = outcomes[i].ArticleCompleted,
                };
            }

            return results;
        }
    }

    /// <summary>Callback apply outcome used for confirmation metrics. Settlement does not depend on this result.</summary>
    /// <param name="Confirmed"><see langword="true"/> when a committed or duplicate callback matched a live identity.</param>
    /// <param name="LookedUpIdentity"><see langword="true"/> when the event kind required an identity confirmation lookup.</param>
    /// <param name="FirstConfirmed"><see langword="true"/> when this apply persisted the first confirmation of the matched membership.</param>
    /// <param name="ArticleCompleted"><see langword="true"/> when this first confirmation completed every membership of the originating article.</param>
    /// <param name="ProducerId">Producer identifier stored with the matched membership, or 0 when unmatched.</param>
    /// <param name="ProducerSeq">Producer sequence stored with the matched membership, or 0 when unmatched.</param>
    /// <param name="AllocatedUnixMs">Allocation timestamp of the matched membership, or 0 when unmatched.</param>
    /// <param name="State">Membership state observed at lookup, before this apply persisted confirmation.</param>
    internal readonly record struct CallbackApplyResult(
        bool Confirmed,
        bool LookedUpIdentity,
        bool FirstConfirmed,
        bool ArticleCompleted,
        ulong ProducerId,
        ulong ProducerSeq,
        long AllocatedUnixMs,
        AllocationState State);
}
