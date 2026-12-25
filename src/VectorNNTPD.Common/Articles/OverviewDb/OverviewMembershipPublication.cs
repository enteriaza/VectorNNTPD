namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Drives frozen membership publication and identity reconciliation against a membership sink.
    /// </summary>
    /// <remarks>
    /// Recovery never derives a new target set, sequence, partition, or article number.
    /// An ambiguous prior attempt is reconciled by <c>(newsgroup, Message-ID)</c> before any retry publish.
    /// Only confirmed absence permits a new ingest attempt.
    /// Grouped <c>Present</c> is not journal <c>Committed</c>. The publisher still calls the frozen publish
    /// path so the partition owner can confirm or repair the locator reference.
    /// </remarks>
    internal sealed class OverviewMembershipPublication
    {
        private readonly OverviewPublisherJournal _journal;
        private readonly IOverviewDbMembershipSink _sink;

        /// <summary>Creates a coordinator over one journal and one membership sink.</summary>
        /// <param name="journal">Durable publisher journal.</param>
        /// <param name="sink">Membership publication sink.</param>
        public OverviewMembershipPublication(OverviewPublisherJournal journal, IOverviewDbMembershipSink sink)
        {
            ArgumentNullException.ThrowIfNull(journal);
            ArgumentNullException.ThrowIfNull(sink);
            _journal = journal;
            _sink = sink;
        }

        /// <summary>
        /// Publishes every unfinished membership of pending logical articles.
        /// </summary>
        /// <param name="cancellationToken">Cancels remaining memberships. Committed memberships stay committed.</param>
        /// <returns>A task that completes when every pending logical article has been attempted.</returns>
        public async Task PublishPendingAsync(CancellationToken cancellationToken = default)
        {
            var pending = _journal.GetPending();
            const int window = 64;
            for (var offset = 0; offset < pending.Length; offset += window)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var count = Math.Min(window, pending.Length - offset);
                _journal.BeginDeferredFlush();
                try
                {
                    await FreezeWindowAsync(pending, offset, count, cancellationToken).ConfigureAwait(false);
                    _journal.FlushDeferred();
                    await AssignWindowSequencesAsync(pending, offset, count, cancellationToken).ConfigureAwait(false);
                    _journal.FlushDeferred();
                    await PublishWindowAsync(pending, offset, count, cancellationToken).ConfigureAwait(false);
                    _journal.FlushDeferred();
                }
                finally
                {
                    _journal.EndDeferredFlush();
                }
            }
        }

        /// <summary>
        /// Freezes partition identity and producer sequences for pending memberships without publishing.
        /// </summary>
        /// <param name="cancellationToken">Cancels remaining freeze work. Frozen assignments stay frozen.</param>
        /// <returns>A task that completes when every pending membership has been resolved or left retryable.</returns>
        /// <remarks>
        /// Numbering handoff uses this before NMIB publication. Article numbers still come from NumberingService.
        /// </remarks>
        public async Task FreezePendingAsync(CancellationToken cancellationToken = default)
        {
            var pending = _journal.GetPending();
            const int window = 64;
            for (var offset = 0; offset < pending.Length; offset += window)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var count = Math.Min(window, pending.Length - offset);
                _journal.BeginDeferredFlush();
                try
                {
                    await FreezeWindowAsync(pending, offset, count, cancellationToken).ConfigureAwait(false);
                    _journal.FlushDeferred();
                    await AssignWindowSequencesAsync(pending, offset, count, cancellationToken).ConfigureAwait(false);
                    _journal.FlushDeferred();
                }
                finally
                {
                    _journal.EndDeferredFlush();
                }
            }
        }

        /// <summary>
        /// Freezes one publication window with bounded concurrency.
        /// </summary>
        /// <remarks>
        /// Lookups do not wait for producer-sequence admit order, so they cannot deadlock the
        /// connection pool. The bound still applies backpressure instead of opening unbounded work.
        /// </remarks>
        private async Task FreezeWindowAsync(
            OverviewJournalEntry[] pending,
            int offset,
            int count,
            CancellationToken cancellationToken)
        {
            var lookups = new List<FreezeLookup>(count);
            var resolvedGroups = new Dictionary<string, OverviewJournalMembership>(StringComparer.Ordinal);
            for (var i = 0; i < count; i++)
            {
                var logicalSeq = pending[offset + i].ProducerSeq;
                var logical = _journal.GetLogical(logicalSeq);
                if (logical is null)
                {
                    continue;
                }

                var article = OverviewArticleV1Codec.Decode(logical.Payload);
                var memberships = _journal.GetMemberships(logicalSeq);
                for (var m = 0; m < memberships.Length; m++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (memberships[m].IsComplete || memberships[m].State == OverviewJournalMembershipState.Rejected)
                    {
                        continue;
                    }

                    var frozen = memberships[m];
                    if (frozen.PartitionId == 0)
                    {
                        var groupKey = Convert.ToHexString(frozen.Newsgroup);
                        if (resolvedGroups.TryGetValue(groupKey, out var known))
                        {
                            _journal.RecordMembershipResolved(
                                frozen.LogicalSeq,
                                frozen.Newsgroup,
                                known.NewsgroupId,
                                known.PartitionId,
                                known.ServerId,
                                known.Generation);
                            frozen = _journal.GetMembership(frozen.LogicalSeq, frozen.Newsgroup)!;
                        }
                        else
                        {
                            frozen = await FreezeTargetAsync(frozen, cancellationToken).ConfigureAwait(false) ?? frozen;
                            if (frozen.PartitionId != 0)
                            {
                                resolvedGroups[groupKey] = frozen;
                            }
                        }
                    }

                    if (frozen.PartitionId == 0)
                    {
                        continue;
                    }

                    lookups.Add(new FreezeLookup(frozen, article.MessageId));
                }
            }

            var start = 0;
            while (start < lookups.Count)
            {
                var end = start + 1;
                while (end < lookups.Count
                    && lookups[end].Membership.PartitionId == lookups[start].Membership.PartitionId
                    && lookups[end].Membership.Generation == lookups[start].Membership.Generation
                    && end - start < OverviewMembershipRpc.MaxBatchRecords)
                {
                    end++;
                }

                var slice = end - start;
                var newsgroups = new byte[slice][];
                var messageIds = new byte[slice][];
                for (var i = 0; i < slice; i++)
                {
                    newsgroups[i] = lookups[start + i].Membership.Newsgroup;
                    messageIds[i] = lookups[start + i].MessageId;
                }

                var results = slice == 1
                    ? [await LookupAsync(lookups[start].Membership, lookups[start].MessageId, cancellationToken).ConfigureAwait(false)]
                    : await _sink.TryGetMembershipBatchAsync(
                            newsgroups,
                            messageIds,
                            lookups[start].Membership.PartitionId,
                            lookups[start].Membership.Generation,
                            cancellationToken)
                        .ConfigureAwait(false);
                for (var i = 0; i < slice; i++)
                {
                    var membership = lookups[start + i].Membership;
                    var existing = results[i];
                    if (existing.Status == OverviewMembershipLookupStatus.Present)
                    {
                        var frozenPresent = await FreezeAssignmentAsync(membership, cancellationToken).ConfigureAwait(false);
                        if (frozenPresent is not null)
                        {
                            _ = HasMatchingPresentAssignment(frozenPresent, existing.Membership!);
                        }
                    }
                    else if (existing.Status != OverviewMembershipLookupStatus.ConfirmedAbsent)
                    {
                        _journal.RecordMembershipFailed(
                            membership.LogicalSeq,
                            membership.Newsgroup,
                            existing.FailureReason ?? existing.Status.ToString(),
                            rejected: false);
                    }
                }

                start = end;
            }
        }

        private readonly record struct FreezeLookup(OverviewJournalMembership Membership, byte[] MessageId);

        /// <summary>
        /// Publishes one frozen window as partition batches after the attempted journal state is durable.
        /// </summary>
        /// <remarks>
        /// Each record is still acknowledged only after the partition owner reports durable or
        /// already-present membership. A batch response is not treated as success for a record whose
        /// own outcome is not durable. Cross-partition windows are split by frozen owner.
        /// </remarks>
        private async Task PublishWindowAsync(
            OverviewJournalEntry[] pending,
            int offset,
            int count,
            CancellationToken cancellationToken)
        {
            var items = new List<WindowPublishItem>(count);
            for (var i = 0; i < count; i++)
            {
                var logicalSeq = pending[offset + i].ProducerSeq;
                var logical = _journal.GetLogical(logicalSeq);
                if (logical is null)
                {
                    continue;
                }

                var article = OverviewArticleV1Codec.Decode(logical.Payload);
                var memberships = _journal.GetMemberships(logicalSeq);
                for (var m = 0; m < memberships.Length; m++)
                {
                    var membership = memberships[m];
                    if (membership.IsComplete
                        || membership.State == OverviewJournalMembershipState.Rejected
                        || membership.ProducerSeq == 0
                        || membership.PartitionId == 0)
                    {
                        continue;
                    }

                    _journal.RecordMembershipAttempted(membership.LogicalSeq, membership.Newsgroup);
                    items.Add(new WindowPublishItem(logical, article, membership));
                }
            }

            _journal.FlushDeferred();
            if (items.Count == 0)
            {
                CompleteWindowLogicals(pending, offset, count);
                return;
            }

            items.Sort(static (left, right) =>
            {
                var partition = left.Membership.PartitionId.CompareTo(right.Membership.PartitionId);
                return partition != 0 ? partition : left.Membership.ProducerSeq.CompareTo(right.Membership.ProducerSeq);
            });

            var start = 0;
            while (start < items.Count)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var end = start + 1;
                while (end < items.Count
                    && items[end].Membership.PartitionId == items[start].Membership.PartitionId
                    && items[end].Membership.ServerId == items[start].Membership.ServerId
                    && items[end].Membership.Generation == items[start].Membership.Generation
                    && items[end].Logical.ProducerId == items[start].Logical.ProducerId
                    && end - start < OverviewMembershipRpc.MaxBatchRecords)
                {
                    end++;
                }

                await PublishWindowGroupAsync(items, start, end - start, cancellationToken).ConfigureAwait(false);
                start = end;
            }

            CompleteWindowLogicals(pending, offset, count);
        }

        private async Task PublishWindowGroupAsync(
            List<WindowPublishItem> items,
            int start,
            int count,
            CancellationToken cancellationToken)
        {
            var requests = new OverviewMembershipPublishRequest[count];
            for (var i = 0; i < count; i++)
            {
                var item = items[start + i];
                requests[i] = new OverviewMembershipPublishRequest
                {
                    Article = item.Article,
                    Newsgroup = item.Membership.Newsgroup,
                    ProducerId = item.Logical.ProducerId,
                    ProducerSeq = item.Membership.ProducerSeq,
                    PartitionId = item.Membership.PartitionId,
                    ServerId = item.Membership.ServerId,
                    Generation = item.Membership.Generation,
                    ArticleNumber = item.Membership.ArticleNumber,
                };
            }

            OverviewMembershipPublishOutcome[] outcomes;
            try
            {
                outcomes = count == 1
                    ? [await _sink.PublishFrozenAsync(requests[0], cancellationToken).ConfigureAwait(false)]
                    : await _sink.PublishFrozenBatchAsync(requests, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                for (var i = 0; i < count; i++)
                {
                    var item = items[start + i];
                    await ReconcileOrFailAsync(
                            item.Logical,
                            item.Article,
                            item.Membership,
                            item.Article.MessageId,
                            ex.Message,
                            cancellationToken)
                        .ConfigureAwait(false);
                }

                return;
            }

            if (outcomes.Length != count)
            {
                for (var i = 0; i < count; i++)
                {
                    var item = items[start + i];
                    await ReconcileOrFailAsync(
                            item.Logical,
                            item.Article,
                            item.Membership,
                            item.Article.MessageId,
                            "Membership publish batch returned an unexpected outcome count.",
                            cancellationToken)
                        .ConfigureAwait(false);
                }

                return;
            }

            for (var i = 0; i < count; i++)
            {
                var item = items[start + i];
                var outcome = outcomes[i];
                if (outcome.Durable)
                {
                    if (outcome.ProducerSeq != 0 && outcome.ProducerSeq != item.Membership.ProducerSeq)
                    {
                        _journal.RecordMembershipFailed(
                            item.Membership.LogicalSeq,
                            item.Membership.Newsgroup,
                            "Durable membership producer sequence does not match the frozen assignment.",
                            rejected: false);
                        continue;
                    }

                    _journal.RecordMembershipCommitted(
                        item.Membership.LogicalSeq,
                        item.Membership.Newsgroup,
                        outcome.ArticleNumber,
                        item.Membership.ProducerSeq);
                    continue;
                }

                await ReconcileOrFailAsync(
                        item.Logical,
                        item.Article,
                        item.Membership,
                        item.Article.MessageId,
                        outcome.FailureReason ?? outcome.Status.ToString(),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        private void CompleteWindowLogicals(OverviewJournalEntry[] pending, int offset, int count)
        {
            for (var i = 0; i < count; i++)
            {
                var logicalSeq = pending[offset + i].ProducerSeq;
                var memberships = _journal.GetMemberships(logicalSeq);
                var complete = memberships.Length != 0;
                for (var m = 0; m < memberships.Length; m++)
                {
                    if (!memberships[m].IsComplete)
                    {
                        complete = false;
                        break;
                    }
                }

                if (complete)
                {
                    _journal.MarkLogicalCompleted(logicalSeq);
                }
            }
        }

        private readonly record struct WindowPublishItem(
            OverviewJournalEntry Logical,
            OverviewArticleV1 Article,
            OverviewJournalMembership Membership);

        /// <summary>Looks up and freezes unfinished memberships without publishing them.</summary>
        private async Task FreezeLogicalAsync(ulong logicalSeq, CancellationToken cancellationToken)
        {
            var logical = _journal.GetLogical(logicalSeq);
            if (logical is null)
            {
                return;
            }

            var article = OverviewArticleV1Codec.Decode(logical.Payload);
            var memberships = _journal.GetMemberships(logicalSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (memberships[i].IsComplete || memberships[i].State == OverviewJournalMembershipState.Rejected)
                {
                    continue;
                }

                var existing = await LookupAsync(memberships[i], article.MessageId, cancellationToken).ConfigureAwait(false);
                if (existing.Status == OverviewMembershipLookupStatus.Present)
                {
                    var frozenPresent = await FreezeAssignmentAsync(memberships[i], cancellationToken).ConfigureAwait(false);
                    if (frozenPresent is not null)
                    {
                        _ = HasMatchingPresentAssignment(frozenPresent, existing.Membership!);
                    }
                }
                else if (existing.Status == OverviewMembershipLookupStatus.ConfirmedAbsent)
                {
                    _ = await FreezeTargetAsync(memberships[i], cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    _journal.RecordMembershipFailed(
                        memberships[i].LogicalSeq,
                        memberships[i].Newsgroup,
                        existing.FailureReason ?? existing.Status.ToString(),
                        rejected: false);
                }
            }
        }

        /// <summary>Resolves the live tail without assigning a producer sequence.</summary>
        private async Task<OverviewJournalMembership?> FreezeTargetAsync(
            OverviewJournalMembership membership,
            CancellationToken cancellationToken)
        {
            if (membership.State == OverviewJournalMembershipState.Unresolved
                || (membership.State == OverviewJournalMembershipState.FailedRetryable && membership.PartitionId == 0))
            {
                OverviewMembershipTarget target;
                try
                {
                    target = await _sink.ResolveTargetAsync(membership.Newsgroup, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _journal.RecordMembershipFailed(membership.LogicalSeq, membership.Newsgroup, ex.Message, rejected: false);
                    return null;
                }

                _journal.RecordMembershipResolved(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    target.NewsgroupId,
                    target.PartitionId,
                    target.ServerId,
                    target.Generation);
                membership = _journal.GetMembership(membership.LogicalSeq, membership.Newsgroup)!;
            }

            return membership;
        }

        /// <summary>Assigns contiguous producer sequences for one frozen publication window.</summary>
        private async Task AssignWindowSequencesAsync(
            OverviewJournalEntry[] pending,
            int offset,
            int count,
            CancellationToken cancellationToken)
        {
            var byPartition = new Dictionary<ulong, List<OverviewJournalMembership>>();
            for (var i = 0; i < count; i++)
            {
                var memberships = _journal.GetMemberships(pending[offset + i].ProducerSeq);
                for (var m = 0; m < memberships.Length; m++)
                {
                    var membership = memberships[m];
                    if (membership.IsComplete
                        || membership.State == OverviewJournalMembershipState.Rejected
                        || membership.PartitionId == 0
                        || membership.ProducerSeq != 0)
                    {
                        continue;
                    }

                    if (!byPartition.TryGetValue(membership.PartitionId, out var list))
                    {
                        list = [];
                        byPartition[membership.PartitionId] = list;
                    }

                    list.Add(membership);
                }
            }

            foreach (var pair in byPartition)
            {
                var first = _journal.GetNextPartitionSequence(pair.Key);
                var last = first + (ulong)pair.Value.Count - 1;
                try
                {
                    var assigned = await _sink.AssignProducerSequenceRangeAsync(
                            pair.Key,
                            pending[offset].ProducerId,
                            first,
                            last,
                            pair.Value[0].Generation,
                            cancellationToken)
                        .ConfigureAwait(false);
                    if (assigned < last)
                    {
                        throw new InvalidOperationException("Catalogue producer sequence assignment is behind the journal stream.");
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    for (var i = 0; i < pair.Value.Count; i++)
                    {
                        _journal.RecordMembershipFailed(pair.Value[i].LogicalSeq, pair.Value[i].Newsgroup, ex.Message, rejected: false);
                    }

                    continue;
                }

                var seq = first;
                for (var i = 0; i < pair.Value.Count; i++)
                {
                    _journal.AssignMembershipSequence(pair.Value[i].LogicalSeq, pair.Value[i].Newsgroup, seq);
                    seq++;
                }
            }
        }

        /// <summary>Publishes already frozen memberships of one logical article.</summary>
        private async Task PublishFrozenLogicalAsync(ulong logicalSeq, CancellationToken cancellationToken)
        {
            var logical = _journal.GetLogical(logicalSeq);
            if (logical is null)
            {
                return;
            }

            var article = OverviewArticleV1Codec.Decode(logical.Payload);
            var memberships = _journal.GetMemberships(logicalSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (memberships[i].IsComplete || memberships[i].State == OverviewJournalMembershipState.Rejected)
                {
                    continue;
                }

                if (memberships[i].ProducerSeq == 0 || memberships[i].PartitionId == 0)
                {
                    continue;
                }

                await PublishFrozenMembershipAsync(logical, article, memberships[i], cancellationToken)
                    .ConfigureAwait(false);
            }

            memberships = _journal.GetMemberships(logicalSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                if (!memberships[i].IsComplete)
                {
                    return;
                }
            }

            _journal.MarkLogicalCompleted(logicalSeq);
        }

        /// <summary>Publishes one membership whose assignment is already frozen.</summary>
        private async Task PublishFrozenMembershipAsync(
            OverviewJournalEntry logical,
            OverviewArticleV1 article,
            OverviewJournalMembership membership,
            CancellationToken cancellationToken)
        {
            _journal.RecordMembershipAttempted(membership.LogicalSeq, membership.Newsgroup);
            OverviewMembershipPublishOutcome outcome;
            try
            {
                outcome = await _sink.PublishFrozenAsync(
                    new OverviewMembershipPublishRequest
                    {
                        Article = article,
                        Newsgroup = membership.Newsgroup,
                        ProducerId = logical.ProducerId,
                        ProducerSeq = membership.ProducerSeq,
                        PartitionId = membership.PartitionId,
                        ServerId = membership.ServerId,
                        Generation = membership.Generation,
                        ArticleNumber = membership.ArticleNumber,
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await ReconcileOrFailAsync(logical, article, membership, article.MessageId, ex.Message, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            if (outcome.Durable)
            {
                if (outcome.ProducerSeq != 0 && outcome.ProducerSeq != membership.ProducerSeq)
                {
                    _journal.RecordMembershipFailed(
                        membership.LogicalSeq,
                        membership.Newsgroup,
                        "Durable membership producer sequence does not match the frozen assignment.",
                        rejected: false);
                    return;
                }

                _journal.RecordMembershipCommitted(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    outcome.ArticleNumber,
                    membership.ProducerSeq);
                return;
            }

            await ReconcileOrFailAsync(
                    logical,
                    article,
                    membership,
                    article.MessageId,
                    outcome.FailureReason ?? outcome.Status.ToString(),
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>Publishes unfinished memberships of one logical article.</summary>
        /// <param name="logicalSeq">Logical article sequence.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>True when every frozen membership is durable or already present.</returns>
        public async Task<bool> PublishLogicalAsync(ulong logicalSeq, CancellationToken cancellationToken = default)
        {
            var logical = _journal.GetLogical(logicalSeq);
            if (logical is null)
            {
                return true;
            }

            var article = OverviewArticleV1Codec.Decode(logical.Payload);
            var memberships = _journal.GetMemberships(logicalSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await PublishMembershipAsync(logical, article, memberships[i], cancellationToken).ConfigureAwait(false);
            }

            memberships = _journal.GetMemberships(logicalSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                if (!memberships[i].IsComplete)
                {
                    return false;
                }
            }

            _journal.MarkLogicalCompleted(logicalSeq);
            return true;
        }

        private async Task PublishMembershipAsync(
            OverviewJournalEntry logical,
            OverviewArticleV1 article,
            OverviewJournalMembership membership,
            CancellationToken cancellationToken)
        {
            if (membership.IsComplete || membership.State == OverviewJournalMembershipState.Rejected)
            {
                return;
            }

            var existing = await LookupAsync(membership, article.MessageId, cancellationToken).ConfigureAwait(false);
            if (existing.Status == OverviewMembershipLookupStatus.Present)
            {
                var frozenPresent = await FreezeAssignmentAsync(membership, cancellationToken).ConfigureAwait(false);
                if (frozenPresent is null)
                {
                    return;
                }

                if (!HasMatchingPresentAssignment(frozenPresent, existing.Membership!))
                {
                    return;
                }

                membership = frozenPresent;
            }
            else if (existing.Status != OverviewMembershipLookupStatus.ConfirmedAbsent)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    existing.FailureReason ?? existing.Status.ToString(),
                    rejected: false);
                return;
            }
            else
            {
                var assigned = await FreezeAssignmentAsync(membership, cancellationToken).ConfigureAwait(false);
                if (assigned is null)
                {
                    return;
                }

                membership = assigned;
            }
            _journal.RecordMembershipAttempted(membership.LogicalSeq, membership.Newsgroup);
            OverviewMembershipPublishOutcome outcome;
            try
            {
                outcome = await _sink.PublishFrozenAsync(
                    new OverviewMembershipPublishRequest
                    {
                        Article = article,
                        Newsgroup = membership.Newsgroup,
                        ProducerId = logical.ProducerId,
                        ProducerSeq = membership.ProducerSeq,
                        PartitionId = membership.PartitionId,
                        ServerId = membership.ServerId,
                        Generation = membership.Generation,
                        ArticleNumber = membership.ArticleNumber,
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await ReconcileOrFailAsync(logical, article, membership, article.MessageId, ex.Message, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            if (outcome.Durable)
            {
                if (outcome.ProducerSeq != 0 && outcome.ProducerSeq != membership.ProducerSeq)
                {
                    _journal.RecordMembershipFailed(
                        membership.LogicalSeq,
                        membership.Newsgroup,
                        "Durable membership producer sequence does not match the frozen assignment.",
                        rejected: false);
                    return;
                }

                _journal.RecordMembershipCommitted(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    outcome.ArticleNumber,
                    membership.ProducerSeq);
                return;
            }

            await ReconcileOrFailAsync(
                    logical,
                    article,
                    membership,
                    article.MessageId,
                    outcome.FailureReason ?? outcome.Status.ToString(),
                    cancellationToken)
                .ConfigureAwait(false);
        }

        private async Task ReconcileOrFailAsync(
            OverviewJournalEntry logical,
            OverviewArticleV1 article,
            OverviewJournalMembership membership,
            byte[] messageId,
            string failureReason,
            CancellationToken cancellationToken)
        {
            OverviewMembershipLookupResult reconciled;
            try
            {
                reconciled = await LookupAsync(membership, messageId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    failureReason + " Reconciliation failed: " + ex.Message,
                    rejected: false);
                return;
            }

            if (reconciled.Status == OverviewMembershipLookupStatus.Present)
            {
                var frozen = await FreezeAssignmentAsync(membership, cancellationToken).ConfigureAwait(false);
                if (frozen is null)
                {
                    return;
                }

                if (!HasMatchingPresentAssignment(frozen, reconciled.Membership!))
                {
                    return;
                }

                await ConfirmPresentMembershipAsync(logical, article, frozen, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            var reason = reconciled.Status == OverviewMembershipLookupStatus.ConfirmedAbsent
                ? failureReason
                : reconciled.FailureReason ?? reconciled.Status.ToString();
            _journal.RecordMembershipFailed(membership.LogicalSeq, membership.Newsgroup, reason, rejected: false);
        }

        /// <summary>
        /// Freezes the live tail and partition producer sequence when they are not already recorded.
        /// </summary>
        /// <remarks>
        /// A membership found present before the first freeze still receives the original sequence
        /// assignment. Existing frozen values are never rewritten.
        /// </remarks>
        private async Task<OverviewJournalMembership?> FreezeAssignmentAsync(
            OverviewJournalMembership membership,
            CancellationToken cancellationToken)
        {
            if (membership.State == OverviewJournalMembershipState.Unresolved
                || (membership.State == OverviewJournalMembershipState.FailedRetryable && membership.PartitionId == 0))
            {
                OverviewMembershipTarget target;
                try
                {
                    target = await _sink.ResolveTargetAsync(membership.Newsgroup, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _journal.RecordMembershipFailed(membership.LogicalSeq, membership.Newsgroup, ex.Message, rejected: false);
                    return null;
                }

                _journal.RecordMembershipResolved(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    target.NewsgroupId,
                    target.PartitionId,
                    target.ServerId,
                    target.Generation);
                membership = _journal.GetMembership(membership.LogicalSeq, membership.Newsgroup)!;
            }

            if (membership.ProducerSeq == 0)
            {
                if (membership.PartitionId == 0)
                {
                    _journal.RecordMembershipFailed(
                        membership.LogicalSeq,
                        membership.Newsgroup,
                        "A present membership cannot be recorded before its assignment is frozen.",
                        rejected: false);
                    return null;
                }

                var next = _journal.GetNextPartitionSequence(membership.PartitionId);
                ulong assigned;
                try
                {
                    assigned = await _sink.AssignProducerSequenceAsync(
                            membership.PartitionId,
                            _journal.ProducerId,
                            next,
                            membership.Generation,
                            cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _journal.RecordMembershipFailed(membership.LogicalSeq, membership.Newsgroup, ex.Message, rejected: false);
                    return null;
                }

                if (assigned < next)
                {
                    _journal.RecordMembershipFailed(
                        membership.LogicalSeq,
                        membership.Newsgroup,
                        "Catalogue producer sequence assignment is behind the journal stream.",
                        rejected: false);
                    return null;
                }

                if (assigned != next)
                {
                    _journal.RecordMembershipFailed(
                        membership.LogicalSeq,
                        membership.Newsgroup,
                        "Catalogue producer sequence assignment does not match the journal stream.",
                        rejected: false);
                    return null;
                }

                _journal.AssignMembershipSequence(membership.LogicalSeq, membership.Newsgroup, assigned);
                membership = _journal.GetMembership(membership.LogicalSeq, membership.Newsgroup)!;
            }

            return membership;
        }

        private Task<OverviewMembershipLookupResult> LookupAsync(
            OverviewJournalMembership membership,
            byte[] messageId,
            CancellationToken cancellationToken) =>
            _sink.TryGetMembershipAsync(
                membership.Newsgroup,
                messageId,
                membership.PartitionId,
                membership.Generation,
                cancellationToken);

        /// <summary>
        /// Confirms that a grouped Present lookup matches the frozen producer assignment.
        /// </summary>
        /// <remarks>
        /// Presence in the partition is not membership completion. The caller must still obtain a
        /// locator-confirmed publish ACK before recording journal <c>Committed</c>.
        /// </remarks>
        private bool HasMatchingPresentAssignment(OverviewJournalMembership membership, OverviewMembershipLookup existing)
        {
            if (existing.ProducerSeq == 0)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    "Present membership did not return the original producer sequence.",
                    rejected: false);
                return false;
            }

            if (membership.ProducerSeq != 0 && existing.ProducerSeq != membership.ProducerSeq)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    "Present membership producer sequence does not match the frozen assignment.",
                    rejected: false);
                return false;
            }

            return true;
        }

        /// <summary>
        /// Calls frozen publish so the partition owner can confirm or repair the locator reference.
        /// </summary>
        private async Task ConfirmPresentMembershipAsync(
            OverviewJournalEntry logical,
            OverviewArticleV1 article,
            OverviewJournalMembership membership,
            CancellationToken cancellationToken)
        {
            _journal.RecordMembershipAttempted(membership.LogicalSeq, membership.Newsgroup);
            OverviewMembershipPublishOutcome outcome;
            try
            {
                outcome = await _sink.PublishFrozenAsync(
                    new OverviewMembershipPublishRequest
                    {
                        Article = article,
                        Newsgroup = membership.Newsgroup,
                        ProducerId = logical.ProducerId,
                        ProducerSeq = membership.ProducerSeq,
                        PartitionId = membership.PartitionId,
                        ServerId = membership.ServerId,
                        Generation = membership.Generation,
                        ArticleNumber = membership.ArticleNumber,
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _journal.RecordMembershipFailed(membership.LogicalSeq, membership.Newsgroup, ex.Message, rejected: false);
                return;
            }

            if (!outcome.Durable)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    outcome.FailureReason ?? outcome.Status.ToString(),
                    rejected: false);
                return;
            }

            if (outcome.ArticleNumber == 0)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    "Locator-confirmed membership did not return the frozen article number.",
                    rejected: false);
                return;
            }

            if (outcome.ProducerSeq != 0 && outcome.ProducerSeq != membership.ProducerSeq)
            {
                _journal.RecordMembershipFailed(
                    membership.LogicalSeq,
                    membership.Newsgroup,
                    "Durable membership producer sequence does not match the frozen assignment.",
                    rejected: false);
                return;
            }

            _journal.RecordMembershipCommitted(
                membership.LogicalSeq,
                membership.Newsgroup,
                outcome.ArticleNumber != 0 ? outcome.ArticleNumber : membership.ArticleNumber,
                membership.ProducerSeq);
        }
    }
}
