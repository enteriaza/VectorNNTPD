using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Publishes one logical article as independently numbered newsgroup memberships.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Fan-out resolves each canonical newsgroup to its catalogue tail, then writes one
    /// membership through the owning partition writer. Article numbers and producer sequences
    /// are assigned per membership. The article body is not copied.
    /// </para>
    /// <para>
    /// Publication is not atomic across partitions. A membership that commits stays committed.
    /// Retry looks up <c>(newsgroup, Message-ID)</c> and does not allocate a second article number.
    /// D4 frozen publication honours a publisher-assigned sequence and generation.
    /// Production Reader/Transit remote routing uses the membership RPC, not this in-process store map.
    /// </para>
    /// </remarks>
    public sealed class OverviewMembershipFanOut
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly IReadOnlyDictionary<int, OverviewStore> _stores;
        private readonly ILogger? _logger;
        private readonly ConcurrentDictionary<ulong, SemaphoreSlim> _partitionGates = new();

        /// <summary>
        /// Optional test seam invoked after each membership attempt. Production leaves this unset.
        /// Kill-recovery tests use it to pause after a durable membership so the process can be terminated.
        /// </summary>
        internal Func<OverviewMembershipResult, CancellationToken, Task>? AfterMembership { get; set; }

        /// <summary>Creates a fan-out publisher over local stores keyed by owner server identity.</summary>
        /// <param name="catalogue">Live placement and grant authority.</param>
        /// <param name="stores">Local stores this process can write, keyed by <c>ServerId</c>.</param>
        /// <param name="logger">Optional structured logger.</param>
        public OverviewMembershipFanOut(
            IOverviewDbPlacementCatalogue catalogue,
            IReadOnlyDictionary<int, OverviewStore> stores,
            ILogger? logger = null)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(stores);
            _catalogue = catalogue;
            _stores = stores;
            _logger = logger;
        }

        /// <summary>
        /// Publishes <paramref name="article"/> into every distinct target newsgroup.
        /// </summary>
        /// <param name="article">Canonical logical article without a body.</param>
        /// <param name="producerId">Stable producer identity for partition sequence streams.</param>
        /// <param name="cancellationToken">Cancels remaining memberships. Committed memberships stay committed.</param>
        /// <returns>The observable membership outcomes. Acknowledgement requires every membership to be durable.</returns>
        public async Task<OverviewFanOutResult> PublishAsync(
            OverviewLogicalArticle article,
            ulong producerId,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(article);
            if (producerId == 0)
            {
                throw new OverviewStoreException("Producer identity must be non-zero.");
            }

            if (article.MessageId is null || article.MessageId.Length == 0)
            {
                throw new OverviewStoreException("Message-ID is required.");
            }

            var groups = CanonicaliseAndDeduplicate(article.Newsgroups);
            var articleNumbers = ResolveArticleNumbers(article, groups);
            var memberships = new OverviewMembershipResult[groups.Length];
            for (var i = 0; i < groups.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                memberships[i] = await PublishMembershipAsync(article, groups[i], articleNumbers[i], producerId, cancellationToken)
                    .ConfigureAwait(false);
                if (AfterMembership is not null)
                {
                    await AfterMembership(memberships[i], cancellationToken).ConfigureAwait(false);
                }
            }

            var allDurable = true;
            for (var i = 0; i < memberships.Length; i++)
            {
                if (memberships[i].State is not OverviewMembershipState.Durable and not OverviewMembershipState.AlreadyPresent)
                {
                    allDurable = false;
                    break;
                }
            }

            if (_logger is not null)
            {
                FanOutLogMessages.FanOutCompleted(
                    _logger,
                    Convert.ToHexString(article.MessageId),
                    memberships.Length,
                    allDurable);
            }

            return new OverviewFanOutResult
            {
                MessageId = article.MessageId,
                Memberships = memberships,
                AllMembershipsDurable = allDurable,
            };
        }

        /// <summary>
        /// Assigns or confirms one producer sequence on the live catalogue stream.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="producerId">Stable producer identity.</param>
        /// <param name="producerSeq">Sequence to assign or confirm.</param>
        /// <param name="generation">Generation observed by the publisher.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable last-assigned sequence after the operation.</returns>
        public Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default) =>
            _catalogue.AssignProducerSequenceAsync(partitionId, producerId, producerSeq, generation, cancellationToken);

        /// <summary>
        /// Resolves the current writable tail for one canonical newsgroup.
        /// </summary>
        /// <param name="newsgroup">Canonical newsgroup name octets.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The live tail identity and generation.</returns>
        public async Task<OverviewMembershipResult> ResolveTargetAsync(
            ReadOnlyMemory<byte> newsgroup,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var group = await _catalogue.GetNewsgroupByNameAsync(newsgroup, cancellationToken).ConfigureAwait(false);
            if (group.TailPartitionId is not { } tailId)
            {
                throw new OverviewStoreException("Newsgroup has no writable tail.");
            }

            var tail = await _catalogue.GetPartitionAsync(tailId, cancellationToken).ConfigureAwait(false);
            if (tail.State != OverviewDbPartitionState.Open)
            {
                throw new OverviewStoreException("Target partition is not the writable tail.");
            }

            return new OverviewMembershipResult
            {
                Newsgroup = group.Name,
                NewsgroupId = group.NewsgroupId,
                PartitionId = tail.PartitionId,
                ServerId = tail.ServerId,
                Generation = tail.Generation,
                ArticleNumber = 0,
                ProducerSeq = 0,
                State = OverviewMembershipState.Failed,
            };
        }

        /// <summary>
        /// Looks up one membership after publication or restart.
        /// </summary>
        /// <param name="newsgroup">Canonical newsgroup name.</param>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <param name="partitionId">Frozen partition identity, or zero to use the live tail.</param>
        /// <returns>The durable membership, or null when it is absent.</returns>
        public async Task<OverviewMembershipResult?> TryGetMembershipAsync(
            ReadOnlyMemory<byte> newsgroup,
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken = default,
            ulong partitionId = 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var group = await _catalogue.GetNewsgroupByNameAsync(newsgroup, cancellationToken).ConfigureAwait(false);
            OverviewDbPartitionRecord target;
            if (partitionId != 0)
            {
                target = await _catalogue.GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            }
            else if (group.TailPartitionId is { } tailId)
            {
                target = await _catalogue.GetPartitionAsync(tailId, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                return null;
            }

            if (!_stores.TryGetValue(target.ServerId, out var store))
            {
                throw new OverviewStoreException("Target partition is unavailable on this process.");
            }

            var partition = await store.GetPartitionAsync(target.PartitionId).ConfigureAwait(false);
            var hit = partition.TryGetByMessageId(group.Name, messageId.Span);
            if (hit is null)
            {
                return null;
            }

            return new OverviewMembershipResult
            {
                Newsgroup = group.Name,
                NewsgroupId = group.NewsgroupId,
                PartitionId = target.PartitionId,
                ServerId = target.ServerId,
                Generation = target.Generation,
                ArticleNumber = hit.Record.ArticleNumber,
                ProducerSeq = partition.TryGetMembershipAssignment(group.Name, messageId.Span)?.ProducerSeq ?? 0,
                State = OverviewMembershipState.AlreadyPresent,
            };
        }

        /// <summary>
        /// Publishes one membership using a previously frozen partition, generation, and producer sequence.
        /// </summary>
        /// <param name="article">Canonical logical article without a body.</param>
        /// <param name="newsgroup">Canonical newsgroup name octets.</param>
        /// <param name="producerId">Stable producer identity.</param>
        /// <param name="producerSeq">Frozen partition producer sequence.</param>
        /// <param name="partitionId">Frozen partition identity.</param>
        /// <param name="generation">Frozen ownership generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable or failed membership outcome.</returns>
        /// <remarks>
        /// Lookup by <c>(newsgroup, Message-ID)</c> runs before ingest. A lost response is reconciled
        /// by that identity. A stale generation fails closed and does not redirect the membership.
        /// </remarks>
        public async Task<OverviewMembershipResult> PublishFrozenAsync(
            OverviewLogicalArticle article,
            byte[] newsgroup,
            ulong producerId,
            ulong producerSeq,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(article);
            ArgumentNullException.ThrowIfNull(newsgroup);
            if (producerId == 0 || producerSeq == 0 || partitionId == 0 || generation == 0)
            {
                throw new OverviewStoreException("A frozen membership requires non-zero identity values.");
            }

            var groupName = CanonicaliseGroupName(newsgroup);
            OverviewDbNewsgroupRecord group;
            OverviewDbPartitionRecord frozen;
            try
            {
                group = await _catalogue.GetNewsgroupByNameAsync(groupName, cancellationToken).ConfigureAwait(false);
                frozen = await _catalogue.GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or OverviewStoreException)
            {
                return Fail(article, groupName, 0, partitionId, 0, DescribeFailure(ex));
            }

            if (frozen.Generation != generation
                && (frozen.State != OverviewDbPartitionState.Sealed || generation == 0 || generation > frozen.Generation))
            {
                return Fail(article, groupName, group.NewsgroupId, partitionId, frozen.ServerId, "Frozen membership generation is stale.");
            }

            if (!_stores.TryGetValue(frozen.ServerId, out var store))
            {
                return Fail(article, groupName, group.NewsgroupId, partitionId, frozen.ServerId, "Target server is unreachable.");
            }

            var gate = _partitionGates.GetOrAdd(partitionId, static _ => new SemaphoreSlim(1, 1));
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var partition = await store.GetPartitionAsync(partitionId).ConfigureAwait(false);
                if (!partition.IsPublished)
                {
                    await partition.FinaliseAsync().ConfigureAwait(false);
                }

                var existing = partition.TryGetByMessageId(groupName, article.MessageId);
                if (existing is not null)
                {
                    var assignment = partition.TryGetMembershipAssignment(groupName, article.MessageId);
                    if (assignment is null)
                    {
                        return Fail(article, groupName, group.NewsgroupId, partitionId, frozen.ServerId, "Durable membership has no recorded producer assignment.");
                    }

                    if (assignment.ProducerId != producerId || assignment.ProducerSeq != producerSeq)
                    {
                        return Fail(article, groupName, group.NewsgroupId, partitionId, frozen.ServerId, "Frozen producer assignment does not match the original membership.");
                    }

                    return new OverviewMembershipResult
                    {
                        Newsgroup = groupName,
                        NewsgroupId = group.NewsgroupId,
                        PartitionId = partitionId,
                        ServerId = frozen.ServerId,
                        Generation = frozen.Generation,
                        ArticleNumber = existing.Record.ArticleNumber,
                        ProducerSeq = assignment.ProducerSeq,
                        State = OverviewMembershipState.AlreadyPresent,
                    };
                }

                var nextSeq = partition.GetNextProducerSeq(producerId);
                if (nextSeq != producerSeq)
                {
                    return Fail(
                        article,
                        groupName,
                        group.NewsgroupId,
                        partitionId,
                        frozen.ServerId,
                        "Frozen producer sequence does not match the partition stream.");
                }

                var articleNumber = article.ArticleNumbers.Length == 0 ? 0UL : article.ArticleNumbers[0];
                if (articleNumber == 0)
                {
                    return Fail(article, groupName, group.NewsgroupId, partitionId, frozen.ServerId, "Frozen catalogue ingest requires a NumberingService article number.");
                }

                await partition.IngestAsync(
                    new IngestionBatch
                    {
                        ProducerId = producerId,
                        FirstProducerSeq = producerSeq,
                        Records =
                        [
                            new IngestionRecord
                            {
                                SourceKind = SourceKind.Live,
                                DateMode = DateMode.Canonical,
                                CanonicalUtc = article.CanonicalUtc,
                                Bytes = article.Bytes,
                                Lines = article.Lines,
                                ProducerSeq = producerSeq,
                                MessageId = article.MessageId,
                                Subject = article.Subject,
                                From = article.From,
                                References = article.References,
                                DateRaw = [],
                                Newsgroups = [groupName],
                                ArticleNumber = articleNumber,
                            },
                        ],
                    },
                    cancellationToken).ConfigureAwait(false);

                var written = partition.TryGetByMessageId(groupName, article.MessageId);
                if (written is null || written.Record.ArticleNumber == 0)
                {
                    return Fail(
                        article,
                        groupName,
                        group.NewsgroupId,
                        partitionId,
                        frozen.ServerId,
                        "Membership append completed without a durable article number.");
                }

                return new OverviewMembershipResult
                {
                    Newsgroup = groupName,
                    NewsgroupId = group.NewsgroupId,
                    PartitionId = partitionId,
                    ServerId = frozen.ServerId,
                    Generation = frozen.Generation,
                    ArticleNumber = written.Record.ArticleNumber,
                    ProducerSeq = producerSeq,
                    State = OverviewMembershipState.Durable,
                };
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or OverviewStoreException or IOException)
            {
                var reconciled = partitionId == 0
                    ? null
                    : await TryGetMembershipAsync(groupName, article.MessageId, cancellationToken, partitionId).ConfigureAwait(false);
                if (reconciled is not null)
                {
                    return reconciled;
                }

                return Fail(article, groupName, group.NewsgroupId, partitionId, frozen.ServerId, DescribeFailure(ex));
            }
            finally
            {
                gate.Release();
            }
        }

        private async Task<OverviewMembershipResult> PublishMembershipAsync(
            OverviewLogicalArticle article,
            byte[] groupName,
            ulong articleNumber,
            ulong producerId,
            CancellationToken cancellationToken)
        {
            OverviewDbNewsgroupRecord group;
            OverviewDbPartitionRecord tail;
            try
            {
                group = await _catalogue.GetNewsgroupByNameAsync(groupName, cancellationToken).ConfigureAwait(false);
                if (group.TailPartitionId is not { } tailId)
                {
                    return Fail(article, groupName, 0, 0, 0, "Newsgroup has no writable tail.");
                }

                tail = await _catalogue.GetPartitionAsync(tailId, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or OverviewStoreException)
            {
                return Fail(article, groupName, 0, 0, 0, DescribeFailure(ex));
            }

            if (tail.State != OverviewDbPartitionState.Open)
            {
                return Fail(article, groupName, group.NewsgroupId, tail.PartitionId, tail.ServerId, "Target partition is not the writable tail.");
            }

            if (!_stores.TryGetValue(tail.ServerId, out var store))
            {
                return Fail(article, groupName, group.NewsgroupId, tail.PartitionId, tail.ServerId, "Target server is unreachable.");
            }

            var gate = _partitionGates.GetOrAdd(tail.PartitionId, static _ => new SemaphoreSlim(1, 1));
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var partition = await store.GetPartitionAsync(tail.PartitionId).ConfigureAwait(false);
                if (!partition.IsPublished)
                {
                    await partition.FinaliseAsync().ConfigureAwait(false);
                }

                var existing = partition.TryGetByMessageId(groupName, article.MessageId);
                if (existing is not null)
                {
                    var present = new OverviewMembershipResult
                    {
                        Newsgroup = groupName,
                        NewsgroupId = group.NewsgroupId,
                        PartitionId = tail.PartitionId,
                        ServerId = tail.ServerId,
                        ArticleNumber = existing.Record.ArticleNumber,
                        ProducerSeq = partition.TryGetMembershipAssignment(groupName, article.MessageId)?.ProducerSeq ?? 0,
                        State = OverviewMembershipState.AlreadyPresent,
                    };
                    LogSuccess(article, present);
                    return present;
                }

                if (articleNumber == 0)
                {
                    return Fail(article, groupName, group.NewsgroupId, tail.PartitionId, tail.ServerId, "Live catalogue ingest requires a NumberingService article number.");
                }

                var producerSeq = partition.GetNextProducerSeq(producerId);
                await partition.IngestAsync(
                    new IngestionBatch
                    {
                        ProducerId = producerId,
                        FirstProducerSeq = producerSeq,
                        Records =
                        [
                            new IngestionRecord
                            {
                                SourceKind = SourceKind.Live,
                                DateMode = DateMode.Canonical,
                                CanonicalUtc = article.CanonicalUtc,
                                Bytes = article.Bytes,
                                Lines = article.Lines,
                                ProducerSeq = producerSeq,
                                MessageId = article.MessageId,
                                Subject = article.Subject,
                                From = article.From,
                                References = article.References,
                                DateRaw = [],
                                Newsgroups = [groupName],
                                ArticleNumber = articleNumber,
                            },
                        ],
                    },
                    cancellationToken).ConfigureAwait(false);

                var written = partition.TryGetByMessageId(groupName, article.MessageId);
                if (written is null || written.Record.ArticleNumber == 0)
                {
                    return Fail(
                        article,
                        groupName,
                        group.NewsgroupId,
                        tail.PartitionId,
                        tail.ServerId,
                        "Membership append completed without a durable article number.");
                }

                var durable = new OverviewMembershipResult
                {
                    Newsgroup = groupName,
                    NewsgroupId = group.NewsgroupId,
                    PartitionId = tail.PartitionId,
                    ServerId = tail.ServerId,
                    ArticleNumber = written.Record.ArticleNumber,
                    ProducerSeq = producerSeq,
                    State = OverviewMembershipState.Durable,
                };
                LogSuccess(article, durable);
                return durable;
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or OverviewStoreException or IOException)
            {
                return Fail(article, groupName, group.NewsgroupId, tail.PartitionId, tail.ServerId, DescribeFailure(ex));
            }
            finally
            {
                gate.Release();
            }
        }

        /// <summary>Flattens a failure and its inner causes for membership diagnostics.</summary>
        private static string DescribeFailure(Exception error)
        {
            if (error.InnerException is null)
            {
                return error.Message;
            }

            return error.Message + " " + DescribeFailure(error.InnerException);
        }

        private OverviewMembershipResult Fail(
            OverviewLogicalArticle article,
            byte[] groupName,
            ulong newsgroupId,
            ulong partitionId,
            int serverId,
            string reason)
        {
            if (_logger is not null)
            {
                FanOutLogMessages.MembershipFailed(
                    _logger,
                    Convert.ToHexString(article.MessageId),
                    Convert.ToHexString(groupName),
                    partitionId,
                    serverId,
                    reason);
            }

            return new OverviewMembershipResult
            {
                Newsgroup = groupName,
                NewsgroupId = newsgroupId,
                PartitionId = partitionId,
                ServerId = serverId,
                ArticleNumber = 0,
                ProducerSeq = 0,
                State = OverviewMembershipState.Failed,
                FailureReason = reason,
            };
        }

        private void LogSuccess(OverviewLogicalArticle article, OverviewMembershipResult membership)
        {
            if (_logger is null)
            {
                return;
            }

            FanOutLogMessages.MembershipPublished(
                _logger,
                Convert.ToHexString(article.MessageId),
                Convert.ToHexString(membership.Newsgroup),
                membership.PartitionId,
                membership.ServerId,
                membership.ArticleNumber,
                membership.ProducerSeq,
                membership.State.ToString());
        }

        private static byte[][] CanonicaliseAndDeduplicate(byte[][]? newsgroups)
        {
            if (newsgroups is null || newsgroups.Length is < 1 or > 256)
            {
                throw new OverviewStoreException("Target newsgroup count is invalid.");
            }

            var unique = new List<byte[]>();
            for (var i = 0; i < newsgroups.Length; i++)
            {
                var canonical = CanonicaliseGroupName(newsgroups[i]);
                var exists = false;
                for (var u = 0; u < unique.Count; u++)
                {
                    if (canonical.AsSpan().SequenceEqual(unique[u]))
                    {
                        exists = true;
                        break;
                    }
                }

                if (!exists)
                {
                    unique.Add(canonical);
                }
            }

            unique.Sort(static (left, right) => left.AsSpan().SequenceCompareTo(right.AsSpan()));
            return [.. unique];
        }

        /// <summary>
        /// Pairs each canonical membership with its NumberingService article number.
        /// Duplicate canonical names keep the first supplied number and fail closed on a conflict.
        /// </summary>
        private static ulong[] ResolveArticleNumbers(OverviewLogicalArticle article, byte[][] groups)
        {
            if (article.Newsgroups is null || article.ArticleNumbers.Length != article.Newsgroups.Length)
            {
                throw new OverviewStoreException("Each fan-out membership requires a NumberingService article number.");
            }

            var numbers = new ulong[groups.Length];
            for (var g = 0; g < groups.Length; g++)
            {
                ulong assigned = 0;
                for (var i = 0; i < article.Newsgroups.Length; i++)
                {
                    var canonical = CanonicaliseGroupName(article.Newsgroups[i]);
                    if (!canonical.AsSpan().SequenceEqual(groups[g]))
                    {
                        continue;
                    }

                    var number = article.ArticleNumbers[i];
                    if (number == 0)
                    {
                        throw new OverviewStoreException("Each fan-out membership requires a NumberingService article number.");
                    }

                    if (assigned != 0 && assigned != number)
                    {
                        throw new OverviewStoreException("Duplicate newsgroup memberships supplied conflicting article numbers.");
                    }

                    assigned = number;
                }

                if (assigned == 0)
                {
                    throw new OverviewStoreException("Each fan-out membership requires a NumberingService article number.");
                }

                numbers[g] = assigned;
            }

            return numbers;
        }

        private static byte[] CanonicaliseGroupName(byte[]? name)
        {
            if (name is null || name.Length is < 1 or > 256)
            {
                throw new OverviewStoreException("Newsgroup name is not canonical.");
            }

            var canonical = new byte[name.Length];
            var componentLength = 0;
            for (var i = 0; i < name.Length; i++)
            {
                var b = name[i];
                canonical[i] = b is >= (byte)'A' and <= (byte)'Z' ? (byte)(b + 32) : b;
                var c = canonical[i];
                if (c == (byte)'.')
                {
                    if (componentLength == 0)
                    {
                        throw new OverviewStoreException("Newsgroup name is not canonical.");
                    }

                    componentLength = 0;
                    continue;
                }

                if (c is not ((>= (byte)'a' and <= (byte)'z')
                    or (>= (byte)'0' and <= (byte)'9')
                    or (byte)'+'
                    or (byte)'-'
                    or (byte)'_'))
                {
                    throw new OverviewStoreException("Newsgroup name is not canonical.");
                }

                componentLength++;
            }

            if (componentLength == 0)
            {
                throw new OverviewStoreException("Newsgroup name is not canonical.");
            }

            return canonical;
        }
    }
}
