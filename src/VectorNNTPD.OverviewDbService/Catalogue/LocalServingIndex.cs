using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Derived in-memory serving indexes for one local partition.
    /// </summary>
    /// <remarks>
    /// Article-number lookup and range walks use per-group ordered arrays.
    /// Identity lookup uses a fingerprint-sorted entry array and exact Message-ID verification.
    /// These indexes are rebuilt from the durable log and <c>catalogue.ovct</c> assignments.
    /// Queries observe a complete snapshot. Rebuild publishes a new snapshot atomically so a
    /// concurrent lookup cannot observe a cleared or partially rebuilt index and report a durable
    /// membership as absent.
    /// </remarks>
    internal sealed class LocalServingIndex
    {
        private Snapshot _snapshot = Snapshot.Empty;

        /// <summary>Number of article-number probes performed by serving queries.</summary>
        internal int ArticleNumberProbeCount { get; private set; }

        /// <summary>Number of identity-index probes performed by serving queries.</summary>
        internal int IdentityProbeCount { get; private set; }

        /// <summary>Number of article-number index entries walked by range queries.</summary>
        internal int RangeWalkCount { get; private set; }

        /// <summary>Number of complete-record scans performed by serving queries.</summary>
        internal int RecordScanCount { get; private set; }

        /// <summary>Clears serving-query counters used by tests.</summary>
        internal void ResetCounters()
        {
            ArticleNumberProbeCount = 0;
            IdentityProbeCount = 0;
            RangeWalkCount = 0;
            RecordScanCount = 0;
        }

        /// <summary>Rebuilds both serving indexes from compact stored records.</summary>
        /// <param name="records">Recovered or ingested records.</param>
        internal void Rebuild(IReadOnlyList<StoredRecord> records)
        {
            var byGroup = new Dictionary<uint, ArticleIndexEntry[]>();
            var logSeqByNumber = new Dictionary<(uint GroupId, ulong ArticleNumber), ulong>();
            var numbered = new Dictionary<uint, List<ArticleIndexEntry>>();
            var identity = new List<IdentityEntry>();
            for (var i = 0; i < records.Count; i++)
            {
                var record = records[i];
                if (record.ArticleNumber == 0)
                {
                    continue;
                }

                if (!logSeqByNumber.TryAdd((record.GroupId, record.ArticleNumber), record.LogSeq))
                {
                    throw new OverviewStoreException("Duplicate article number in the serving index. Recovery fails closed.");
                }

                if (!numbered.TryGetValue(record.GroupId, out var list))
                {
                    list = [];
                    numbered[record.GroupId] = list;
                }

                list.Add(new ArticleIndexEntry(record.GroupId, record.ArticleNumber, record.LogSeq));
                identity.Add(new IdentityEntry(Fingerprint.Compute(record.MessageId), record.GroupId, record.ArticleNumber));
            }

            foreach (var pair in numbered)
            {
                pair.Value.Sort(static (left, right) => left.ArticleNumber.CompareTo(right.ArticleNumber));
                byGroup[pair.Key] = [.. pair.Value];
            }

            identity.Sort(IdentityEntry.Compare);
            Volatile.Write(ref _snapshot, new Snapshot(byGroup, [.. identity], logSeqByNumber));
        }

        /// <summary>
        /// Publishes a new snapshot that adds newly numbered records to the current serving indexes.
        /// </summary>
        /// <param name="records">Newly numbered records appended since the previous snapshot.</param>
        /// <remarks>
        /// The previous snapshot remains visible until the new complete snapshot is published.
        /// Duplicate article numbers fail closed. Callers that cannot prove the current snapshot
        /// already contains every previously numbered record must rebuild from the full record list.
        /// </remarks>
        internal void Append(IReadOnlyList<StoredRecord> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                return;
            }

            var current = Volatile.Read(ref _snapshot);
            var byGroup = new Dictionary<uint, ArticleIndexEntry[]>(current.ByGroup);
            var logSeqByNumber = new Dictionary<(uint GroupId, ulong ArticleNumber), ulong>(current.LogSeqByNumber);
            var pendingIdentity = new List<IdentityEntry>(records.Count);
            var pendingByGroup = new Dictionary<uint, List<ArticleIndexEntry>>();
            for (var i = 0; i < records.Count; i++)
            {
                var record = records[i];
                if (record.ArticleNumber == 0)
                {
                    continue;
                }

                if (!logSeqByNumber.TryAdd((record.GroupId, record.ArticleNumber), record.LogSeq))
                {
                    throw new OverviewStoreException("Duplicate article number in the serving index. Recovery fails closed.");
                }

                if (!pendingByGroup.TryGetValue(record.GroupId, out var list))
                {
                    list = [];
                    pendingByGroup[record.GroupId] = list;
                }

                list.Add(new ArticleIndexEntry(record.GroupId, record.ArticleNumber, record.LogSeq));
                pendingIdentity.Add(new IdentityEntry(Fingerprint.Compute(record.MessageId), record.GroupId, record.ArticleNumber));
            }

            pendingIdentity.Sort(IdentityEntry.Compare);
            var identity = MergeIdentity(current.Identity, pendingIdentity);

            foreach (var pair in pendingByGroup)
            {
                pair.Value.Sort(static (left, right) => left.ArticleNumber.CompareTo(right.ArticleNumber));
                if (!byGroup.TryGetValue(pair.Key, out var existing) || existing.Length == 0)
                {
                    byGroup[pair.Key] = [.. pair.Value];
                    continue;
                }

                var merged = new ArticleIndexEntry[existing.Length + pair.Value.Count];
                var left = 0;
                var right = 0;
                var written = 0;
                while (left < existing.Length && right < pair.Value.Count)
                {
                    merged[written++] = existing[left].ArticleNumber <= pair.Value[right].ArticleNumber
                        ? existing[left++]
                        : pair.Value[right++];
                }

                while (left < existing.Length)
                {
                    merged[written++] = existing[left++];
                }

                while (right < pair.Value.Count)
                {
                    merged[written++] = pair.Value[right++];
                }

                byGroup[pair.Key] = merged;
            }

            Volatile.Write(ref _snapshot, new Snapshot(byGroup, identity, logSeqByNumber));
        }

        private static IdentityEntry[] MergeIdentity(IdentityEntry[] existing, List<IdentityEntry> incoming)
        {
            if (incoming.Count == 0)
            {
                return existing;
            }

            if (existing.Length == 0)
            {
                return [.. incoming];
            }

            var merged = new IdentityEntry[existing.Length + incoming.Count];
            var left = 0;
            var right = 0;
            var written = 0;
            while (left < existing.Length && right < incoming.Count)
            {
                merged[written++] = IdentityEntry.Compare(existing[left], incoming[right]) <= 0
                    ? existing[left++]
                    : incoming[right++];
            }

            while (left < existing.Length)
            {
                merged[written++] = existing[left++];
            }

            while (right < incoming.Count)
            {
                merged[written++] = incoming[right++];
            }

            return merged;
        }

        /// <summary>Looks up the log sequence of one published article number.</summary>
        /// <param name="groupId">Newsgroup identity.</param>
        /// <param name="articleNumber">Article number.</param>
        /// <param name="logSeq">Log sequence on success.</param>
        /// <returns><see langword="true"/> when the number is indexed.</returns>
        internal bool TryGetLogSeq(uint groupId, ulong articleNumber, out ulong logSeq)
        {
            logSeq = 0;
            var snapshot = Volatile.Read(ref _snapshot);
            if (!snapshot.ByGroup.TryGetValue(groupId, out var entries) || entries.Length == 0)
            {
                return false;
            }

            var index = BinarySearch(entries, articleNumber);
            return index >= 0 && snapshot.LogSeqByNumber.TryGetValue((groupId, articleNumber), out logSeq);
        }

        /// <summary>
        /// Walks a bounded inclusive article-number window in article-number order.
        /// </summary>
        /// <param name="groupId">Newsgroup identity.</param>
        /// <param name="firstArticleNumber">First article number, inclusive.</param>
        /// <param name="lastArticleNumber">Last article number, inclusive.</param>
        /// <param name="maxCount">Maximum hits to return.</param>
        /// <returns>Indexed entries in the requested window.</returns>
        internal ArticleIndexEntry[] QueryRange(uint groupId, ulong firstArticleNumber, ulong lastArticleNumber, int maxCount)
        {
            var snapshot = Volatile.Read(ref _snapshot);
            if (maxCount < 1 || lastArticleNumber < firstArticleNumber || !snapshot.ByGroup.TryGetValue(groupId, out var entries) || entries.Length == 0)
            {
                return [];
            }

            var start = LowerBound(entries, firstArticleNumber);
            var hits = new List<ArticleIndexEntry>(Math.Min(maxCount, entries.Length - start));
            for (var i = start; i < entries.Length && hits.Count < maxCount; i++)
            {
                if (entries[i].ArticleNumber > lastArticleNumber)
                {
                    break;
                }

                RangeWalkCount++;
                hits.Add(entries[i]);
            }

            return [.. hits];
        }

        /// <summary>
        /// Finds identity candidates for one fingerprint and group.
        /// </summary>
        /// <param name="fingerprint">Message-ID fingerprint.</param>
        /// <param name="groupId">Newsgroup identity.</param>
        /// <returns>Candidate article numbers that still require exact Message-ID verification.</returns>
        internal ulong[] FindIdentityCandidates(ulong fingerprint, uint groupId)
        {
            var snapshot = Volatile.Read(ref _snapshot);
            if (snapshot.Identity.Length == 0)
            {
                return [];
            }

            var start = IdentityLowerBound(snapshot.Identity, fingerprint, groupId);
            var candidates = new List<ulong>();
            for (var i = start; i < snapshot.Identity.Length; i++)
            {
                IdentityProbeCount++;
                var entry = snapshot.Identity[i];
                if (entry.Fingerprint != fingerprint)
                {
                    break;
                }

                if (entry.GroupId == groupId)
                {
                    candidates.Add(entry.ArticleNumber);
                }
                else if (entry.GroupId > groupId)
                {
                    break;
                }
            }

            return [.. candidates];
        }

        /// <summary>Returns numbered identity entries in page order.</summary>
        /// <returns>Sorted identity entries.</returns>
        internal IdentityEntry[] IdentityEntries() => Volatile.Read(ref _snapshot).Identity;

        /// <summary>Returns numbered article-index entries in group and number order.</summary>
        /// <returns>Sorted article-index entries.</returns>
        internal ArticleIndexEntry[] ArticleEntries()
        {
            var snapshot = Volatile.Read(ref _snapshot);
            var groups = new uint[snapshot.ByGroup.Count];
            snapshot.ByGroup.Keys.CopyTo(groups, 0);
            Array.Sort(groups);
            var entries = new List<ArticleIndexEntry>(snapshot.LogSeqByNumber.Count);
            for (var i = 0; i < groups.Length; i++)
            {
                entries.AddRange(snapshot.ByGroup[groups[i]]);
            }

            return [.. entries];
        }

        private int BinarySearch(ArticleIndexEntry[] entries, ulong articleNumber)
        {
            var low = 0;
            var high = entries.Length - 1;
            while (low <= high)
            {
                ArticleNumberProbeCount++;
                var mid = low + ((high - low) / 2);
                var compare = entries[mid].ArticleNumber.CompareTo(articleNumber);
                if (compare == 0)
                {
                    return mid;
                }

                if (compare < 0)
                {
                    low = mid + 1;
                }
                else
                {
                    high = mid - 1;
                }
            }

            return -1;
        }

        private int LowerBound(ArticleIndexEntry[] entries, ulong articleNumber)
        {
            var low = 0;
            var high = entries.Length;
            while (low < high)
            {
                ArticleNumberProbeCount++;
                var mid = low + ((high - low) / 2);
                if (entries[mid].ArticleNumber < articleNumber)
                {
                    low = mid + 1;
                }
                else
                {
                    high = mid;
                }
            }

            return low;
        }

        private int IdentityLowerBound(IdentityEntry[] identity, ulong fingerprint, uint groupId)
        {
            var low = 0;
            var high = identity.Length;
            while (low < high)
            {
                IdentityProbeCount++;
                var mid = low + ((high - low) / 2);
                var compare = identity[mid].Fingerprint.CompareTo(fingerprint);
                if (compare == 0)
                {
                    compare = identity[mid].GroupId.CompareTo(groupId);
                }

                if (compare < 0)
                {
                    low = mid + 1;
                }
                else
                {
                    high = mid;
                }
            }

            return low;
        }

        /// <summary>Immutable serving-index snapshot observed by concurrent queries.</summary>
        private sealed class Snapshot
        {
            /// <summary>Empty index used before the first rebuild.</summary>
            internal static readonly Snapshot Empty = new([], [], []);

            /// <summary>Creates one complete serving-index snapshot.</summary>
            internal Snapshot(
                Dictionary<uint, ArticleIndexEntry[]> byGroup,
                IdentityEntry[] identity,
                Dictionary<(uint GroupId, ulong ArticleNumber), ulong> logSeqByNumber)
            {
                ByGroup = byGroup;
                Identity = identity;
                LogSeqByNumber = logSeqByNumber;
            }

            /// <summary>Per-group article-number arrays.</summary>
            internal Dictionary<uint, ArticleIndexEntry[]> ByGroup { get; }

            /// <summary>Fingerprint-sorted identity entries.</summary>
            internal IdentityEntry[] Identity { get; }

            /// <summary>Log sequence keyed by group and article number.</summary>
            internal Dictionary<(uint GroupId, ulong ArticleNumber), ulong> LogSeqByNumber { get; }
        }
    }

    /// <summary>One article-number index entry.</summary>
    /// <param name="GroupId">Stable newsgroup identity.</param>
    /// <param name="ArticleNumber">Unsigned 64-bit article number.</param>
    /// <param name="LogSeq">Durable log sequence of the membership.</param>
    internal readonly record struct ArticleIndexEntry(uint GroupId, ulong ArticleNumber, ulong LogSeq);
}
