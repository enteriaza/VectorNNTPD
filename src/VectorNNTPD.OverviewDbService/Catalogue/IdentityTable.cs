using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Exact in-memory identity table for one partition.
    /// </summary>
    /// <remarks>
    /// The 64-bit fingerprint is a candidate filter only. Every candidate is verified against the full Message-ID octets
    /// and the newsgroup identity.
    /// </remarks>
    internal sealed class IdentityTable
    {
        private readonly Dictionary<ulong, List<StoredRecord>> _byFingerprint = [];

        /// <summary>Adds a stored record.</summary>
        /// <param name="record">Record to index.</param>
        internal void Add(StoredRecord record)
        {
            var fingerprint = Fingerprint.Compute(record.MessageId);
            if (!_byFingerprint.TryGetValue(fingerprint, out var bucket))
            {
                bucket = [];
                _byFingerprint[fingerprint] = bucket;
            }

            bucket.Add(record);
        }

        /// <summary>
        /// Finds the record whose newsgroup and Message-ID octets match exactly.
        /// </summary>
        /// <param name="groupId">Newsgroup identity.</param>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <returns>The matching record, or null.</returns>
        internal StoredRecord? Find(uint groupId, ReadOnlySpan<byte> messageId)
        {
            var fingerprint = Fingerprint.Compute(messageId);
            if (!_byFingerprint.TryGetValue(fingerprint, out var bucket))
            {
                return null;
            }

            for (var i = 0; i < bucket.Count; i++)
            {
                var candidate = bucket[i];
                if (candidate.GroupId == groupId && candidate.MessageId.AsSpan().SequenceEqual(messageId))
                {
                    return candidate;
                }
            }

            return null;
        }

        /// <summary>Builds sorted identity entries for numbered records.</summary>
        /// <param name="records">All stored records.</param>
        /// <returns>Entries sorted for identity pages.</returns>
        internal static IdentityEntry[] BuildEntries(IReadOnlyList<StoredRecord> records)
        {
            var entries = new List<IdentityEntry>(records.Count);
            for (var i = 0; i < records.Count; i++)
            {
                var record = records[i];
                if (record.ArticleNumber == 0)
                {
                    continue;
                }

                entries.Add(new IdentityEntry(Fingerprint.Compute(record.MessageId), record.GroupId, record.ArticleNumber));
            }

            entries.Sort(IdentityEntry.Compare);
            return [.. entries];
        }
    }

    /// <summary>
    /// Compact in-memory locator for one catalogue membership.
    /// </summary>
    /// <remarks>
    /// Overview fields remain on the durable log and are loaded only when a serving query returns a hit.
    /// Message-ID octets stay in memory so exact identity checks do not require a full overview payload.
    /// </remarks>
    internal sealed class StoredRecord
    {
        internal required uint GroupId { get; init; }

        internal required ulong LogSeq { get; init; }

        internal ulong ArticleNumber { get; set; }

        internal required long CanonicalUtc { get; init; }

        internal required byte[] MessageId { get; init; }
    }
}
