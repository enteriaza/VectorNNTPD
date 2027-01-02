namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>Catalogue source of an ingestion record.</summary>
    public enum SourceKind : byte
    {
        /// <summary>Live article accepted by a transit or reader producer.</summary>
        Live = 0,

        /// <summary>Historical catalogue record.</summary>
        Historical = 1,
    }

    /// <summary>How the overview Date is represented.</summary>
    public enum DateMode : byte
    {
        /// <summary>Regenerate the 31-byte canonical Date from <c>canonical_utc</c>.</summary>
        Canonical = 0,

        /// <summary>Preserve the original historical Date octets.</summary>
        Raw = 1,
    }

    /// <summary>
    /// One article-level ingestion record before newsgroup expansion.
    /// </summary>
    public sealed class IngestionRecord
    {
        /// <summary>Live or Historical.</summary>
        public SourceKind SourceKind { get; init; }

        /// <summary>Canonical or Raw Date mode.</summary>
        public DateMode DateMode { get; init; }

        /// <summary>Signed UTC Unix seconds.</summary>
        public long CanonicalUtc { get; init; }

        /// <summary>Overview <c>:bytes</c>.</summary>
        public uint Bytes { get; init; }

        /// <summary>Overview <c>:lines</c>.</summary>
        public uint Lines { get; init; }

        /// <summary>Producer sequence for this record.</summary>
        public ulong ProducerSeq { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Overview Subject octets. Empty is allowed.</summary>
        public required byte[] Subject { get; init; }

        /// <summary>Overview From octets. Empty is allowed.</summary>
        public required byte[] From { get; init; }

        /// <summary>Overview References octets. Empty is allowed.</summary>
        public required byte[] References { get; init; }

        /// <summary>Original Date octets when <see cref="DateMode"/> is Raw; otherwise empty.</summary>
        public required byte[] DateRaw { get; init; }

        /// <summary>Canonical newsgroup names in producer order.</summary>
        public required byte[][] Newsgroups { get; init; }

        /// <summary>
        /// Authoritative NumberingService article number for a single-group live membership.
        /// Zero is invalid on the live ingestion path.
        /// </summary>
        public ulong ArticleNumber { get; init; }
    }

    /// <summary>
    /// One decoded ingestion batch.
    /// </summary>
    public sealed class IngestionBatch
    {
        /// <summary>
        /// Contract version to encode. Zero means the current write version, 2.
        /// Decoded batches carry the version read from the header.
        /// </summary>
        public ushort ContractVersion { get; init; }

        /// <summary>Stable producer identity.</summary>
        public ulong ProducerId { get; init; }

        /// <summary>Sequence of the first record.</summary>
        public ulong FirstProducerSeq { get; init; }

        /// <summary>Records in batch order.</summary>
        public required IngestionRecord[] Records { get; init; }
    }
}
