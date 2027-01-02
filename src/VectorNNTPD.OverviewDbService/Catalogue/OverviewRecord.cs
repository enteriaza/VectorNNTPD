using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// One expanded overview record stored for a newsgroup.
    /// </summary>
    /// <remarks>
    /// <see cref="ArticleNumber"/> is zero until historical finalisation or post-launch numbering.
    /// Message-ID octets are the exact stored identity.
    /// </remarks>
    public sealed class OverviewRecord
    {
        /// <summary>Stable newsgroup identity within the partition.</summary>
        public required uint GroupId { get; init; }

        /// <summary>Canonical newsgroup name octets.</summary>
        public required byte[] GroupName { get; init; }

        /// <summary>Partition log sequence of this expansion.</summary>
        public required ulong LogSeq { get; init; }

        /// <summary>Local article number, or zero before numbering.</summary>
        public required ulong ArticleNumber { get; init; }

        /// <summary>Live or Historical.</summary>
        public required SourceKind SourceKind { get; init; }

        /// <summary>Canonical or Raw Date mode.</summary>
        public required DateMode DateMode { get; init; }

        /// <summary>Signed UTC Unix seconds.</summary>
        public required long CanonicalUtc { get; init; }

        /// <summary>Overview <c>:bytes</c>.</summary>
        public required uint Bytes { get; init; }

        /// <summary>Overview <c>:lines</c>.</summary>
        public required uint Lines { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Overview Subject octets.</summary>
        public required byte[] Subject { get; init; }

        /// <summary>Overview From octets.</summary>
        public required byte[] From { get; init; }

        /// <summary>Overview References octets.</summary>
        public required byte[] References { get; init; }

        /// <summary>Original Date octets when Raw; otherwise empty.</summary>
        public required byte[] DateRaw { get; init; }
    }

    /// <summary>Successful single-copy ingestion of one producer batch.</summary>
    public readonly record struct IngestReceipt
    {
        /// <summary>Creates a receipt.</summary>
        /// <param name="firstLogSeq">First newly assigned log sequence, or zero when every expansion was a duplicate.</param>
        /// <param name="lastLogSeq">Last newly assigned log sequence, or zero when every expansion was a duplicate.</param>
        /// <param name="appendedRecords">Expanded records written to the log.</param>
        /// <param name="duplicateRecords">Expanded records recognised as exact duplicates.</param>
        /// <param name="idempotentRetry">True when this batch retried the last accepted producer range.</param>
        public IngestReceipt(ulong firstLogSeq, ulong lastLogSeq, int appendedRecords, int duplicateRecords, bool idempotentRetry)
        {
            FirstLogSeq = firstLogSeq;
            LastLogSeq = lastLogSeq;
            AppendedRecords = appendedRecords;
            DuplicateRecords = duplicateRecords;
            IdempotentRetry = idempotentRetry;
        }

        /// <summary>First newly assigned log sequence, or zero when none were appended.</summary>
        public ulong FirstLogSeq { get; }

        /// <summary>Last newly assigned log sequence, or zero when none were appended.</summary>
        public ulong LastLogSeq { get; }

        /// <summary>Expanded records written to the log.</summary>
        public int AppendedRecords { get; }

        /// <summary>Expanded records recognised as exact duplicates.</summary>
        public int DuplicateRecords { get; }

        /// <summary>True when this batch retried the last accepted producer range.</summary>
        public bool IdempotentRetry { get; }
    }

    /// <summary>One overview hit used by OVER, XOVER, HDR, and XHDR.</summary>
    public sealed class OverviewHit
    {
        /// <summary>Numbered catalogue record.</summary>
        public required OverviewRecord Record { get; init; }

        /// <summary>Tab-separated overview octets without a leading article number.</summary>
        public required byte[] Overview { get; init; }
    }
}
