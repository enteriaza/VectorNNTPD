namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>Version 1 log segment header.</summary>
    public sealed class LogSegmentHeader
    {
        /// <summary>Ownership partition.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Segment identity within the partition.</summary>
        public ulong SegmentId { get; init; }

        /// <summary>First log sequence stored in the segment.</summary>
        public ulong FirstLogSeq { get; init; }

        /// <summary>Creation time as unsigned Unix seconds.</summary>
        public ulong CreatedUnix { get; init; }
    }

    /// <summary>One expanded catalogue record stored in a log frame.</summary>
    public sealed class LogPayload
    {
        /// <summary>Live or Historical.</summary>
        public SourceKind SourceKind { get; init; }

        /// <summary>Canonical or Raw Date mode.</summary>
        public DateMode DateMode { get; init; }

        /// <summary>Sequence within the partition log.</summary>
        public ulong LogSeq { get; init; }

        /// <summary>Stable newsgroup identity.</summary>
        public uint GroupId { get; init; }

        /// <summary>Signed UTC Unix seconds.</summary>
        public long CanonicalUtc { get; init; }

        /// <summary>Overview <c>:bytes</c>.</summary>
        public uint Bytes { get; init; }

        /// <summary>Overview <c>:lines</c>.</summary>
        public uint Lines { get; init; }

        /// <summary>Overview Subject octets.</summary>
        public required byte[] Subject { get; init; }

        /// <summary>Overview From octets.</summary>
        public required byte[] From { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Overview References octets.</summary>
        public required byte[] References { get; init; }

        /// <summary>Original Date octets when Raw; otherwise empty.</summary>
        public required byte[] DateRaw { get; init; }

        /// <summary>Authoritative article number assigned before append. Zero means unnumbered.</summary>
        public ulong ArticleNumber { get; init; }
    }
}
