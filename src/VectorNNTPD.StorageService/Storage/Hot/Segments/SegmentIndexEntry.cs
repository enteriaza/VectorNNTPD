namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Authoritative in-memory locator for one published article record.</summary>
    /// <param name="SegmentId">Owning segment file id.</param>
    /// <param name="RecordOffset">Absolute file offset of the record header magic.</param>
    /// <param name="PayloadLength">Payload octet count (<see cref="HotArticlePayloadFormat.NntpWireStuffedV1"/>).</param>
    public readonly record struct SegmentIndexEntry(uint SegmentId, long RecordOffset, int PayloadLength)
    {
        /// <summary>Absolute file offset of the first payload octet.</summary>
        public long PayloadOffset => RecordOffset + SegmentRecordFormat.RecordHeaderSize;

        /// <summary>Total on-disk record size including header and trailer.</summary>
        public long RecordLength => SegmentRecordFormat.RecordSize(PayloadLength);
    }
}
