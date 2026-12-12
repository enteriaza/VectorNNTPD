using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>Durable article → segment locator row.</summary>
    /// <param name="ArticleKey">BLAKE3-256 Message-ID digest.</param>
    /// <param name="SegmentId">Owning segment.</param>
    /// <param name="RecordOffset">Byte offset of the record header magic.</param>
    /// <param name="RecordLength">Complete stored record length.</param>
    /// <param name="PayloadOffset">Offset of the first payload octet.</param>
    /// <param name="PayloadLength">Payload length.</param>
    /// <param name="CreatedUtc">Index insertion time.</param>
    public readonly record struct IndexedArticleRow(
        HashedMessageId ArticleKey,
        uint SegmentId,
        long RecordOffset,
        long RecordLength,
        long PayloadOffset,
        int PayloadLength,
        DateTimeOffset CreatedUtc);
}
