namespace VectorNNTPD.NumberingService.Allocation
{
    /// <summary>Durable confirmation fields for one unexpired membership identity.</summary>
    /// <param name="ArticleNumber">Stored article number.</param>
    /// <param name="AllocationGeneration">Stored allocation generation.</param>
    /// <param name="State">Stored allocation state, including <see cref="AllocationState.Confirmed"/> after the first matching callback.</param>
    /// <param name="AllocatedUnixMs">UTC Unix-millisecond allocation timestamp used for allocation-to-confirm latency.</param>
    /// <param name="ProducerId">Producer identifier stored with the membership.</param>
    /// <param name="ProducerSeq">Producer sequence stored with the membership. Combined with <paramref name="ProducerId"/> this identifies the originating article operation.</param>
    internal readonly record struct MembershipConfirmation(
        ulong ArticleNumber,
        ulong AllocationGeneration,
        AllocationState State,
        long AllocatedUnixMs,
        ulong ProducerId,
        ulong ProducerSeq);

    /// <summary>One membership identity to mark confirmed after a matching catalogue callback.</summary>
    /// <param name="GroupOctets">Exact UTF-8 group octets.</param>
    /// <param name="MessageIdOctets">Exact Message-ID octets.</param>
    /// <param name="ProducerId">Producer identifier stored with the membership.</param>
    /// <param name="ProducerSeq">Producer sequence stored with the membership.</param>
    internal readonly record struct MembershipConfirmMark(
        byte[] GroupOctets,
        byte[] MessageIdOctets,
        ulong ProducerId,
        ulong ProducerSeq);

    /// <summary>Durable outcome of confirming one membership.</summary>
    /// <param name="FirstConfirmed">
    /// <see langword="true"/> when this call persisted the first confirmation of the membership.
    /// </param>
    /// <param name="ArticleCompleted">
    /// <see langword="true"/> when this first confirmation completed every membership of the originating article operation.
    /// </param>
    internal readonly record struct MembershipConfirmOutcome(bool FirstConfirmed, bool ArticleCompleted);

    /// <summary>Result of one SQLite WAL checkpoint on <c>membership.sqlite</c>.</summary>
    /// <param name="Busy">Non-zero when a reader or writer prevented the checkpoint from finishing.</param>
    /// <param name="LogPages">WAL frames present when the checkpoint ran. <c>-1</c> when the database is not in WAL mode.</param>
    /// <param name="CheckpointedPages">WAL frames copied into the main database. <c>-1</c> when the database is not in WAL mode.</param>
    /// <remarks>
    /// PASSIVE checkpointing does not truncate the WAL file. A large WAL length can remain after
    /// <paramref name="CheckpointedPages"/> has caught up with <paramref name="LogPages"/>.
    /// </remarks>
    internal readonly record struct MembershipWalCheckpointResult(int Busy, int LogPages, int CheckpointedPages);
}
