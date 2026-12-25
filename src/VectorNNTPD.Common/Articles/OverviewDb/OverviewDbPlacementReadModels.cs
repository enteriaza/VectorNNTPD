namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>Catalogue server identity and membership endpoint used for production routing.</summary>
    /// <param name="ServerId">Server identity.</param>
    /// <param name="Endpoint">Membership RPC endpoint recorded in the catalogue.</param>
    internal sealed record OverviewDbPlacementServer(int ServerId, string Endpoint);

    /// <summary>Logical newsgroup placement used by publishers.</summary>
    /// <param name="NewsgroupId">Stable newsgroup identity.</param>
    /// <param name="Name">Canonical name octets.</param>
    /// <param name="TailPartitionId">Current writable tail, if assigned.</param>
    internal sealed record OverviewDbPlacementNewsgroup(ulong NewsgroupId, byte[] Name, ulong? TailPartitionId);

    /// <summary>Partition ownership snapshot used to route a frozen membership.</summary>
    /// <param name="PartitionId">Partition identity.</param>
    /// <param name="NewsgroupId">Owning newsgroup.</param>
    /// <param name="ServerId">Current owner.</param>
    /// <param name="Generation">Current generation.</param>
    /// <param name="State">Catalogue state text.</param>
    internal sealed record OverviewDbPlacementPartition(
        ulong PartitionId,
        ulong NewsgroupId,
        int ServerId,
        ulong Generation,
        string State);
}
