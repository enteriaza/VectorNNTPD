namespace VectorNNTPD.OverviewDbService.Tests.Fixtures
{
    /// <summary>Serializes tests that replace the process Serilog logger.</summary>
    [CollectionDefinition(Name, DisableParallelization = true)]
    public sealed class SerilogCollection
    {
        /// <summary>xUnit collection name shared by host-logging and process-boundary tests.</summary>
        public const string Name = "Serilog";
    }
}
