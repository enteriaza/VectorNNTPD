namespace VectorNNTPD.StorageService.Tests.Fixtures
{
    /// <summary>
    /// Serializes tests that mutate the process-wide <c>Serilog.Log.Logger</c> static.
    /// </summary>
    [CollectionDefinition(Name, DisableParallelization = true)]
    public sealed class SerilogCollection
    {
        /// <summary>xUnit collection name shared by host-logging and process-boundary tests.</summary>
        public const string Name = "Serilog";
    }
}
