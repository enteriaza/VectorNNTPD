namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>Serializes live numbering tests that share RabbitMQ topology and live MySQL catalogue rows.</summary>
    [CollectionDefinition("NumberingLive", DisableParallelization = true)]
    public sealed class NumberingLiveCollection
    {
    }
}
