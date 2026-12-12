namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>Serializes live RabbitMQ cluster lab tests to avoid exclusive-queue collisions.</summary>
    [CollectionDefinition("LiveRabbitMqCluster", DisableParallelization = true)]
    public sealed class LiveRabbitMqClusterCollection;
}
