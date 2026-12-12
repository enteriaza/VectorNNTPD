namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// xUnit collection that serializes live three-node RabbitMQ cluster lab tests so exclusive
    /// <c>cache.{fqdn}</c> queues and node stop/start side effects cannot collide across fixtures.
    /// </summary>
    [CollectionDefinition("LiveRabbitMqCluster", DisableParallelization = true)]
    public sealed class LiveRabbitMqClusterCollection;
}
