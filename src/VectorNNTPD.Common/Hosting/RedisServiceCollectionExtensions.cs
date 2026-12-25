using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Redis;

namespace VectorNNTPD.Common.Hosting
{
    /// <summary>
    /// Registers shared Redis connection infrastructure.
    /// </summary>
    internal static class RedisServiceCollectionExtensions
    {
        /// <summary>
        /// Binds the top-level <c>Redis</c> section and adds the Redis connection factory
        /// and <see cref="RedisService"/> as singletons.
        /// </summary>
        /// <param name="services">The service collection.</param>
        /// <returns>The same <paramref name="services"/> instance.</returns>
        /// <remarks>
        /// Does not connect to Redis or register <c>IApplicationService</c>. Applications
        /// add <see cref="RedisService"/> as an application service when Redis is a
        /// startup dependency. One process uses one shared connection.
        /// </remarks>
        internal static IServiceCollection AddRedisInfrastructure(this IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);

            services
                .AddOptions<RedisOptions>()
                .BindConfiguration(RedisOptions.SectionName)
                .ValidateOnStart();
            services.TryAddSingleton<IValidateOptions<RedisOptions>, RedisOptionsValidator>();
            services.TryAddSingleton<IRedisConnectionFactory, StackExchangeRedisConnectionFactory>();
            services.TryAddSingleton<RedisService>();
            services.TryAddSingleton<IRedisService>(static sp => sp.GetRequiredService<RedisService>());

            return services;
        }
    }
}
