using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.Common.Hosting
{
    /// <summary>
    /// Registers MySQL-exclusive RabbitMQ options with atomic snapshot publication (no JSON/env/CLI bind).
    /// </summary>
    internal static class RabbitMqOptionsServiceCollectionExtensions
    {
        /// <summary>
        /// Adds the process-wide <see cref="RabbitMqSharedOptionsStore"/> as <see cref="IOptions{RabbitMqOptions}"/>.
        /// </summary>
        /// <param name="services">DI collection.</param>
        /// <returns>The same <paramref name="services"/>.</returns>
        /// <remarks>
        /// Does not call <c>BindConfiguration</c> or <c>ValidateOnStart</c>. Seeds Placeholder connectivity/workload
        /// so DI composition and Article Work topology derivation succeed before the first MySQL Publish.
        /// Production hosts must publish a validated <c>nntpsharedconfig</c> snapshot before starting
        /// <see cref="RabbitMqService"/>; missing or invalid MySQL configuration fails startup.
        /// Writers replace the entire options reference via <see cref="RabbitMqSharedOptionsStore.Publish"/>;
        /// they must not mutate a published instance field-by-field.
        /// </remarks>
        internal static IServiceCollection AddMysqlExclusiveRabbitMqOptions(this IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);

            services.TryAddSingleton(static _ =>
                new RabbitMqSharedOptionsStore(RabbitMqOptions.CreateExclusivePlaceholder()));
            services.TryAddSingleton<IOptions<RabbitMqOptions>>(static sp =>
                sp.GetRequiredService<RabbitMqSharedOptionsStore>());

            return services;
        }
    }
}
