using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Hosting
{
    /// <summary>
    /// Registers <see cref="RabbitMqOptions"/> as a MySQL-only mutable singleton (no JSON/env/CLI bind).
    /// </summary>
    internal static class RabbitMqOptionsServiceCollectionExtensions
    {
        /// <summary>
        /// Adds a process-wide <see cref="RabbitMqOptions"/> instance that shared-config Publish mutates.
        /// </summary>
        /// <param name="services">DI collection.</param>
        /// <returns>The same <paramref name="services"/>.</returns>
        /// <remarks>
        /// Does not call <c>BindConfiguration</c> or <c>ValidateOnStart</c>. Seeds non-secret
        /// <see cref="NntpSharedRabbitMqConnectivity.Placeholder"/> /
        /// <see cref="NntpSharedRabbitMqWorkload.Placeholder"/> so DI composition and Article Work
        /// topology derivation succeed before the first MySQL Publish. Production hosts must still
        /// publish a validated <c>nntpsharedconfig</c> snapshot before starting
        /// <see cref="RabbitMqService"/>; missing or invalid MySQL configuration fails startup.
        /// </remarks>
        internal static IServiceCollection AddMysqlExclusiveRabbitMqOptions(this IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);

            services.TryAddSingleton(static _ =>
            {
                var options = new RabbitMqOptions();
                NntpSharedRabbitMqConnectivity.Placeholder.CopyTo(
                    options,
                    NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
                    NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword);
                NntpSharedRabbitMqWorkload.Placeholder.CopyTo(options);
                return options;
            });
            services.TryAddSingleton<IOptions<RabbitMqOptions>>(static sp =>
                new OptionsWrapper<RabbitMqOptions>(sp.GetRequiredService<RabbitMqOptions>()));

            return services;
        }
    }
}
