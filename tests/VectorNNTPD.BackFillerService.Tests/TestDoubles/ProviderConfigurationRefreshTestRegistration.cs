using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using VectorNNTPD.BackFillerService.Accounts;

namespace VectorNNTPD.BackFillerService.Tests.TestDoubles
{
    /// <summary>
    /// Registers a composite <see cref="IProviderConfigurationRefreshSource"/> over the current account and
    /// shared-configuration DI entries so host tests that replace those fakes still drive refresh.
    /// </summary>
    internal static class ProviderConfigurationRefreshTestRegistration
    {
        /// <summary>
        /// Replaces any production MySQL refresh source with a composite of the registered
        /// <see cref="IProviderAccountSource"/> and <see cref="IBackFillerSharedConfigurationSource"/>.
        /// </summary>
        /// <param name="services">Host service collection after fake account/shared sources are registered.</param>
        internal static void UseCompositeRefreshSource(IServiceCollection services)
        {
            ArgumentNullException.ThrowIfNull(services);
            services.RemoveAll<IProviderConfigurationRefreshSource>();
            services.AddSingleton<IProviderConfigurationRefreshSource>(static provider =>
                new CompositeProviderConfigurationRefreshSource(
                    provider.GetRequiredService<IProviderAccountSource>(),
                    provider.GetRequiredService<IBackFillerSharedConfigurationSource>()));
        }

        /// <summary>Builds a composite refresh source from explicit test doubles.</summary>
        /// <param name="accounts">Fake or scripted account source.</param>
        /// <param name="shared">Fake or fixed shared-configuration source.</param>
        /// <returns>Refresh source for direct <see cref="ProviderAccountConfigurationService"/> construction.</returns>
        internal static IProviderConfigurationRefreshSource Compose(
            IProviderAccountSource accounts,
            IBackFillerSharedConfigurationSource shared) =>
            new CompositeProviderConfigurationRefreshSource(accounts, shared);
    }
}
