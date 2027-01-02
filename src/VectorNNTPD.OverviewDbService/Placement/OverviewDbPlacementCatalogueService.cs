using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>
    /// Verifies the MySQL placement catalogue and registers this server before the store opens.
    /// </summary>
    /// <remarks>
    /// Startup fails closed when the primary, schema, or server registration cannot be confirmed.
    /// This service does not cache ownership for later writes.
    /// </remarks>
    internal sealed class OverviewDbPlacementCatalogueService : IApplicationService
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly OverviewDbOptions _options;
        private readonly ILogger<OverviewDbPlacementCatalogueService> _logger;
        private int _started;

        /// <summary>Creates the catalogue startup service.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="options">Validated host options.</param>
        /// <param name="logger">Lifecycle logger.</param>
        public OverviewDbPlacementCatalogueService(
            IOverviewDbPlacementCatalogue catalogue,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewDbPlacementCatalogueService> logger)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _options = options.Value;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewDbPlacementCatalogue";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            try
            {
                await _catalogue.VerifySchemaAsync(cancellationToken).ConfigureAwait(false);
                var locatorEndpoint = OverviewDbOptionsValidator.FormatEndpoint(
                    _options.LocatorAdvertisedAddress,
                    _options.LocatorAdvertisedPort);
                var registered = await _catalogue.EnsureLocalServerAsync(
                        _options.QueryEndpoint,
                        locatorEndpoint,
                        cancellationToken)
                    .ConfigureAwait(false);
                if (string.IsNullOrWhiteSpace(registered.LocatorEndpoint))
                {
                    throw new OverviewDbPlacementException(
                        "Advertised locator endpoint is missing after registration. Writes fail closed.");
                }

                var owned = await _catalogue.ListLocallyOwnedLocatorShardsAsync(cancellationToken).ConfigureAwait(false);
                PlacementLogMessages.CatalogueReady(_logger, _catalogue.LocalServerId, OverviewDbPlacementLimits.SchemaVersion);
                PlacementLogMessages.LocatorCatalogueReady(
                    _logger,
                    _catalogue.LocalServerId,
                    OverviewDbPlacementLimits.SchemaVersion,
                    OverviewDbPlacementLimits.InitialLocatorShardCount,
                    owned.Length);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Interlocked.Exchange(ref _started, 0);
                PlacementLogMessages.CatalogueStartupFailed(_logger, ex);
                throw;
            }
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
