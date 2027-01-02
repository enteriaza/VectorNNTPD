using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Opens locally owned locator shards after the catalogue and partition store have started.
    /// </summary>
    internal sealed class LocatorShardApplicationService : IApplicationService, IAsyncDisposable
    {
        private readonly LocatorShardHost _host;
        private readonly OverviewDbOptions _options;
        private readonly ILogger<LocatorShardApplicationService> _logger;
        private int _started;

        /// <summary>Creates the locator shard lifecycle service.</summary>
        public LocatorShardApplicationService(
            LocatorShardHost host,
            IOptions<OverviewDbOptions> options,
            ILogger<LocatorShardApplicationService> logger)
        {
            ArgumentNullException.ThrowIfNull(host);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _host = host;
            _options = options.Value;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewLocatorShards";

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
                await _host.StartAsync(_options.DataDirectory, _options.MaxSegmentBytes, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Interlocked.Exchange(ref _started, 0);
                LocatorLogMessages.HostStartupFailed(_logger, ex);
                await _host.StopAsync().ConfigureAwait(false);
                throw;
            }
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken) => _host.StopAsync();

        /// <inheritdoc />
        public ValueTask DisposeAsync() => _host.DisposeAsync();
    }
}
