using System.Globalization;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Processes operator rebuild requests dropped under the OverviewDB data directory.
    /// </summary>
    /// <remarks>
    /// The watcher never retries a failed attempt and never marks a shard Open because a caller disconnected.
    /// Request and status files contain shard identity and outcome only.
    /// </remarks>
    internal sealed class OverviewLocatorRebuildOperatorService : IApplicationService, IAsyncDisposable
    {
        private readonly IOverviewLocatorRebuild _rebuild;
        private readonly OverviewDbOptions _options;
        private readonly ILogger<OverviewLocatorRebuildOperatorService> _logger;
        private readonly CancellationTokenSource _cts = new();
        private Task? _loop;
        private int _started;
        private int _disposed;

        /// <summary>Creates the operator request processor.</summary>
        /// <param name="rebuild">Rebuild coordinator.</param>
        /// <param name="options">Host options.</param>
        /// <param name="logger">Operator logger.</param>
        public OverviewLocatorRebuildOperatorService(
            IOverviewLocatorRebuild rebuild,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewLocatorRebuildOperatorService> logger)
        {
            ArgumentNullException.ThrowIfNull(rebuild);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _rebuild = rebuild;
            _options = options.Value;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewLocatorRebuild";

        /// <inheritdoc />
        public Task? Execution => _loop;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            _loop = Task.Run(() => RunAsync(_cts.Token), CancellationToken.None);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            if (_loop is not null)
            {
                try
                {
                    await _loop.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is OperationCanceledException or TimeoutException)
                {
                    _ = ex;
                }
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _cts.Dispose();
        }

        private async Task RunAsync(CancellationToken cancellationToken)
        {
            var root = ApplicationLocalPath.ResolveApplicationLocalPath(_options.DataDirectory, AppContext.BaseDirectory);
            var control = Path.Combine(root, "control");
            Directory.CreateDirectory(control);
            var requestPath = Path.Combine(control, "locator-rebuild.request");
            var statusPath = Path.Combine(control, "locator-rebuild.status");
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    if (File.Exists(requestPath))
                    {
                        await ProcessRequestAsync(requestPath, statusPath, cancellationToken).ConfigureAwait(false);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    LocatorLogMessages.RebuildFailed(_logger, 0, 0, "Operator rebuild request failed.");
                    _ = ex;
                }

                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }

        private async Task ProcessRequestAsync(string requestPath, string statusPath, CancellationToken cancellationToken)
        {
            var text = await File.ReadAllTextAsync(requestPath, cancellationToken).ConfigureAwait(false);
            File.Delete(requestPath);
            if (!TryParseShardId(text, out var shardId))
            {
                await File.WriteAllTextAsync(statusPath, "status=Failed" + Environment.NewLine, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            var result = await _rebuild.RebuildAsync(shardId, cancellationToken).ConfigureAwait(false);
            var status =
                "shardId=" + result.ShardId.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "status=" + result.Status + Environment.NewLine
                + "generation=" + result.Generation.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "partitionsEnumerated=" + result.PartitionsEnumerated.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "partitionsVerified=" + result.PartitionsVerified.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "referencesReconstructed=" + result.ReferencesReconstructed.ToString(CultureInfo.InvariantCulture) + Environment.NewLine;
            await File.WriteAllTextAsync(statusPath, status, cancellationToken).ConfigureAwait(false);
        }

        private static bool TryParseShardId(string text, out ulong shardId)
        {
            shardId = 0;
            foreach (var line in text.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
            {
                var trimmed = line.Trim();
                if (trimmed.StartsWith("shardId=", StringComparison.OrdinalIgnoreCase)
                    && ulong.TryParse(trimmed["shardId=".Length..], CultureInfo.InvariantCulture, out shardId)
                    && shardId != 0)
                {
                    return true;
                }
            }

            return ulong.TryParse(text.Trim(), CultureInfo.InvariantCulture, out shardId) && shardId != 0;
        }
    }
}
