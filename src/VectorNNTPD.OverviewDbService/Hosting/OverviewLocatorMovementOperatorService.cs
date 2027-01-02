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
    /// Processes operator movement requests dropped under the OverviewDB data directory.
    /// </summary>
    /// <remarks>
    /// The watcher recovers unresolved durable movements after start. Request and status files contain
    /// shard identity, destination identity, and outcome only. Cancellation after the ownership switch is refused.
    /// </remarks>
    internal sealed class OverviewLocatorMovementOperatorService : IApplicationService, IAsyncDisposable
    {
        private readonly IOverviewLocatorMovement _movement;
        private readonly OverviewDbOptions _options;
        private readonly ILogger<OverviewLocatorMovementOperatorService> _logger;
        private readonly CancellationTokenSource _cts = new();
        private Task? _loop;
        private int _started;
        private int _disposed;

        /// <summary>Creates the operator request processor.</summary>
        public OverviewLocatorMovementOperatorService(
            IOverviewLocatorMovement movement,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewLocatorMovementOperatorService> logger)
        {
            ArgumentNullException.ThrowIfNull(movement);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            _movement = movement;
            _options = options.Value;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "OverviewLocatorMovement";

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
            try
            {
                await _movement.RecoverAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LocatorLogMessages.MoveFailed(_logger, 0, 0, "Locator movement recovery failed.");
                _ = ex;
            }

            var root = ApplicationLocalPath.ResolveApplicationLocalPath(_options.DataDirectory, AppContext.BaseDirectory);
            var control = Path.Combine(root, "control");
            Directory.CreateDirectory(control);
            var requestPath = Path.Combine(control, "locator-move.request");
            var statusPath = Path.Combine(control, "locator-move.status");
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
                    LocatorLogMessages.MoveFailed(_logger, 0, 0, "Operator movement request failed.");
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
            if (!TryParseRequest(text, out var shardId, out var destinationServerId, out var cancel))
            {
                await File.WriteAllTextAsync(statusPath, "status=Failed" + Environment.NewLine, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }

            if (cancel)
            {
                var accepted = _movement.TryCancel(shardId);
                var progress = _movement.TryGetProgress(shardId);
                var status =
                    "shardId=" + shardId.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                    + "cancelAccepted=" + (accepted ? "true" : "false") + Environment.NewLine
                    + "phase=" + (progress?.Phase ?? string.Empty) + Environment.NewLine;
                await File.WriteAllTextAsync(statusPath, status, cancellationToken).ConfigureAwait(false);
                return;
            }

            var result = await _movement.MoveAsync(shardId, destinationServerId, cancellationToken).ConfigureAwait(false);
            var completed =
                "shardId=" + result.ShardId.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "movementId=" + result.MovementId.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "destinationServerId=" + result.DestinationServerId.ToString(CultureInfo.InvariantCulture) + Environment.NewLine
                + "status=" + result.Status + Environment.NewLine
                + "phase=" + result.Phase + Environment.NewLine
                + "recordsCopied=" + result.RecordsCopied.ToString(CultureInfo.InvariantCulture) + Environment.NewLine;
            await File.WriteAllTextAsync(statusPath, completed, cancellationToken).ConfigureAwait(false);
        }

        private static bool TryParseRequest(
            string text,
            out ulong shardId,
            out int destinationServerId,
            out bool cancel)
        {
            shardId = 0;
            destinationServerId = 0;
            cancel = false;
            foreach (var line in text.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries))
            {
                var trimmed = line.Trim();
                if (trimmed.StartsWith("shardId=", StringComparison.OrdinalIgnoreCase))
                {
                    _ = ulong.TryParse(trimmed["shardId=".Length..], CultureInfo.InvariantCulture, out shardId);
                }
                else if (trimmed.StartsWith("destinationServerId=", StringComparison.OrdinalIgnoreCase))
                {
                    _ = int.TryParse(trimmed["destinationServerId=".Length..], CultureInfo.InvariantCulture, out destinationServerId);
                }
                else if (trimmed.Equals("cancel=true", StringComparison.OrdinalIgnoreCase)
                    || trimmed.Equals("cancel=1", StringComparison.OrdinalIgnoreCase))
                {
                    cancel = true;
                }
            }

            return shardId != 0 && (cancel || destinationServerId != 0);
        }
    }
}
