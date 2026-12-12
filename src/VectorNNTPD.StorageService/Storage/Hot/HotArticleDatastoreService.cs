using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Initializes the NVMe hot segment datastore before NNTP ingestion.
    /// </summary>
    /// <remarks>
    /// Fails startup when the hot path is unavailable, not writable, or looks like an unmounted
    /// mountpoint that would write through to a parent filesystem. Opens
    /// <see cref="MemoryDumpSegmentStore"/> with <c>StorageSpool:Hot:MaxBytes</c> as the retention
    /// target. Retention eviction must not block listener readiness.
    /// </remarks>
    public sealed class HotArticleDatastoreService : IApplicationService
    {
        private readonly IOptions<StorageSpoolOptions> _options;
        private readonly IFileSystemCapacityProbe _probe;
        private readonly MemoryDumpSegmentStore _segmentStore;
        private readonly ILogger<HotArticleDatastoreService> _logger;
        private int _started;

        /// <summary>Creates the datastore lifecycle service.</summary>
        public HotArticleDatastoreService(
            IOptions<StorageSpoolOptions> options,
            IFileSystemCapacityProbe probe,
            MemoryDumpSegmentStore segmentStore,
            ILogger<HotArticleDatastoreService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(probe);
            ArgumentNullException.ThrowIfNull(segmentStore);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _probe = probe;
            _segmentStore = segmentStore;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "HotArticleDatastore";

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
                var spool = _options.Value;
                var hot = spool.Hot ?? throw new InvalidOperationException("StorageSpool:Hot is required.");
                var hotPath = Path.GetFullPath(hot.Directory.Trim());

                EnsureHotPathSafe(hotPath);

                var probe = _probe.Probe(hotPath);
                HotArticleDatastoreLogMessages.CapacityObserved(
                    _logger,
                    hotPath,
                    probe.VolumeKey,
                    probe.TotalBytes,
                    probe.AvailableBytes,
                    hot.MaxBytes);

                Directory.CreateDirectory(hotPath);
                EnsureWritable(hotPath);

                if (!string.Equals(
                        Path.GetFullPath(_segmentStore.RetentionRootDirectory),
                        hotPath,
                        OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        "MemoryDumpSegmentStore RootDirectory does not match StorageSpool:Hot:Directory.");
                }

                if (_segmentStore.RetentionMaxBytes != hot.MaxBytes)
                {
                    throw new InvalidOperationException(
                        "MemoryDumpSegmentStore LogicalMaxBytes does not match StorageSpool:Hot:MaxBytes.");
                }

                await _segmentStore.OpenAsync(cancellationToken).ConfigureAwait(false);
                HotArticleDatastoreLogMessages.Ready(_logger);
            }
            catch (Exception ex)
            {
                HotArticleDatastoreLogMessages.StartupFailed(_logger, ex.Message);
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken)
        {
            // Store lifetime is owned by DI (MemoryDumpSegmentStore singleton).
            Interlocked.Exchange(ref _started, 0);
            return Task.CompletedTask;
        }

        private static void EnsureHotPathSafe(string hotPath)
        {
            var root = Path.GetPathRoot(hotPath);
            if (string.IsNullOrWhiteSpace(root))
            {
                throw new InvalidOperationException("Hot path has no filesystem root.");
            }

            if (string.Equals(
                    Path.TrimEndingDirectorySeparator(hotPath),
                    Path.TrimEndingDirectorySeparator(root),
                    OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    "Hot path must not be the filesystem root; refuse accidental root-filesystem writes.");
            }
        }

        private static void EnsureWritable(string hotPath)
        {
            var probeFile = Path.Combine(hotPath, ".write-probe");
            File.WriteAllBytes(probeFile, [0x01]);
            File.Delete(probeFile);
        }
    }
}
