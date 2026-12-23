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
    /// <see cref="MemoryDumpSegmentStore"/> with <c>StorageServer:StorageSpool:RWCache:MaxBytes</c> as the
    /// retention target. Normal open loads the published index from the authoritative SQLite database only
    /// (no published <c>.hsg</c> content scan). Retention eviction must not block listener readiness.
    /// Hot publication durability defaults to page-cache
    /// (<see cref="StorageRWCacheOptions.FlushToDiskOnPublish"/> = <see langword="false"/>).
    /// </remarks>
    public sealed class HotArticleDatastoreService : IApplicationService
    {
        /// <summary>Bound spool options (hot directory and retention ceiling).</summary>
        private readonly IOptions<StorageSpoolOptions> _options;

        /// <summary>Filesystem capacity probe used for startup diagnostics.</summary>
        private readonly IFileSystemCapacityProbe _probe;

        /// <summary>Hot/cold segment store opened during <see cref="StartAsync"/>.</summary>
        private readonly MemoryDumpSegmentStore _segmentStore;

        /// <summary>Structured logger.</summary>
        private readonly ILogger<HotArticleDatastoreService> _logger;

        /// <summary>0 = not started; 1 = start completed or in progress (idempotent).</summary>
        private int _started;

        /// <summary>Creates the datastore lifecycle service.</summary>
        /// <param name="options">Spool options including hot directory and MaxBytes.</param>
        /// <param name="probe">Filesystem capacity probe.</param>
        /// <param name="segmentStore">DI-owned segment store singleton.</param>
        /// <param name="logger">Structured logger.</param>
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
                var rwCache = spool.RWCache
                    ?? throw new InvalidOperationException("StorageServer:StorageSpool:RWCache is required.");
                var hotPath = Path.GetFullPath(rwCache.Path.Trim());

                EnsureHotPathSafe(hotPath);

                var probe = _probe.Probe(hotPath);
                HotArticleDatastoreLogMessages.CapacityObserved(
                    _logger,
                    hotPath,
                    probe.VolumeKey,
                    probe.TotalBytes,
                    probe.AvailableBytes,
                    rwCache.MaxBytes);

                Directory.CreateDirectory(hotPath);
                EnsureWritable(hotPath);

                if (!string.Equals(
                        Path.GetFullPath(_segmentStore.RetentionRootDirectory),
                        hotPath,
                        OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        "MemoryDumpSegmentStore RootDirectory does not match StorageServer:StorageSpool:RWCache:Path.");
                }

                if (_segmentStore.RetentionMaxBytes != rwCache.MaxBytes)
                {
                    throw new InvalidOperationException(
                        "MemoryDumpSegmentStore LogicalMaxBytes does not match StorageServer:StorageSpool:RWCache:MaxBytes.");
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

        /// <summary>
        /// Rejects filesystem-root hot paths that would risk writing through an unmounted mountpoint.
        /// </summary>
        /// <param name="hotPath">Resolved hot directory.</param>
        /// <exception cref="InvalidOperationException">Thrown when the path is unsafe.</exception>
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

        /// <summary>Probes write access by creating and deleting a small probe file.</summary>
        /// <param name="hotPath">Resolved hot directory that must already exist.</param>
        private static void EnsureWritable(string hotPath)
        {
            var probeFile = StorageRelativePath.CombineUnder(hotPath, ".write-probe");
            File.WriteAllBytes(probeFile, [0x01]);
            File.Delete(probeFile);
        }
    }
}
