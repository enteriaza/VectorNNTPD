using System.Globalization;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Local OverviewDB store that opens ownership partitions under one data directory.
    /// </summary>
    /// <remarks>
    /// Partition placement is local directory metadata unless a live placement catalogue is supplied.
    /// When a catalogue is supplied, partition open and durable ingest use that authority and fail closed
    /// if ownership cannot be confirmed on the MySQL primary.
    /// In-process partition lookup is not a cross-process writer guarantee. Each partition open acquires
    /// an exclusive directory lock that a second process cannot take until the first writer disposes or exits.
    /// </remarks>
    public sealed class OverviewStore : IAsyncDisposable
    {
        private readonly string _root;
        private readonly PartitionOptions _defaults;
        private readonly Dictionary<ulong, OverviewPartition> _partitions = [];
        private readonly SemaphoreSlim _gate = new(1, 1);
        private bool _closed;

        private OverviewStore(string root, PartitionOptions defaults)
        {
            _root = root;
            _defaults = defaults;
        }

        /// <summary>Data directory that holds partition roots.</summary>
        public string DataDirectory => _root;

        /// <summary>Opens the store root. Partitions are opened on first use.</summary>
        /// <param name="dataDirectory">Store root.</param>
        /// <param name="defaults">Default partition options. Directory and PartitionId are replaced per partition.</param>
        /// <returns>The opened store.</returns>
        public static Task<OverviewStore> OpenAsync(string dataDirectory, PartitionOptions? defaults = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
            Directory.CreateDirectory(dataDirectory);
            Directory.CreateDirectory(Path.Combine(dataDirectory, "partitions"));
            var template = defaults ?? new PartitionOptions { Directory = dataDirectory };
            return Task.FromResult(new OverviewStore(dataDirectory, template));
        }

        /// <summary>
        /// Opens and recovers every partition directory already present under the store root.
        /// </summary>
        /// <returns>A task that completes when every existing partition has recovered.</returns>
        /// <exception cref="OverviewStoreException">
        /// Thrown when a partitions child directory name is not a canonical 16-digit hexadecimal partition identity,
        /// or when a partition fails recovery.
        /// </exception>
        /// <remarks>
        /// <see cref="OpenAsync"/> creates the store root only. Partition log recovery runs when a partition is opened.
        /// Host startup calls this method so recovery of existing local data finishes before the application reports running.
        /// </remarks>
        public async Task RecoverExistingPartitionsAsync()
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            var partitionsRoot = Path.Combine(_root, "partitions");
            if (!Directory.Exists(partitionsRoot))
            {
                return;
            }

            foreach (var directory in Directory.EnumerateDirectories(partitionsRoot))
            {
                var name = Path.GetFileName(directory);
                if (name.Length != 16
                    || !ulong.TryParse(name, NumberStyles.HexNumber, CultureInfo.InvariantCulture, out var partitionId)
                    || !string.Equals(name, partitionId.ToString("x16", CultureInfo.InvariantCulture), StringComparison.Ordinal))
                {
                    throw new OverviewStoreException(
                        $"Partition directory '{name}' is not a canonical 16-digit hexadecimal partition identity.");
                }

                await GetPartitionAsync(partitionId).ConfigureAwait(false);
            }
        }

        /// <summary>Opens or returns one partition.</summary>
        /// <param name="partitionId">Ownership partition identity.</param>
        /// <returns>The opened partition.</returns>
        public async Task<OverviewPartition> GetPartitionAsync(ulong partitionId)
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            await _gate.WaitAsync().ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                if (_partitions.TryGetValue(partitionId, out var existing))
                {
                    return existing;
                }

                var directory = Path.Combine(_root, "partitions", $"{partitionId:x16}");
                var partition = await OverviewPartition.OpenAsync(new PartitionOptions
                {
                    Directory = directory,
                    PartitionId = partitionId,
                    MaxPendingRecords = _defaults.MaxPendingRecords,
                    CommitInterval = _defaults.CommitInterval,
                    MaxSegmentBytes = _defaults.MaxSegmentBytes,
                    MaxPendingBatches = _defaults.MaxPendingBatches,
                    MaxPendingBytes = _defaults.MaxPendingBytes,
                    Clock = _defaults.Clock,
                    Storage = _defaults.Storage,
                    Placement = _defaults.Placement,
                    Generation = _defaults.Generation,
                }).ConfigureAwait(false);
                _partitions[partitionId] = partition;
                return partition;
            }
            finally
            {
                _gate.Release();
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            await _gate.WaitAsync().ConfigureAwait(false);
            try
            {
                if (_closed)
                {
                    return;
                }

                _closed = true;
                foreach (var partition in _partitions.Values)
                {
                    await partition.DisposeAsync().ConfigureAwait(false);
                }

                _partitions.Clear();
            }
            finally
            {
                _gate.Release();
                _gate.Dispose();
            }
        }
    }
}
