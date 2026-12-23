using System.Collections.Concurrent;
using Microsoft.Win32.SafeHandles;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Bounded cache of open segment file handles for random retrieval.
    /// Reads use <see cref="RandomAccess"/> so concurrent readers do not share a mutable Position.
    /// </summary>
    internal sealed class SegmentReadHandleCache : IDisposable
    {
        /// <summary>Cached open <see cref="FileStream"/> instances keyed by segment id.</summary>
        private readonly ConcurrentDictionary<uint, FileStream> _handles = new();
        /// <summary>Maximum retained open handles before callers must open ephemerally.</summary>
        private readonly int _maxHandles;
        /// <summary>1 after <see cref="Dispose"/>.</summary>
        private int _disposed;

        /// <summary>Creates a cache that retains at most <paramref name="maxHandles"/> open files.</summary>
        public SegmentReadHandleCache(int maxHandles = 256)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(maxHandles, 1);
            _maxHandles = maxHandles;
        }

        /// <summary>Number of currently cached open handles.</summary>
        public int Count => _handles.Count;

        /// <summary>
        /// Tries to return a cached readable handle for <paramref name="segmentId"/>.
        /// Opens and caches on miss when under capacity. Returns false when the cache is full
        /// (caller should open an ephemeral stream).
        /// </summary>
        public bool TryGetHandle(uint segmentId, string absolutePath, out SafeFileHandle handle)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_handles.TryGetValue(segmentId, out var existing))
            {
                handle = existing.SafeFileHandle;
                return true;
            }

            if (_handles.Count >= _maxHandles)
            {
                handle = null!;
                return false;
            }

            var created = Open(absolutePath);
            var cached = false;
            try
            {
                if (_handles.TryAdd(segmentId, created))
                {
                    cached = true;
                    handle = created.SafeFileHandle;
                    return true;
                }

                handle = _handles[segmentId].SafeFileHandle;
                return true;
            }
            finally
            {
                if (!cached)
                {
                    VectorNNTPD.Common.Core.DisposalHelpers.Release(created);
                }
            }
        }

        /// <summary>
        /// Removes and disposes the cached handle for <paramref name="segmentId"/> when present.
        /// Must be called before deleting the underlying segment file.
        /// </summary>
        public void Remove(uint segmentId)
        {
            if (_handles.TryRemove(segmentId, out var stream))
            {
                stream.Dispose();
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            foreach (var pair in _handles)
            {
                pair.Value.Dispose();
            }

            _handles.Clear();
        }

        /// <summary>Opens a read-shared asynchronous random-access stream for caching.</summary>
        /// <param name="absolutePath">Absolute <c>.hsg</c> path.</param>
        /// <returns>Owned <see cref="FileStream"/> (buffer size 1; position unused by RandomAccess).</returns>
        private static FileStream Open(string absolutePath) =>
            new(
                absolutePath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.ReadWrite,
                bufferSize: 1,
                FileOptions.Asynchronous | FileOptions.RandomAccess);
    }
}
