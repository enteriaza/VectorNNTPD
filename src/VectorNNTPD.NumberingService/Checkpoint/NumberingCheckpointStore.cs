using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Checkpoint
{
    /// <summary>Partitioned checkpoint files. One file per newsgroup is forbidden.</summary>
    /// <remarks>
    /// Files live under <c>{dataDirectory}/checkpoints</c> as <c>part-NNN</c> plus a 16-byte <c>MANIFEST</c>.
    /// Appends flush record bytes to stable storage. A newly created partition also flushes directory metadata.
    /// Compaction writes a temporary file, flushes it, then replaces the partition through
    /// <see cref="DurableFile.ReplaceAtomically"/>.
    /// </remarks>
    internal sealed class NumberingCheckpointStore
    {
        /// <summary>Manifest length: magic, version, flags, partition count, and CRC-32C.</summary>
        private const int ManifestLength = 16;

        /// <summary>Absolute or resolved checkpoint directory under the numbering data root.</summary>
        private readonly string _directory;

        /// <summary>Fixed partition count recorded in the trusted manifest.</summary>
        private readonly int _partitionCount;

        /// <summary>Per-partition append gates. Compaction and load do not take these gates.</summary>
        private readonly object[] _partitionGates;

        /// <summary>
        /// <see langword="true"/> when the on-disk manifest is present, CRC-valid, and records
        /// <see cref="_partitionCount"/>. An untrusted manifest makes <see cref="LoadLatest"/> treat every partition as
        /// corrupt.
        /// </summary>
        private readonly bool _manifestTrusted;

        /// <summary>Opens or creates the checkpoint directory.</summary>
        /// <param name="dataDirectory">Numbering data root. Checkpoints are stored in a <c>checkpoints</c> subdirectory.</param>
        /// <param name="partitionCount">Partition count that must match a trusted manifest.</param>
        /// <exception cref="InvalidOperationException">Thrown when a write-and-flush probe of the directory fails.</exception>
        internal NumberingCheckpointStore(string dataDirectory, int partitionCount)
        {
            _partitionCount = partitionCount;
            _directory = Path.Combine(dataDirectory, "checkpoints");
            Directory.CreateDirectory(_directory);
            DurableFile.FlushDirectory(_directory);
            _partitionGates = new object[partitionCount];
            for (var i = 0; i < partitionCount; i++)
            {
                _partitionGates[i] = new object();
            }

            _manifestTrusted = EnsureManifest();
            if (!DirectoryWritable())
            {
                throw new InvalidOperationException("Checkpoint directory is not writable.");
            }
        }

        /// <summary>Gets whether the checkpoint directory can be written.</summary>
        /// <returns>
        /// <see langword="true"/> after a durable probe write, delete, and directory metadata flush.
        /// <see langword="false"/> on <see cref="IOException"/> or <see cref="UnauthorizedAccessException"/>.
        /// </returns>
        internal bool DirectoryWritable()
        {
            try
            {
                var probe = Path.Combine(_directory, ".writable");
                DurableFile.WriteAllBytesAndFlush(probe, "ok"u8);
                File.Delete(probe);
                DurableFile.FlushDirectory(_directory);
                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return false;
            }
        }

        /// <summary>Appends one durable checkpoint record for a group.</summary>
        /// <param name="record">Encoded NMCK record. Partition identity is derived from <see cref="CheckpointRecord.GroupHash"/>.</param>
        /// <remarks>
        /// Existence of the partition file is sampled before the partition gate is taken. The append then flushes
        /// file contents. Directory metadata is flushed when that sample observed a create.
        /// </remarks>
        internal void Append(CheckpointRecord record)
        {
            var partition = Partition(record.GroupHash);
            var path = PartitionPath(partition);
            var created = !File.Exists(path);
            lock (_partitionGates[partition])
            {
                DurableFile.AppendAndFlush(path, record.Encode());
                if (created)
                {
                    DurableFile.FlushDirectory(_directory);
                }
            }
        }

        /// <summary>Compacts one partition to the latest record per group.</summary>
        /// <param name="partition">Partition index.</param>
        /// <param name="latest">Latest records that belong in this partition. The caller supplies the snapshot.</param>
        /// <remarks>
        /// Writes <c>part-NNN.tmp</c>, flushes that file to stable storage, then replaces the partition file atomically
        /// and flushes directory metadata. This method does not take the partition append gate.
        /// </remarks>
        internal void Compact(int partition, IReadOnlyList<CheckpointRecord> latest)
        {
            var path = PartitionPath(partition);
            var temporary = path + ".tmp";
            using (var stream = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough))
            {
                foreach (var record in latest)
                {
                    var encoded = record.Encode();
                    stream.Write(encoded);
                }

                stream.Flush(flushToDisk: true);
            }

            DurableFile.ReplaceAtomically(temporary, path);
        }

        /// <summary>Loads trustworthy latest records. Corrupt partitions yield no records.</summary>
        /// <param name="corruptPartitions">
        /// Count of partitions that could not be trusted. An untrusted manifest sets this to the full partition count
        /// and returns an empty dictionary.
        /// </param>
        /// <returns>
        /// Latest record per group hash, keyed by uppercase hex of <see cref="CheckpointRecord.GroupHash"/>. Later
        /// records in a partition replace earlier ones for the same hash. A truncated trailing record is discarded
        /// without discarding earlier complete records. A complete invalid record drops the entire partition.
        /// </returns>
        internal IReadOnlyDictionary<string, CheckpointRecord> LoadLatest(out int corruptPartitions)
        {
            corruptPartitions = 0;
            var latest = new Dictionary<string, CheckpointRecord>(StringComparer.Ordinal);
            if (!_manifestTrusted)
            {
                corruptPartitions = _partitionCount;
                return latest;
            }

            for (var partition = 0; partition < _partitionCount; partition++)
            {
                var path = PartitionPath(partition);
                var temporary = path + ".tmp";
                if (File.Exists(temporary))
                {
                    File.Delete(temporary);
                }

                if (!File.Exists(path))
                {
                    continue;
                }

                byte[] bytes;
                try
                {
                    bytes = File.ReadAllBytes(path);
                }
                catch (IOException)
                {
                    corruptPartitions++;
                    continue;
                }

                var offset = 0;
                var partitionRecords = new List<CheckpointRecord>();
                var corrupt = false;
                while (offset < bytes.Length)
                {
                    if (!CheckpointRecord.TryDecode(bytes, ref offset, out var record, out var truncated))
                    {
                        if (!truncated)
                        {
                            corrupt = true;
                        }

                        break;
                    }

                    partitionRecords.Add(record!);
                }

                if (corrupt)
                {
                    corruptPartitions++;
                    continue;
                }

                foreach (var record in partitionRecords)
                {
                    latest[Convert.ToHexString(record.GroupHash)] = record;
                }
            }

            return latest;
        }

        /// <summary>Maps a group hash onto a checkpoint partition.</summary>
        /// <param name="groupHash">32-byte group hash. Mapping uses the first byte.</param>
        /// <returns>
        /// <c>groupHash[0]</c> when the partition count is 256; otherwise <c>groupHash[0] % partitionCount</c>.
        /// </returns>
        internal int Partition(ReadOnlySpan<byte> groupHash) =>
            _partitionCount == 256 ? groupHash[0] : groupHash[0] % _partitionCount;

        /// <summary>Builds the partition file path for <paramref name="partition"/>.</summary>
        /// <param name="partition">Zero-based partition index, formatted as three digits.</param>
        /// <returns>Path of <c>part-NNN</c> under the checkpoint directory.</returns>
        private string PartitionPath(int partition) => Path.Combine(_directory, $"part-{partition:D3}");

        /// <summary>Gets the manifest path under the checkpoint directory.</summary>
        private string ManifestPath => Path.Combine(_directory, "MANIFEST");

        /// <summary>
        /// Reads an existing manifest or writes a new one when the directory has no partition files.
        /// </summary>
        /// <returns>
        /// <see langword="true"/> when the manifest is trusted for this process's partition count.
        /// <see langword="false"/> when an existing manifest is invalid or partition files exist without a manifest.
        /// </returns>
        private bool EnsureManifest()
        {
            if (File.Exists(ManifestPath))
            {
                return TryReadManifest(out var partitionCount) && partitionCount == _partitionCount;
            }

            if (Directory.EnumerateFiles(_directory, "part-*").Any())
            {
                return false;
            }

            WriteManifest();
            return true;
        }

        /// <summary>Writes a CRC-valid NMKM v1 manifest through a flushed temporary file and atomic replace.</summary>
        private void WriteManifest()
        {
            var bytes = new byte[ManifestLength];
            "NMKM"u8.CopyTo(bytes);
            NumberingBinary.WriteUInt16(bytes.AsSpan(4), 1);
            NumberingBinary.WriteUInt16(bytes.AsSpan(6), 0);
            NumberingBinary.WriteUInt32(bytes.AsSpan(8), (uint)_partitionCount);
            NumberingCrc.WriteTrailer(bytes);
            var temporary = ManifestPath + ".tmp";
            DurableFile.WriteAllBytesAndFlush(temporary, bytes);
            DurableFile.ReplaceAtomically(temporary, ManifestPath);
        }

        /// <summary>Tries to read a CRC-valid NMKM v1 manifest.</summary>
        /// <param name="partitionCount">Partition count stored in the manifest, or 0 when the read fails.</param>
        /// <returns>
        /// <see langword="true"/> when length, magic, version 1, CRC-32C, and a positive partition count all match.
        /// Flags are not inspected.
        /// </returns>
        private bool TryReadManifest(out int partitionCount)
        {
            partitionCount = 0;
            try
            {
                var bytes = File.ReadAllBytes(ManifestPath);
                if (bytes.Length != ManifestLength
                    || !bytes.AsSpan(0, 4).SequenceEqual("NMKM"u8)
                    || NumberingBinary.ReadUInt16(bytes.AsSpan(4)) != 1
                    || !NumberingCrc.TrailerMatches(bytes))
                {
                    return false;
                }

                partitionCount = (int)NumberingBinary.ReadUInt32(bytes.AsSpan(8));
                return partitionCount > 0;
            }
            catch (IOException)
            {
                return false;
            }
        }
    }

    /// <summary>Startup recovery that never reuses a possibly exposed number.</summary>
    /// <remarks>
    /// A checkpoint is resumed only when <see cref="IsTrustworthy"/> holds. Otherwise the unprovable remainder of the
    /// previously reserved range is abandoned and allocation resumes at durable <c>reserved_high + 1</c>.
    /// </remarks>
    internal static class NumberingRecovery
    {
        /// <summary>
        /// Recovers allocator cursors from checkpoints and durable <c>reserved_high</c>.
        /// Unprovable ranges are abandoned.
        /// </summary>
        /// <param name="allocatorRows">Durable allocator rows loaded after ownership. Rows with <c>reserved_high</c> 0 are skipped.</param>
        /// <param name="checkpoints">Latest trusted checkpoint records keyed by uppercase hex group hash.</param>
        /// <param name="ownerGeneration">Current owner-generation fencing token applied to every recovered group.</param>
        /// <param name="unixMs">UTC Unix-millisecond timestamp written onto recovered allocator state.</param>
        /// <returns>Recovered per-group allocator state. Gaps from abandoned ranges are acceptable.</returns>
        internal static IReadOnlyList<GroupAllocatorState> Recover(
            IReadOnlyList<AllocatorCheckpoint> allocatorRows,
            IReadOnlyDictionary<string, CheckpointRecord> checkpoints,
            ulong ownerGeneration,
            long unixMs)
        {
            var recovered = new List<GroupAllocatorState>();
            foreach (var row in allocatorRows)
            {
                if (row.ReservedHigh == 0)
                {
                    continue;
                }

                checkpoints.TryGetValue(Convert.ToHexString(row.GroupHash), out var checkpoint);
                var resume = checkpoint is not null && IsTrustworthy(checkpoint, row);
                var nextArticle = resume ? checkpoint!.NextArticle : row.ReservedHigh + 1;
                var allocatedHigh = resume ? checkpoint!.AllocatedHigh : row.ReservedHigh;
                if (nextArticle == 0)
                {
                    nextArticle = row.ReservedHigh + 1;
                    allocatedHigh = row.ReservedHigh;
                    resume = false;
                }

                recovered.Add(new GroupAllocatorState
                {
                    GroupHash = row.GroupHash,
                    GroupOctets = row.GroupOctets,
                    ReservedHigh = row.ReservedHigh,
                    AllocatedHigh = allocatedHigh,
                    PublishedHigh = row.PublishedHigh,
                    AvailableHigh = resume ? checkpoint!.AvailableHigh : row.AvailableHigh,
                    NextAllocationGeneration = resume
                        ? Math.Max(checkpoint!.NextAllocationGeneration, row.NextAllocationGeneration)
                        : Math.Max(row.NextAllocationGeneration, allocatedHigh + 1),
                    AvailabilityVersion = resume ? checkpoint!.AvailabilityVersion : row.AvailabilityVersion,
                    NextArticle = nextArticle,
                    NextRangeSize = row.NextRangeSize,
                    OwnerGeneration = ownerGeneration,
                    UpdatedUnixMs = unixMs,
                    LastCheckpointAllocatedHigh = (long)allocatedHigh,
                    AllocationWindowStartUnixMs = unixMs,
                });
            }

            return recovered;
        }

        /// <summary>
        /// Determines whether a checkpoint can resume allocation without reusing a possibly exposed number.
        /// </summary>
        /// <param name="checkpoint">Decoded checkpoint record.</param>
        /// <param name="allocator">Durable allocator row for the same group.</param>
        /// <returns>
        /// <see langword="true"/> when group identity matches, <c>allocated_high &lt;= reserved_high</c>, checkpoint
        /// <c>reserved_high</c> equals durable <c>reserved_high</c>, and <c>next_article</c> is 1 for a never-allocated
        /// group or <c>allocated_high + 1</c> otherwise. Checkpoint owner generation is not compared.
        /// </returns>
        private static bool IsTrustworthy(CheckpointRecord checkpoint, AllocatorCheckpoint allocator)
        {
            if (!checkpoint.GroupHash.AsSpan().SequenceEqual(allocator.GroupHash)
                || !checkpoint.GroupOctets.AsSpan().SequenceEqual(allocator.GroupOctets))
            {
                return false;
            }

            if (checkpoint.AllocatedHigh > checkpoint.ReservedHigh || checkpoint.ReservedHigh != allocator.ReservedHigh)
            {
                return false;
            }

            if (checkpoint.AllocatedHigh == 0)
            {
                return checkpoint.NextArticle == 1;
            }

            return checkpoint.NextArticle == checkpoint.AllocatedHigh + 1;
        }

        /// <summary>
        /// Raises recovered cursors so they cannot allocate a number already stored in membership.
        /// </summary>
        /// <param name="recovered">Recovered per-group allocator state. Mutated in place.</param>
        /// <param name="membershipAllocatedHigh">Highest membership article number keyed by uppercase hex group octets.</param>
        /// <exception cref="InvalidOperationException">
        /// Thrown when a membership article number exceeds the recovered reservation, or when membership
        /// exists for a group that recovery did not restore.
        /// </exception>
        /// <remarks>
        /// A checkpoint can be internally trustworthy and still lag durable membership after a crash
        /// that occurred before the next checkpoint write. Those lagged numbers were already exposed
        /// and must not be reused. An abandoned range whose allocated high-water is already at least
        /// the membership high-water is left unchanged.
        /// </remarks>
        internal static void RaiseCursorsFromMembership(
            IReadOnlyList<GroupAllocatorState> recovered,
            IReadOnlyDictionary<string, ulong> membershipAllocatedHigh)
        {
            ArgumentNullException.ThrowIfNull(recovered);
            ArgumentNullException.ThrowIfNull(membershipAllocatedHigh);
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var group in recovered)
            {
                var key = Convert.ToHexString(group.GroupOctets);
                seen.Add(key);
                if (!membershipAllocatedHigh.TryGetValue(key, out var membershipHigh) || membershipHigh <= group.AllocatedHigh)
                {
                    continue;
                }

                if (membershipHigh > group.ReservedHigh)
                {
                    throw new InvalidOperationException("Membership article number exceeds the durable reservation high-water.");
                }

                group.AllocatedHigh = membershipHigh;
                group.NextArticle = membershipHigh == ulong.MaxValue ? 0UL : membershipHigh + 1UL;
                group.LastCheckpointAllocatedHigh = (long)membershipHigh;
                if (group.NextAllocationGeneration <= membershipHigh)
                {
                    group.NextAllocationGeneration = membershipHigh == ulong.MaxValue ? ulong.MaxValue : membershipHigh + 1UL;
                }
            }

            foreach (var pair in membershipAllocatedHigh)
            {
                if (!seen.Contains(pair.Key))
                {
                    throw new InvalidOperationException("Membership identity exists for a group without a recovered allocator reservation.");
                }
            }
        }
    }
}
