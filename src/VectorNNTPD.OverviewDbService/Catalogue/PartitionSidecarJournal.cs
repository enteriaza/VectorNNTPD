using System.Buffers.Binary;
using System.Collections.Concurrent;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Append-only durability journal for partition membership and article-number assignments.
    /// </summary>
    /// <remarks>
    /// Each ingest commit appends one CRC-protected frame and flushes it before acknowledgement.
    /// Full sidecar snapshots remain the compacted form. Recovery replays complete frames after the
    /// snapshot. An incomplete trailing frame is truncated because it was never acknowledged.
    /// Conflicting replayed assignments fail closed.
    /// </remarks>
    internal static class PartitionSidecarJournal
    {
        internal const string MembershipJournalFileName = "memberships.ovmj";
        internal const string CatalogueJournalFileName = "catalogue.ovcj";
        internal const string WatermarkFileName = "catalogue.ovcw";
        private const int CheckpointRecordInterval = 8_192;

        /// <summary>True when the in-memory corpus should compact journals into full snapshots.</summary>
        /// <param name="recordCount">Current partition record count.</param>
        /// <returns><see langword="true"/> when a snapshot checkpoint is due.</returns>
        internal static bool ShouldCheckpoint(int recordCount) =>
            recordCount > 0 && recordCount % CheckpointRecordInterval == 0;

        /// <summary>Appends membership assignments and flushes the journal.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="assignments">Assignments created by the current commit.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void AppendMemberships(
            string directory,
            IReadOnlyList<MembershipAssignment> assignments,
            IDurableStorage storage)
        {
            if (assignments.Count == 0)
            {
                return;
            }

            var payloadSize = 4;
            for (var i = 0; i < assignments.Count; i++)
            {
                payloadSize += 22 + assignments[i].MessageId.Length;
            }

            var payload = new byte[payloadSize];
            BinaryPrimitives.WriteUInt32LittleEndian(payload, (uint)assignments.Count);
            var offset = 4;
            for (var i = 0; i < assignments.Count; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(payload.AsSpan(offset), assignments[i].GroupId);
                BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset + 4), assignments[i].ProducerId);
                BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset + 12), assignments[i].ProducerSeq);
                BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(offset + 20), (ushort)assignments[i].MessageId.Length);
                assignments[i].MessageId.CopyTo(payload, offset + 22);
                offset += 22 + assignments[i].MessageId.Length;
            }

            AppendFrame(Path.Combine(directory, MembershipJournalFileName), payload, storage);
        }

        /// <summary>Appends newly numbered catalogue assignments and flushes the journal.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="assignments">Assignments created by the current commit.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void AppendCatalogueAssignments(
            string directory,
            IReadOnlyList<ArticleAssignment> assignments,
            IDurableStorage storage)
        {
            if (assignments.Count == 0)
            {
                return;
            }

            var payload = new byte[4 + (assignments.Count * 20)];
            BinaryPrimitives.WriteUInt32LittleEndian(payload, (uint)assignments.Count);
            var offset = 4;
            for (var i = 0; i < assignments.Count; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(payload.AsSpan(offset), assignments[i].GroupId);
                BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset + 4), assignments[i].LogSeq);
                BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(offset + 12), assignments[i].ArticleNumber);
                offset += 20;
            }

            AppendFrame(Path.Combine(directory, CatalogueJournalFileName), payload, storage);
        }

        /// <summary>Writes the compact catalogue watermark used between full snapshots.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="published">Publication flag.</param>
        /// <param name="lastCommittedLogSeq">Last acknowledged log sequence.</param>
        /// <param name="nextArticleNumbers">Next article number per group.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void WriteWatermark(
            string directory,
            bool published,
            ulong lastCommittedLogSeq,
            IReadOnlyDictionary<uint, ulong> nextArticleNumbers,
            IDurableStorage storage)
        {
            var next = nextArticleNumbers.OrderBy(static pair => pair.Key).ToArray();
            var bytes = new byte[4 + 2 + 1 + 8 + 4 + (next.Length * 12) + 4];
            "OVCW"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), 1);
            bytes[6] = published ? (byte)1 : (byte)0;
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(7), lastCommittedLogSeq);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(15), (uint)next.Length);
            var offset = 19;
            for (var i = 0; i < next.Length; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), next[i].Key);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 4), next[i].Value);
                offset += 12;
            }

            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(bytes.Length - 4), Crc32C.Compute(bytes.AsSpan(0, bytes.Length - 4)));
            DurableFileStore.WriteAtomic(Path.Combine(directory, WatermarkFileName), bytes, storage);
        }

        /// <summary>Reads the compact catalogue watermark when present.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <returns>The watermark state without assignments, or null.</returns>
        internal static CatalogueState? TryReadWatermark(string directory)
        {
            var bytes = DurableFileStore.TryRead(Path.Combine(directory, WatermarkFileName));
            if (bytes is null)
            {
                return null;
            }

            if (bytes.Length < 23 || !bytes.AsSpan(0, 4).SequenceEqual("OVCW"u8))
            {
                throw new OverviewStoreException("Catalogue watermark is truncated or has invalid magic.");
            }

            if (BinaryPrimitives.ReadUInt16LittleEndian(bytes.AsSpan(4, 2)) != 1)
            {
                throw new OverviewStoreException("Catalogue watermark version is unsupported.");
            }

            var crc = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(bytes.Length - 4, 4));
            if (Crc32C.Compute(bytes.AsSpan(0, bytes.Length - 4)) != crc)
            {
                throw new OverviewStoreException("Catalogue watermark checksum does not match.");
            }

            var published = bytes[6];
            if (published > 1)
            {
                throw new OverviewStoreException("Catalogue watermark publication flag is invalid.");
            }

            var nextCount = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(15, 4));
            var offset = 19;
            var next = new Dictionary<uint, ulong>((int)nextCount);
            for (var i = 0; i < nextCount; i++)
            {
                if (bytes.Length - 4 - offset < 12)
                {
                    throw new OverviewStoreException("Catalogue watermark next-article table is truncated.");
                }

                next[BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(offset, 4))] =
                    BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(offset + 4, 8));
                offset += 12;
            }

            if (offset != bytes.Length - 4)
            {
                throw new OverviewStoreException("Catalogue watermark has trailing bytes.");
            }

            return new CatalogueState
            {
                Published = published == 1,
                LastCommittedLogSeq = BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(7, 8)),
                NextArticleNumbers = next,
                Assignments = [],
            };
        }

        /// <summary>Replays membership journal frames into the recovered assignment table.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="memberships">Recovered membership assignments.</param>
        /// <param name="membershipKey">Stable membership key factory.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void ReplayMemberships(
            string directory,
            ConcurrentDictionary<string, MembershipAssignment> memberships,
            Func<uint, ReadOnlySpan<byte>, string> membershipKey,
            IDurableStorage storage)
        {
            foreach (var payload in ReadFrames(Path.Combine(directory, MembershipJournalFileName), storage))
            {
                if (payload.Length < 4)
                {
                    throw new OverviewStoreException("Membership journal frame is truncated.");
                }

                var count = BinaryPrimitives.ReadUInt32LittleEndian(payload);
                var offset = 4;
                for (var i = 0; i < count; i++)
                {
                    if (payload.Length - offset < 22)
                    {
                        throw new OverviewStoreException("Membership journal assignment is truncated.");
                    }

                    var groupId = BinaryPrimitives.ReadUInt32LittleEndian(payload.AsSpan(offset, 4));
                    var producerId = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset + 4, 8));
                    var producerSeq = BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset + 12, 8));
                    var messageIdLength = BinaryPrimitives.ReadUInt16LittleEndian(payload.AsSpan(offset + 20, 2));
                    offset += 22;
                    if (messageIdLength == 0 || payload.Length - offset < messageIdLength || producerId == 0 || producerSeq == 0)
                    {
                        throw new OverviewStoreException("Membership journal assignment is invalid.");
                    }

                    var assignment = new MembershipAssignment
                    {
                        GroupId = groupId,
                        MessageId = payload.AsSpan(offset, messageIdLength).ToArray(),
                        ProducerId = producerId,
                        ProducerSeq = producerSeq,
                    };
                    offset += messageIdLength;
                    var key = membershipKey(groupId, assignment.MessageId);
                    if (memberships.TryGetValue(key, out var existing))
                    {
                        if (existing.ProducerId != producerId || existing.ProducerSeq != producerSeq)
                        {
                            throw new OverviewStoreException("Membership journal assignment conflicts with the recovered snapshot.");
                        }

                        continue;
                    }

                    memberships[key] = assignment;
                }

                if (offset != payload.Length)
                {
                    throw new OverviewStoreException("Membership journal frame has trailing bytes.");
                }
            }
        }

        /// <summary>Replays catalogue journal frames onto the recovered snapshot assignments.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="snapshot">Catalogue snapshot loaded from <c>catalogue.ovct</c>.</param>
        /// <param name="storage">Durability primitives.</param>
        /// <returns>Snapshot assignments plus journal assignments.</returns>
        internal static ArticleAssignment[] ReplayCatalogueAssignments(
            string directory,
            CatalogueState snapshot,
            IDurableStorage storage)
        {
            var assignments = new List<ArticleAssignment>(snapshot.Assignments);
            var seen = new HashSet<(uint GroupId, ulong LogSeq)>();
            var numbers = new HashSet<(uint GroupId, ulong ArticleNumber)>();
            for (var i = 0; i < snapshot.Assignments.Length; i++)
            {
                var assignment = snapshot.Assignments[i];
                seen.Add((assignment.GroupId, assignment.LogSeq));
                numbers.Add((assignment.GroupId, assignment.ArticleNumber));
            }

            foreach (var payload in ReadFrames(Path.Combine(directory, CatalogueJournalFileName), storage))
            {
                if (payload.Length < 4)
                {
                    throw new OverviewStoreException("Catalogue journal frame is truncated.");
                }

                var count = BinaryPrimitives.ReadUInt32LittleEndian(payload);
                if (payload.Length != 4 + ((int)count * 20))
                {
                    throw new OverviewStoreException("Catalogue journal frame length is invalid.");
                }

                var offset = 4;
                for (var i = 0; i < count; i++)
                {
                    var assignment = new ArticleAssignment(
                        BinaryPrimitives.ReadUInt32LittleEndian(payload.AsSpan(offset, 4)),
                        BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset + 4, 8)),
                        BinaryPrimitives.ReadUInt64LittleEndian(payload.AsSpan(offset + 12, 8)));
                    offset += 20;
                    if (assignment.ArticleNumber == 0)
                    {
                        throw new OverviewStoreException("Catalogue journal article number is invalid.");
                    }

                    if (!seen.Add((assignment.GroupId, assignment.LogSeq)))
                    {
                        var existing = assignments.Find(item => item.GroupId == assignment.GroupId && item.LogSeq == assignment.LogSeq);
                        if (existing.ArticleNumber != assignment.ArticleNumber)
                        {
                            throw new OverviewStoreException("Catalogue journal assignment conflicts with the recovered snapshot.");
                        }

                        continue;
                    }

                    if (!numbers.Add((assignment.GroupId, assignment.ArticleNumber)))
                    {
                        throw new OverviewStoreException("Duplicate article number in the catalogue journal. Recovery fails closed.");
                    }

                    assignments.Add(assignment);
                }
            }

            return [.. assignments];
        }

        /// <summary>True when either append-only sidecar journal is present.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <returns><see langword="true"/> when a journal file remains after the last snapshot.</returns>
        internal static bool JournalsExist(string directory) =>
            File.Exists(Path.Combine(directory, MembershipJournalFileName))
            || File.Exists(Path.Combine(directory, CatalogueJournalFileName));

        /// <summary>Deletes compacted journal files after a full snapshot is durable.</summary>
        /// <param name="directory">Partition directory.</param>
        /// <param name="storage">Durability primitives.</param>
        internal static void TruncateJournals(string directory, IDurableStorage storage)
        {
            DurableFileStore.DeleteIfExists(Path.Combine(directory, MembershipJournalFileName), storage);
            DurableFileStore.DeleteIfExists(Path.Combine(directory, CatalogueJournalFileName), storage);
        }

        private static void AppendFrame(string path, byte[] payload, IDurableStorage storage)
        {
            var frame = new byte[4 + payload.Length + 4];
            BinaryPrimitives.WriteUInt32LittleEndian(frame, (uint)payload.Length);
            payload.CopyTo(frame, 4);
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(frame.Length - 4), Crc32C.Compute(payload));
            var created = !File.Exists(path);
            using (var stream = new FileStream(path, FileMode.Append, FileAccess.Write, FileShare.Read))
            {
                stream.Write(frame);
                storage.FlushFile(stream);
            }

            if (created)
            {
                storage.FlushDirectory(Path.GetDirectoryName(path)!);
            }
        }

        private static List<byte[]> ReadFrames(string path, IDurableStorage storage)
        {
            var frames = new List<byte[]>();
            if (!File.Exists(path))
            {
                return frames;
            }

            var bytes = File.ReadAllBytes(path);
            var offset = 0;
            while (offset < bytes.Length)
            {
                if (bytes.Length - offset < 8)
                {
                    TruncateTornTail(path, offset, storage);
                    break;
                }

                var length = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(offset, 4));
                if (length == 0 || length > 16 * 1024 * 1024)
                {
                    throw new OverviewStoreException("Sidecar journal frame length is invalid.");
                }

                var frameBytes = 4 + (int)length + 4;
                if (bytes.Length - offset < frameBytes)
                {
                    TruncateTornTail(path, offset, storage);
                    break;
                }

                var payload = bytes.AsSpan(offset + 4, (int)length);
                var crc = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(offset + 4 + (int)length, 4));
                if (Crc32C.Compute(payload) != crc)
                {
                    throw new OverviewStoreException("Sidecar journal checksum does not match. Recovery fails closed.");
                }

                frames.Add(payload.ToArray());
                offset += frameBytes;
            }

            return frames;
        }

        private static void TruncateTornTail(string path, int length, IDurableStorage storage)
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None);
            stream.SetLength(length);
            storage.FlushFile(stream);
        }
    }
}
