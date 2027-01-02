using System.Buffers.Binary;
using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>One durable producer-sequence entry.</summary>
    internal sealed class ProducerSequenceEntry
    {
        /// <summary>Stable producer identity.</summary>
        internal required ulong ProducerId { get; init; }

        /// <summary>Last accepted producer sequence.</summary>
        internal required ulong LastSeq { get; init; }

        /// <summary>CRC-32C of the last accepted encoded batch.</summary>
        internal required uint LastBatchCrc { get; init; }
    }

    /// <summary>In-flight ingest that must be completed or discarded on recovery.</summary>
    internal sealed class PrepareRecord
    {
        /// <summary>Partition identity.</summary>
        internal required ulong PartitionId { get; init; }

        /// <summary>Producer identity.</summary>
        internal required ulong ProducerId { get; init; }

        /// <summary>First producer sequence in the batch.</summary>
        internal required ulong FirstProducerSeq { get; init; }

        /// <summary>Last producer sequence in the batch.</summary>
        internal required ulong LastProducerSeq { get; init; }

        /// <summary>First log sequence the batch intended to append, or zero when the batch appended nothing.</summary>
        internal required ulong FirstLogSeq { get; init; }

        /// <summary>Number of expanded records the batch intended to append.</summary>
        internal required uint RecordCount { get; init; }

        /// <summary>CRC-32C of the encoded batch.</summary>
        internal required uint BatchCrc { get; init; }

        /// <summary>Authoritative article numbers for each expansion, in append order.</summary>
        internal ulong[] ArticleNumbers { get; init; } = [];
    }

    /// <summary>One assigned article number.</summary>
    internal readonly record struct ArticleAssignment(uint GroupId, ulong LogSeq, ulong ArticleNumber);

    /// <summary>Original producer assignment for one durable membership identity.</summary>
    internal sealed class MembershipAssignment
    {
        /// <summary>Stable newsgroup identity.</summary>
        internal required uint GroupId { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        internal required byte[] MessageId { get; init; }

        /// <summary>Producer that created the membership.</summary>
        internal required ulong ProducerId { get; init; }

        /// <summary>Producer sequence assigned to the membership.</summary>
        internal required ulong ProducerSeq { get; init; }
    }

    /// <summary>Durable catalogue publication state.</summary>
    internal sealed class CatalogueState
    {
        /// <summary>True after historical finalisation published article numbers.</summary>
        internal required bool Published { get; init; }

        /// <summary>Last log sequence included in a completed local acknowledgement.</summary>
        internal required ulong LastCommittedLogSeq { get; init; }

        /// <summary>Next article number to assign per group after publication.</summary>
        internal required Dictionary<uint, ulong> NextArticleNumbers { get; init; }

        /// <summary>Assigned article numbers in log order of assignment.</summary>
        internal required ArticleAssignment[] Assignments { get; init; }
    }

    /// <summary>
    /// Little-endian CRC-protected codecs for local partition sidecars.
    /// </summary>
    /// <remarks>
    /// These sidecars are local durability metadata. They are not Phase 1 golden formats.
    /// Complete checksum or length failure fails closed.
    /// </remarks>
    internal static class SidecarCodec
    {
        private const ushort Version = 1;

        internal static byte[] EncodeGroups(IReadOnlyList<(uint GroupId, byte[] Name)> groups)
        {
            var size = 4 + 2 + 4;
            for (var i = 0; i < groups.Count; i++)
            {
                size += 4 + 2 + groups[i].Name.Length;
            }

            size += 4;
            var bytes = new byte[size];
            "OVGD"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), Version);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(6), (uint)groups.Count);
            var offset = 10;
            for (var i = 0; i < groups.Count; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), groups[i].GroupId);
                offset += 4;
                BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(offset), (ushort)groups[i].Name.Length);
                offset += 2;
                groups[i].Name.CopyTo(bytes, offset);
                offset += groups[i].Name.Length;
            }

            WriteCrc(bytes);
            return bytes;
        }

        internal static List<(uint GroupId, byte[] Name)> DecodeGroups(ReadOnlySpan<byte> source)
        {
            CheckHeader(source, "OVGD"u8, 10);
            var count = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(6, 4));
            var offset = 10;
            var groups = new List<(uint GroupId, byte[] Name)>((int)count);
            for (var i = 0; i < count; i++)
            {
                if (source.Length - 4 - offset < 6)
                {
                    throw new OverviewStoreException("Group directory is truncated.");
                }

                var groupId = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4));
                offset += 4;
                var nameLength = BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(offset, 2));
                offset += 2;
                if (nameLength == 0 || source.Length - 4 - offset < nameLength)
                {
                    throw new OverviewStoreException("Group directory has an invalid name length.");
                }

                groups.Add((groupId, source.Slice(offset, nameLength).ToArray()));
                offset += nameLength;
            }

            if (offset != source.Length - 4)
            {
                throw new OverviewStoreException("Group directory has trailing bytes.");
            }

            return groups;
        }

        internal static byte[] EncodeProducers(IReadOnlyList<ProducerSequenceEntry> producers)
        {
            var bytes = new byte[4 + 2 + 4 + (producers.Count * 20) + 4];
            "OVPS"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), Version);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(6), (uint)producers.Count);
            var offset = 10;
            for (var i = 0; i < producers.Count; i++)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset), producers[i].ProducerId);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 8), producers[i].LastSeq);
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset + 16), producers[i].LastBatchCrc);
                offset += 20;
            }

            WriteCrc(bytes);
            return bytes;
        }

        internal static Dictionary<ulong, ProducerSequenceEntry> DecodeProducers(ReadOnlySpan<byte> source)
        {
            CheckHeader(source, "OVPS"u8, 10);
            var count = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(6, 4));
            if (source.Length != 10 + ((int)count * 20) + 4)
            {
                throw new OverviewStoreException("Producer sequence sidecar length is invalid.");
            }

            var producers = new Dictionary<ulong, ProducerSequenceEntry>((int)count);
            var offset = 10;
            for (var i = 0; i < count; i++)
            {
                var entry = new ProducerSequenceEntry
                {
                    ProducerId = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset, 8)),
                    LastSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 8, 8)),
                    LastBatchCrc = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset + 16, 4)),
                };
                producers[entry.ProducerId] = entry;
                offset += 20;
            }

            return producers;
        }

        internal static byte[] EncodePrepare(PrepareRecord prepare)
        {
            var numbers = prepare.ArticleNumbers ?? [];
            var bytes = new byte[4 + 2 + 8 + 8 + 8 + 8 + 8 + 4 + 4 + 4 + (numbers.Length * 8) + 4];
            "OVPR"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), Version);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(6), prepare.PartitionId);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(14), prepare.ProducerId);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(22), prepare.FirstProducerSeq);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(30), prepare.LastProducerSeq);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(38), prepare.FirstLogSeq);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(46), prepare.RecordCount);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(50), prepare.BatchCrc);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(54), (uint)numbers.Length);
            var offset = 58;
            for (var i = 0; i < numbers.Length; i++)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset), numbers[i]);
                offset += 8;
            }

            WriteCrc(bytes);
            return bytes;
        }

        internal static PrepareRecord DecodePrepare(ReadOnlySpan<byte> source)
        {
            CheckHeader(source, "OVPR"u8, 58);
            if (source.Length < 62)
            {
                throw new OverviewStoreException("Prepare sidecar length is invalid.");
            }

            var count = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(54, 4));
            if (source.Length != 62 + ((int)count * 8))
            {
                throw new OverviewStoreException("Prepare sidecar length is invalid.");
            }

            var numbers = new ulong[count];
            var offset = 58;
            for (var i = 0; i < numbers.Length; i++)
            {
                numbers[i] = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset, 8));
                offset += 8;
            }

            return new PrepareRecord
            {
                PartitionId = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(6, 8)),
                ProducerId = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(14, 8)),
                FirstProducerSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(22, 8)),
                LastProducerSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(30, 8)),
                FirstLogSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(38, 8)),
                RecordCount = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(46, 4)),
                BatchCrc = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(50, 4)),
                ArticleNumbers = numbers,
            };
        }

        internal static byte[] EncodeCatalogue(CatalogueState state)
        {
            var next = state.NextArticleNumbers.OrderBy(pair => pair.Key).ToArray();
            var size = 4 + 2 + 1 + 8 + 4 + (next.Length * 12) + 4 + (state.Assignments.Length * 20) + 4;
            var bytes = new byte[size];
            "OVCT"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), Version);
            bytes[6] = state.Published ? (byte)1 : (byte)0;
            BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(7), state.LastCommittedLogSeq);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(15), (uint)next.Length);
            var offset = 19;
            for (var i = 0; i < next.Length; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), next[i].Key);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 4), next[i].Value);
                offset += 12;
            }

            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), (uint)state.Assignments.Length);
            offset += 4;
            for (var i = 0; i < state.Assignments.Length; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), state.Assignments[i].GroupId);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 4), state.Assignments[i].LogSeq);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 12), state.Assignments[i].ArticleNumber);
                offset += 20;
            }

            WriteCrc(bytes);
            return bytes;
        }

        internal static CatalogueState DecodeCatalogue(ReadOnlySpan<byte> source)
        {
            CheckHeader(source, "OVCT"u8, 19);
            var published = source[6];
            if (published > 1)
            {
                throw new OverviewStoreException("Catalogue publication flag is invalid.");
            }

            var lastCommittedLogSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(7, 8));
            var nextCount = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(15, 4));
            var offset = 19;
            var next = new Dictionary<uint, ulong>((int)nextCount);
            for (var i = 0; i < nextCount; i++)
            {
                if (source.Length - 4 - offset < 12)
                {
                    throw new OverviewStoreException("Catalogue next-article table is truncated.");
                }

                next[BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4))] =
                    BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 4, 8));
                offset += 12;
            }

            if (source.Length - 4 - offset < 4)
            {
                throw new OverviewStoreException("Catalogue assignment table is truncated.");
            }

            var assignmentCount = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4));
            offset += 4;
            if (source.Length != offset + ((int)assignmentCount * 20) + 4)
            {
                throw new OverviewStoreException("Catalogue assignment table length is invalid.");
            }

            var assignments = new ArticleAssignment[assignmentCount];
            for (var i = 0; i < assignmentCount; i++)
            {
                var articleNumber = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 12, 8));
                if (articleNumber == 0)
                {
                    throw new OverviewStoreException("Catalogue assignment article number is invalid.");
                }

                assignments[i] = new ArticleAssignment(
                    BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4)),
                    BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 4, 8)),
                    articleNumber);
                offset += 20;
            }

            return new CatalogueState
            {
                Published = published == 1,
                LastCommittedLogSeq = lastCommittedLogSeq,
                NextArticleNumbers = next,
                Assignments = assignments,
            };
        }

        /// <summary>Writes one concatenated identity-page snapshot.</summary>
        internal static byte[] EncodeIdentitySnapshot(IReadOnlyList<IdentityEntry> entries)
        {
            var pageCount = entries.Count == 0 ? 0 : ((entries.Count - 1) / OverviewDbLimits.IdentityEntriesPerPage) + 1;
            var bytes = new byte[14 + (pageCount * OverviewDbLimits.IdentityPageBytes)];
            "OVIX"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), OverviewDbLimits.IdentityFormatVersion);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(6), (uint)entries.Count);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(10), (uint)pageCount);
            for (var pageIndex = 0; pageIndex < pageCount; pageIndex++)
            {
                var start = pageIndex * OverviewDbLimits.IdentityEntriesPerPage;
                var count = Math.Min(OverviewDbLimits.IdentityEntriesPerPage, entries.Count - start);
                var pageEntries = new IdentityEntry[count];
                for (var i = 0; i < count; i++)
                {
                    pageEntries[i] = entries[start + i];
                }

                var error = IndexCodec.TryEncodeIdentityPage(
                    new IdentityPage { Entries = pageEntries },
                    bytes.AsSpan(14 + (pageIndex * OverviewDbLimits.IdentityPageBytes), OverviewDbLimits.IdentityPageBytes));
                if (error != ContractError.None)
                {
                    throw new OverviewStoreException($"Identity page encode failed: {error}.");
                }
            }

            return bytes;
        }

        /// <summary>
        /// Decodes an identity snapshot, or returns null when the derived file is absent or unusable.
        /// </summary>
        /// <param name="source">Snapshot bytes.</param>
        /// <returns>Decoded entries, or null when the snapshot cannot be trusted.</returns>
        internal static IdentityEntry[]? TryDecodeIdentitySnapshot(ReadOnlySpan<byte> source)
        {
            if (source.Length < 14 || !source[..4].SequenceEqual("OVIX"u8))
            {
                return null;
            }

            if (BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(4, 2)) != OverviewDbLimits.IdentityFormatVersion)
            {
                return null;
            }

            var count = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(6, 4));
            var pageCount = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(10, 4));
            if (pageCount > int.MaxValue / OverviewDbLimits.IdentityPageBytes
                || source.Length != 14 + ((int)pageCount * OverviewDbLimits.IdentityPageBytes))
            {
                return null;
            }

            var expectedPages = count == 0 ? 0 : ((int)count - 1) / OverviewDbLimits.IdentityEntriesPerPage + 1;
            if (pageCount != (uint)expectedPages)
            {
                return null;
            }

            var entries = new IdentityEntry[count];
            var written = 0;
            for (var pageIndex = 0; pageIndex < pageCount; pageIndex++)
            {
                var error = IndexCodec.TryDecodeIdentityPage(
                    source.Slice(14 + (pageIndex * OverviewDbLimits.IdentityPageBytes), OverviewDbLimits.IdentityPageBytes),
                    out var page);
                if (error != ContractError.None || page is null)
                {
                    return null;
                }

                for (var i = 0; i < page.Entries.Length; i++)
                {
                    if (written >= entries.Length)
                    {
                        return null;
                    }

                    entries[written++] = page.Entries[i];
                }
            }

            return written == entries.Length ? entries : null;
        }

        /// <summary>Writes the derived article-number index.</summary>
        internal static byte[] EncodeArticleIndex(IReadOnlyList<ArticleIndexEntry> entries)
        {
            var bytes = new byte[10 + (entries.Count * OverviewDbLimits.ArticleIndexEntryBytes) + 4];
            "OVAN"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), 1);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(6), (uint)entries.Count);
            var offset = 10;
            for (var i = 0; i < entries.Count; i++)
            {
                if (entries[i].ArticleNumber == 0 || entries[i].LogSeq == 0)
                {
                    throw new OverviewStoreException("Article-number index contains an invalid entry.");
                }

                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), entries[i].GroupId);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 4), entries[i].ArticleNumber);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 12), entries[i].LogSeq);
                offset += OverviewDbLimits.ArticleIndexEntryBytes;
            }

            WriteCrc(bytes);
            return bytes;
        }

        /// <summary>
        /// Decodes the derived article-number index, or returns null when the file is absent or unusable.
        /// </summary>
        /// <param name="source">Index bytes.</param>
        /// <returns>Decoded entries, or null when the index cannot be trusted.</returns>
        internal static ArticleIndexEntry[]? TryDecodeArticleIndex(ReadOnlySpan<byte> source)
        {
            try
            {
                CheckHeader(source, "OVAN"u8, 10);
            }
            catch (OverviewStoreException)
            {
                return null;
            }

            var count = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(6, 4));
            if (source.Length != 10 + ((int)count * OverviewDbLimits.ArticleIndexEntryBytes) + 4)
            {
                return null;
            }

            var entries = new ArticleIndexEntry[count];
            var offset = 10;
            for (var i = 0; i < count; i++)
            {
                entries[i] = new ArticleIndexEntry(
                    BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4)),
                    BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 4, 8)),
                    BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 12, 8)));
                if (entries[i].ArticleNumber == 0 || entries[i].LogSeq == 0)
                {
                    return null;
                }

                if (i > 0 && CompareArticleIndex(entries[i - 1], entries[i]) >= 0)
                {
                    return null;
                }

                offset += OverviewDbLimits.ArticleIndexEntryBytes;
            }

            return entries;
        }

        private static int CompareArticleIndex(ArticleIndexEntry left, ArticleIndexEntry right)
        {
            var group = left.GroupId.CompareTo(right.GroupId);
            return group != 0 ? group : left.ArticleNumber.CompareTo(right.ArticleNumber);
        }

        internal static byte[] EncodeMemberships(IReadOnlyList<MembershipAssignment> assignments)
        {
            var size = 4 + 2 + 4;
            for (var i = 0; i < assignments.Count; i++)
            {
                size += 4 + 8 + 8 + 2 + assignments[i].MessageId.Length;
            }

            size += 4;
            var bytes = new byte[size];
            "OVMA"u8.CopyTo(bytes);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(4), Version);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(6), (uint)assignments.Count);
            var offset = 10;
            for (var i = 0; i < assignments.Count; i++)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(offset), assignments[i].GroupId);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 4), assignments[i].ProducerId);
                BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(offset + 12), assignments[i].ProducerSeq);
                BinaryPrimitives.WriteUInt16LittleEndian(bytes.AsSpan(offset + 20), (ushort)assignments[i].MessageId.Length);
                assignments[i].MessageId.CopyTo(bytes, offset + 22);
                offset += 22 + assignments[i].MessageId.Length;
            }

            WriteCrc(bytes);
            return bytes;
        }

        internal static List<MembershipAssignment> DecodeMemberships(ReadOnlySpan<byte> source)
        {
            CheckHeader(source, "OVMA"u8, 10);
            var count = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(6, 4));
            var assignments = new List<MembershipAssignment>((int)count);
            var offset = 10;
            for (var i = 0; i < count; i++)
            {
                if (source.Length - 4 - offset < 22)
                {
                    throw new OverviewStoreException("Membership assignment sidecar is truncated.");
                }

                var groupId = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4));
                var producerId = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 4, 8));
                var producerSeq = BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset + 12, 8));
                var messageIdLength = BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(offset + 20, 2));
                offset += 22;
                if (messageIdLength == 0 || source.Length - 4 - offset < messageIdLength || producerId == 0 || producerSeq == 0)
                {
                    throw new OverviewStoreException("Membership assignment sidecar has an invalid entry.");
                }

                assignments.Add(new MembershipAssignment
                {
                    GroupId = groupId,
                    MessageId = source.Slice(offset, messageIdLength).ToArray(),
                    ProducerId = producerId,
                    ProducerSeq = producerSeq,
                });
                offset += messageIdLength;
            }

            if (offset != source.Length - 4)
            {
                throw new OverviewStoreException("Membership assignment sidecar has trailing bytes.");
            }

            return assignments;
        }

        private static void CheckHeader(ReadOnlySpan<byte> source, ReadOnlySpan<byte> magic, int minimum)
        {
            if (source.Length < minimum + 4)
            {
                throw new OverviewStoreException("Sidecar is truncated.");
            }

            if (!source[..4].SequenceEqual(magic))
            {
                throw new OverviewStoreException("Sidecar magic is invalid.");
            }

            if (BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(4, 2)) != Version)
            {
                throw new OverviewStoreException("Sidecar version is unsupported.");
            }

            var crc = BinaryPrimitives.ReadUInt32LittleEndian(source[^4..]);
            if (Crc32C.Compute(source[..^4]) != crc)
            {
                throw new OverviewStoreException("Sidecar checksum does not match.");
            }
        }

        private static void WriteCrc(byte[] bytes)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(bytes.Length - 4), Crc32C.Compute(bytes.AsSpan(0, bytes.Length - 4)));
        }
    }
}
