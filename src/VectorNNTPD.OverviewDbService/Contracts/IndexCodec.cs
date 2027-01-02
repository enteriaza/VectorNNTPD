namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>One 20-byte identity entry.</summary>
    public readonly struct IdentityEntry : IEquatable<IdentityEntry>
    {
        /// <summary>Creates an identity entry.</summary>
        /// <param name="fingerprint">XxHash3 of the Message-ID octets.</param>
        /// <param name="groupId">Stable newsgroup identity.</param>
        /// <param name="articleNumber">Local article number.</param>
        public IdentityEntry(ulong fingerprint, uint groupId, ulong articleNumber)
        {
            Fingerprint = fingerprint;
            GroupId = groupId;
            ArticleNumber = articleNumber;
        }

        /// <summary>Candidate fingerprint.</summary>
        public ulong Fingerprint { get; }

        /// <summary>Stable newsgroup identity.</summary>
        public uint GroupId { get; }

        /// <summary>Unsigned 64-bit local article number.</summary>
        public ulong ArticleNumber { get; }

        /// <inheritdoc />
        public bool Equals(IdentityEntry other) =>
            Fingerprint == other.Fingerprint && GroupId == other.GroupId && ArticleNumber == other.ArticleNumber;

        /// <inheritdoc />
        public override bool Equals(object? obj) => obj is IdentityEntry other && Equals(other);

        /// <inheritdoc />
        public override int GetHashCode() => HashCode.Combine(Fingerprint, GroupId, ArticleNumber);

        /// <summary>Compares entries by fingerprint, group, and article number.</summary>
        /// <param name="left">Left entry.</param>
        /// <param name="right">Right entry.</param>
        /// <returns>A negative value, zero, or a positive value.</returns>
        public static int Compare(IdentityEntry left, IdentityEntry right)
        {
            var fingerprint = left.Fingerprint.CompareTo(right.Fingerprint);
            if (fingerprint != 0)
            {
                return fingerprint;
            }

            var group = left.GroupId.CompareTo(right.GroupId);
            return group != 0 ? group : left.ArticleNumber.CompareTo(right.ArticleNumber);
        }
    }

    /// <summary>One decoded identity page.</summary>
    public sealed class IdentityPage
    {
        /// <summary>Used entries in sorted order.</summary>
        public required IdentityEntry[] Entries { get; init; }
    }

    /// <summary>One 32-byte sparse index entry.</summary>
    public sealed class SparseEntry
    {
        /// <summary>Stable newsgroup identity.</summary>
        public uint GroupId { get; init; }

        /// <summary>Records in the serving block.</summary>
        public uint RecordCount { get; init; }

        /// <summary>First article number in the block.</summary>
        public ulong FirstArticleNumber { get; init; }

        /// <summary>Serving segment identity.</summary>
        public uint SegmentId { get; init; }

        /// <summary>Compressed block length, including the 36-byte header.</summary>
        public uint CompressedLength { get; init; }

        /// <summary>Byte offset of the block in the serving segment.</summary>
        public ulong CompressedOffset { get; init; }
    }

    /// <summary>One 24-byte identity fence entry.</summary>
    public sealed class FenceEntry
    {
        /// <summary>First fingerprint on the page.</summary>
        public ulong FirstFingerprint { get; init; }

        /// <summary>Group identity of the first entry.</summary>
        public uint FirstGroupId { get; init; }

        /// <summary>Byte offset of the identity page.</summary>
        public ulong PageOffset { get; init; }
    }

    /// <summary>One 32-byte group directory entry.</summary>
    public sealed class GroupEntry
    {
        /// <summary>Stable newsgroup identity.</summary>
        public uint GroupId { get; init; }

        /// <summary>First published article number, or zero when the group is empty.</summary>
        public ulong FirstArticleNumber { get; init; }

        /// <summary>Published article count.</summary>
        public ulong ArticleCount { get; init; }

        /// <summary>Index of the first sparse entry.</summary>
        public ulong FirstSparseIndex { get; init; }

        /// <summary>Serving segments used by the group.</summary>
        public uint SegmentCount { get; init; }
    }

    /// <summary>
    /// Encodes and decodes identity, sparse, fence, and group-directory structures.
    /// </summary>
    public static class IndexCodec
    {
        private static ReadOnlySpan<byte> PageMagic => "IDX1"u8;

        /// <summary>Encodes one identity entry.</summary>
        /// <param name="entry">Entry to encode.</param>
        /// <param name="destination">Destination of at least 20 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeIdentityEntry(IdentityEntry entry, Span<byte> destination)
        {
            if (destination.Length < OverviewDbLimits.IdentityEntryBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            if (!IsArticleNumber(entry.ArticleNumber))
            {
                return ContractError.InvalidField;
            }

            LittleEndian.WriteUInt64(destination, 0, entry.Fingerprint);
            LittleEndian.WriteUInt32(destination, 8, entry.GroupId);
            LittleEndian.WriteUInt64(destination, 12, entry.ArticleNumber);
            return ContractError.None;
        }

        /// <summary>Decodes one identity entry.</summary>
        /// <param name="source">At least 20 bytes.</param>
        /// <param name="entry">Decoded entry on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeIdentityEntry(ReadOnlySpan<byte> source, out IdentityEntry entry)
        {
            entry = default;
            if (source.Length < OverviewDbLimits.IdentityEntryBytes)
            {
                return ContractError.Truncated;
            }

            var articleNumber = LittleEndian.ReadUInt64(source, 12);
            if (!IsArticleNumber(articleNumber))
            {
                return ContractError.InvalidField;
            }

            entry = new IdentityEntry(LittleEndian.ReadUInt64(source, 0), LittleEndian.ReadUInt32(source, 8), articleNumber);
            return ContractError.None;
        }

        /// <summary>Encodes a 4096-byte identity page.</summary>
        /// <param name="page">Page to encode. Entries must already be sorted.</param>
        /// <param name="destination">Destination of at least 4096 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeIdentityPage(IdentityPage page, Span<byte> destination)
        {
            if (destination.Length < OverviewDbLimits.IdentityPageBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            if (page.Entries.Length > OverviewDbLimits.IdentityEntriesPerPage)
            {
                return ContractError.InvalidLength;
            }

            for (var i = 0; i < page.Entries.Length; i++)
            {
                if (!IsArticleNumber(page.Entries[i].ArticleNumber))
                {
                    return ContractError.InvalidField;
                }

                if (i > 0 && IdentityEntry.Compare(page.Entries[i - 1], page.Entries[i]) >= 0)
                {
                    return ContractError.InvalidField;
                }
            }

            var raw = destination[..OverviewDbLimits.IdentityPageBytes];
            raw.Clear();
            PageMagic.CopyTo(raw);
            LittleEndian.WriteUInt16(raw, 4, OverviewDbLimits.IdentityFormatVersion);
            LittleEndian.WriteUInt16(raw, 6, (ushort)page.Entries.Length);
            for (var i = 0; i < page.Entries.Length; i++)
            {
                var error = TryEncodeIdentityEntry(page.Entries[i], raw.Slice(OverviewDbLimits.IdentityHeaderBytes + (i * OverviewDbLimits.IdentityEntryBytes), OverviewDbLimits.IdentityEntryBytes));
                if (error != ContractError.None)
                {
                    return error;
                }
            }

            LittleEndian.WriteUInt32(raw, 8, ComputePageCrc(raw));
            return ContractError.None;
        }

        /// <summary>Decodes a 4096-byte identity page.</summary>
        /// <param name="source">Page bytes.</param>
        /// <param name="page">Decoded page on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeIdentityPage(ReadOnlySpan<byte> source, out IdentityPage? page)
        {
            page = null;
            if (source.Length < OverviewDbLimits.IdentityPageBytes)
            {
                return ContractError.Truncated;
            }

            if (source.Length > OverviewDbLimits.IdentityPageBytes)
            {
                return ContractError.TrailingBytes;
            }

            if (!source[..4].SequenceEqual(PageMagic))
            {
                return ContractError.InvalidMagic;
            }

            if (LittleEndian.ReadUInt16(source, 4) != OverviewDbLimits.IdentityFormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            var count = LittleEndian.ReadUInt16(source, 6);
            if (count > OverviewDbLimits.IdentityEntriesPerPage)
            {
                return ContractError.InvalidLength;
            }

            if (LittleEndian.ReadUInt32(source, 12) != 0)
            {
                return ContractError.InvalidField;
            }

            if (ComputePageCrc(source) != LittleEndian.ReadUInt32(source, 8))
            {
                return ContractError.ChecksumMismatch;
            }

            var entries = new IdentityEntry[count];
            for (var i = 0; i < count; i++)
            {
                var error = TryDecodeIdentityEntry(
                    source.Slice(OverviewDbLimits.IdentityHeaderBytes + (i * OverviewDbLimits.IdentityEntryBytes), OverviewDbLimits.IdentityEntryBytes),
                    out entries[i]);
                if (error != ContractError.None)
                {
                    return error;
                }

                if (i > 0 && IdentityEntry.Compare(entries[i - 1], entries[i]) >= 0)
                {
                    return ContractError.InvalidField;
                }
            }

            var used = OverviewDbLimits.IdentityHeaderBytes + (count * OverviewDbLimits.IdentityEntryBytes);
            if (!IsZero(source[used..]))
            {
                return ContractError.InvalidField;
            }

            page = new IdentityPage { Entries = entries };
            return ContractError.None;
        }

        /// <summary>Encodes one sparse entry.</summary>
        /// <param name="entry">Entry to encode.</param>
        /// <param name="destination">Destination of at least 32 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeSparseEntry(SparseEntry entry, Span<byte> destination)
        {
            if (destination.Length < OverviewDbLimits.SparseEntryBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            var error = ValidateSparse(entry);
            if (error != ContractError.None)
            {
                return error;
            }

            LittleEndian.WriteUInt32(destination, 0, entry.GroupId);
            LittleEndian.WriteUInt32(destination, 4, entry.RecordCount);
            LittleEndian.WriteUInt64(destination, 8, entry.FirstArticleNumber);
            LittleEndian.WriteUInt32(destination, 16, entry.SegmentId);
            LittleEndian.WriteUInt32(destination, 20, entry.CompressedLength);
            LittleEndian.WriteUInt64(destination, 24, entry.CompressedOffset);
            return ContractError.None;
        }

        /// <summary>Decodes one sparse entry.</summary>
        /// <param name="source">At least 32 bytes.</param>
        /// <param name="entry">Decoded entry on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeSparseEntry(ReadOnlySpan<byte> source, out SparseEntry? entry)
        {
            entry = null;
            if (source.Length < OverviewDbLimits.SparseEntryBytes)
            {
                return ContractError.Truncated;
            }

            entry = new SparseEntry
            {
                GroupId = LittleEndian.ReadUInt32(source, 0),
                RecordCount = LittleEndian.ReadUInt32(source, 4),
                FirstArticleNumber = LittleEndian.ReadUInt64(source, 8),
                SegmentId = LittleEndian.ReadUInt32(source, 16),
                CompressedLength = LittleEndian.ReadUInt32(source, 20),
                CompressedOffset = LittleEndian.ReadUInt64(source, 24),
            };
            var error = ValidateSparse(entry);
            if (error != ContractError.None)
            {
                entry = null;
            }

            return error;
        }

        /// <summary>Encodes one fence entry.</summary>
        /// <param name="entry">Entry to encode.</param>
        /// <param name="destination">Destination of at least 24 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeFenceEntry(FenceEntry entry, Span<byte> destination)
        {
            if (destination.Length < OverviewDbLimits.FenceEntryBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            if (entry.PageOffset % OverviewDbLimits.IdentityPageBytes != 0)
            {
                return ContractError.InvalidField;
            }

            LittleEndian.WriteUInt64(destination, 0, entry.FirstFingerprint);
            LittleEndian.WriteUInt32(destination, 8, entry.FirstGroupId);
            LittleEndian.WriteUInt32(destination, 12, 0);
            LittleEndian.WriteUInt64(destination, 16, entry.PageOffset);
            return ContractError.None;
        }

        /// <summary>Decodes one fence entry.</summary>
        /// <param name="source">At least 24 bytes.</param>
        /// <param name="entry">Decoded entry on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeFenceEntry(ReadOnlySpan<byte> source, out FenceEntry? entry)
        {
            entry = null;
            if (source.Length < OverviewDbLimits.FenceEntryBytes)
            {
                return ContractError.Truncated;
            }

            if (LittleEndian.ReadUInt32(source, 12) != 0)
            {
                return ContractError.InvalidField;
            }

            var pageOffset = LittleEndian.ReadUInt64(source, 16);
            if (pageOffset % OverviewDbLimits.IdentityPageBytes != 0)
            {
                return ContractError.InvalidField;
            }

            entry = new FenceEntry
            {
                FirstFingerprint = LittleEndian.ReadUInt64(source, 0),
                FirstGroupId = LittleEndian.ReadUInt32(source, 8),
                PageOffset = pageOffset,
            };
            return ContractError.None;
        }

        /// <summary>Encodes one group directory entry.</summary>
        /// <param name="entry">Entry to encode.</param>
        /// <param name="destination">Destination of at least 32 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeGroupEntry(GroupEntry entry, Span<byte> destination)
        {
            if (destination.Length < OverviewDbLimits.GroupEntryBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            var error = ValidateGroup(entry);
            if (error != ContractError.None)
            {
                return error;
            }

            LittleEndian.WriteUInt32(destination, 0, entry.GroupId);
            LittleEndian.WriteUInt64(destination, 4, entry.FirstArticleNumber);
            LittleEndian.WriteUInt64(destination, 12, entry.ArticleCount);
            LittleEndian.WriteUInt64(destination, 20, entry.FirstSparseIndex);
            LittleEndian.WriteUInt32(destination, 28, entry.SegmentCount);
            return ContractError.None;
        }

        /// <summary>Decodes one group directory entry.</summary>
        /// <param name="source">At least 32 bytes.</param>
        /// <param name="entry">Decoded entry on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeGroupEntry(ReadOnlySpan<byte> source, out GroupEntry? entry)
        {
            entry = null;
            if (source.Length < OverviewDbLimits.GroupEntryBytes)
            {
                return ContractError.Truncated;
            }

            entry = new GroupEntry
            {
                GroupId = LittleEndian.ReadUInt32(source, 0),
                FirstArticleNumber = LittleEndian.ReadUInt64(source, 4),
                ArticleCount = LittleEndian.ReadUInt64(source, 12),
                FirstSparseIndex = LittleEndian.ReadUInt64(source, 20),
                SegmentCount = LittleEndian.ReadUInt32(source, 28),
            };
            var error = ValidateGroup(entry);
            if (error != ContractError.None)
            {
                entry = null;
            }

            return error;
        }

        private static ContractError ValidateSparse(SparseEntry entry)
        {
            if (entry.RecordCount == 0
                || !IsArticleNumber(entry.FirstArticleNumber)
                || entry.CompressedLength < OverviewDbLimits.ServingBlockHeaderBytes + 1
                || entry.CompressedLength > OverviewDbLimits.MaxServingPayloadBytes + OverviewDbLimits.ServingBlockHeaderBytes)
            {
                return ContractError.InvalidField;
            }

            return ContractError.None;
        }

        private static ContractError ValidateGroup(GroupEntry entry)
        {
            if (entry.ArticleCount == 0)
            {
                return entry.FirstArticleNumber == 0 ? ContractError.None : ContractError.InvalidField;
            }

            return IsArticleNumber(entry.FirstArticleNumber) ? ContractError.None : ContractError.InvalidField;
        }

        private static bool IsArticleNumber(ulong value) => value >= 1 && value <= OverviewDbLimits.MaxArticleNumber;

        private static uint ComputePageCrc(ReadOnlySpan<byte> page)
        {
            Span<byte> copy = stackalloc byte[OverviewDbLimits.IdentityPageBytes];
            page[..OverviewDbLimits.IdentityPageBytes].CopyTo(copy);
            copy[8] = 0;
            copy[9] = 0;
            copy[10] = 0;
            copy[11] = 0;
            return Crc32C.Compute(copy);
        }

        private static bool IsZero(ReadOnlySpan<byte> data)
        {
            foreach (var b in data)
            {
                if (b != 0)
                {
                    return false;
                }
            }

            return true;
        }
    }
}
