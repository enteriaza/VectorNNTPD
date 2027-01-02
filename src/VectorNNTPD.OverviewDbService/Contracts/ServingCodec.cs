namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>One length-prefixed serving overview record.</summary>
    public sealed class ServingRecord
    {
        /// <summary>Overview octets in wire order.</summary>
        public required byte[] Overview { get; init; }
    }

    /// <summary>Version 1 serving block header and opaque compressed payload.</summary>
    public sealed class ServingBlock
    {
        /// <summary>Records represented by the block.</summary>
        public uint RecordCount { get; init; }

        /// <summary>Article number of the first record.</summary>
        public ulong FirstArticleNumber { get; init; }

        /// <summary>Stable newsgroup identity.</summary>
        public uint GroupId { get; init; }

        /// <summary>Uncompressed overview bytes.</summary>
        public required byte[] Uncompressed { get; init; }

        /// <summary>Opaque Zstandard payload. Phase 1 does not decompress.</summary>
        public required byte[] Compressed { get; init; }
    }

    /// <summary>
    /// Encodes and decodes serving records and version 1 serving blocks.
    /// </summary>
    public static class ServingCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVBL"u8;

        /// <summary>Builds overview octets from validated fields.</summary>
        /// <param name="subject">Subject octets.</param>
        /// <param name="from">From octets.</param>
        /// <param name="date">Date octets.</param>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="references">References octets.</param>
        /// <param name="bytes">Overview byte count.</param>
        /// <param name="lines">Overview line count.</param>
        /// <param name="overview">Overview octets on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryBuildOverview(
            ReadOnlySpan<byte> subject,
            ReadOnlySpan<byte> from,
            ReadOnlySpan<byte> date,
            ReadOnlySpan<byte> messageId,
            ReadOnlySpan<byte> references,
            uint bytes,
            uint lines,
            out byte[]? overview)
        {
            overview = null;
            if (!ContractRules.IsAcceptableOverviewField(subject)
                || !ContractRules.IsAcceptableOverviewField(from)
                || !ContractRules.IsAcceptableOverviewField(date)
                || !ContractRules.IsAcceptableMessageId(messageId)
                || !ContractRules.IsAcceptableOverviewField(references)
                || date.IsEmpty)
            {
                return ContractError.InvalidField;
            }

            var bytesText = FormatCount(bytes);
            var linesText = FormatCount(lines);
            var length = subject.Length + from.Length + date.Length + messageId.Length + references.Length + bytesText.Length + linesText.Length + 6;
            if (length > ushort.MaxValue)
            {
                return ContractError.InvalidLength;
            }

            var buffer = new byte[length];
            var offset = 0;
            offset = Append(buffer, offset, subject);
            buffer[offset++] = (byte)'\t';
            offset = Append(buffer, offset, from);
            buffer[offset++] = (byte)'\t';
            offset = Append(buffer, offset, date);
            buffer[offset++] = (byte)'\t';
            offset = Append(buffer, offset, messageId);
            buffer[offset++] = (byte)'\t';
            offset = Append(buffer, offset, references);
            buffer[offset++] = (byte)'\t';
            offset = Append(buffer, offset, bytesText);
            buffer[offset++] = (byte)'\t';
            Append(buffer, offset, linesText);
            overview = buffer;
            return ContractError.None;
        }

        /// <summary>Encodes one serving record.</summary>
        /// <param name="record">Record to encode.</param>
        /// <param name="destination">Destination buffer.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeRecord(ServingRecord record, Span<byte> destination, out int written)
        {
            written = 0;
            var error = ValidateOverview(record.Overview);
            if (error != ContractError.None)
            {
                return error;
            }

            if (destination.Length < 2 + record.Overview.Length)
            {
                return ContractError.DestinationTooSmall;
            }

            LittleEndian.WriteUInt16(destination, 0, (ushort)record.Overview.Length);
            record.Overview.CopyTo(destination[2..]);
            written = 2 + record.Overview.Length;
            return ContractError.None;
        }

        /// <summary>Decodes one serving record.</summary>
        /// <param name="source">Bytes beginning at the record.</param>
        /// <param name="record">Decoded record on success.</param>
        /// <param name="consumed">Bytes consumed on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeRecord(ReadOnlySpan<byte> source, out ServingRecord? record, out int consumed)
        {
            record = null;
            consumed = 0;
            if (source.Length < 2)
            {
                return ContractError.Truncated;
            }

            var length = LittleEndian.ReadUInt16(source, 0);
            if (length == 0)
            {
                return ContractError.InvalidLength;
            }

            if (source.Length < 2 + length)
            {
                return ContractError.Truncated;
            }

            var overview = source.Slice(2, length).ToArray();
            var error = ValidateOverview(overview);
            if (error != ContractError.None)
            {
                return error;
            }

            record = new ServingRecord { Overview = overview };
            consumed = 2 + length;
            return ContractError.None;
        }

        /// <summary>Encodes a serving block from an already compressed payload.</summary>
        /// <param name="block">Block values. <see cref="ServingBlock.Compressed"/> is stored unchanged.</param>
        /// <param name="destination">Destination buffer.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeBlock(ServingBlock block, Span<byte> destination, out int written)
        {
            written = 0;
            var error = ValidateBlock(block);
            if (error != ContractError.None)
            {
                return error;
            }

            var size = OverviewDbLimits.ServingBlockHeaderBytes + block.Compressed.Length;
            if (destination.Length < size)
            {
                return ContractError.DestinationTooSmall;
            }

            Magic.CopyTo(destination);
            LittleEndian.WriteUInt16(destination, 4, OverviewDbLimits.FormatVersion);
            LittleEndian.WriteUInt16(destination, 6, 0);
            LittleEndian.WriteUInt32(destination, 8, (uint)block.Compressed.Length);
            LittleEndian.WriteUInt32(destination, 12, (uint)block.Uncompressed.Length);
            LittleEndian.WriteUInt32(destination, 16, Crc32C.Compute(block.Uncompressed));
            LittleEndian.WriteUInt32(destination, 20, block.RecordCount);
            LittleEndian.WriteUInt64(destination, 24, block.FirstArticleNumber);
            LittleEndian.WriteUInt32(destination, 32, block.GroupId);
            block.Compressed.CopyTo(destination[OverviewDbLimits.ServingBlockHeaderBytes..]);
            written = size;
            return ContractError.None;
        }

        /// <summary>Decodes a serving block and checks the uncompressed CRC.</summary>
        /// <param name="source">Header and compressed payload.</param>
        /// <param name="uncompressed">Uncompressed overview bytes supplied by the caller.</param>
        /// <param name="block">Decoded block on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeBlock(ReadOnlySpan<byte> source, ReadOnlySpan<byte> uncompressed, out ServingBlock? block)
        {
            block = null;
            if (source.Length < OverviewDbLimits.ServingBlockHeaderBytes)
            {
                return ContractError.Truncated;
            }

            if (!source[..4].SequenceEqual(Magic))
            {
                return ContractError.InvalidMagic;
            }

            if (LittleEndian.ReadUInt16(source, 4) != OverviewDbLimits.FormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            if (LittleEndian.ReadUInt16(source, 6) != 0)
            {
                return ContractError.InvalidField;
            }

            var compressedLength = LittleEndian.ReadUInt32(source, 8);
            var uncompressedLength = LittleEndian.ReadUInt32(source, 12);
            if (compressedLength == 0
                || compressedLength > OverviewDbLimits.MaxServingPayloadBytes
                || uncompressedLength == 0
                || uncompressedLength > OverviewDbLimits.MaxServingPayloadBytes)
            {
                return ContractError.InvalidLength;
            }

            if (source.Length < OverviewDbLimits.ServingBlockHeaderBytes + compressedLength)
            {
                return ContractError.Truncated;
            }

            if (source.Length > OverviewDbLimits.ServingBlockHeaderBytes + compressedLength)
            {
                return ContractError.TrailingBytes;
            }

            if (uncompressed.Length != uncompressedLength)
            {
                return ContractError.InvalidLength;
            }

            if (Crc32C.Compute(uncompressed) != LittleEndian.ReadUInt32(source, 16))
            {
                return ContractError.ChecksumMismatch;
            }

            var recordCount = LittleEndian.ReadUInt32(source, 20);
            var firstArticle = LittleEndian.ReadUInt64(source, 24);
            if (recordCount == 0 || firstArticle is < 1 or > OverviewDbLimits.MaxArticleNumber)
            {
                return ContractError.InvalidField;
            }

            var recordsError = ValidateUncompressedRecords(uncompressed, recordCount);
            if (recordsError != ContractError.None)
            {
                return recordsError;
            }

            block = new ServingBlock
            {
                RecordCount = recordCount,
                FirstArticleNumber = firstArticle,
                GroupId = LittleEndian.ReadUInt32(source, 32),
                Uncompressed = uncompressed.ToArray(),
                Compressed = source[OverviewDbLimits.ServingBlockHeaderBytes..].ToArray(),
            };
            return ContractError.None;
        }

        private static ContractError ValidateBlock(ServingBlock block)
        {
            if (block.RecordCount == 0
                || block.FirstArticleNumber is < 1 or > OverviewDbLimits.MaxArticleNumber
                || block.Compressed.Length is < 1 or > OverviewDbLimits.MaxServingPayloadBytes
                || block.Uncompressed.Length is < 1 or > OverviewDbLimits.MaxServingPayloadBytes)
            {
                return ContractError.InvalidField;
            }

            return ValidateUncompressedRecords(block.Uncompressed, block.RecordCount);
        }

        private static ContractError ValidateUncompressedRecords(ReadOnlySpan<byte> uncompressed, uint recordCount)
        {
            var offset = 0;
            for (uint i = 0; i < recordCount; i++)
            {
                var error = TryDecodeRecord(uncompressed[offset..], out _, out var consumed);
                if (error != ContractError.None)
                {
                    return error;
                }

                offset += consumed;
            }

            return offset == uncompressed.Length ? ContractError.None : ContractError.InvalidLength;
        }

        private static ContractError ValidateOverview(ReadOnlySpan<byte> overview)
        {
            if (overview.IsEmpty || overview.Length > ushort.MaxValue)
            {
                return ContractError.InvalidLength;
            }

            Span<int> tabs = stackalloc int[6];
            var found = 0;
            for (var i = 0; i < overview.Length; i++)
            {
                if (overview[i] != (byte)'\t')
                {
                    continue;
                }

                if (found == 6)
                {
                    return ContractError.InvalidField;
                }

                tabs[found++] = i;
            }

            if (found != 6)
            {
                return ContractError.InvalidField;
            }

            var subject = overview[..tabs[0]];
            var from = overview[(tabs[0] + 1)..tabs[1]];
            var date = overview[(tabs[1] + 1)..tabs[2]];
            var messageId = overview[(tabs[2] + 1)..tabs[3]];
            var references = overview[(tabs[3] + 1)..tabs[4]];
            var bytes = overview[(tabs[4] + 1)..tabs[5]];
            var lines = overview[(tabs[5] + 1)..];
            if (!ContractRules.IsAcceptableOverviewField(subject)
                || !ContractRules.IsAcceptableOverviewField(from)
                || !ContractRules.IsAcceptableOverviewField(date)
                || date.IsEmpty
                || !ContractRules.IsAcceptableMessageId(messageId)
                || !ContractRules.IsAcceptableOverviewField(references)
                || !ContractRules.TryParseOverviewCount(bytes, out _)
                || !ContractRules.TryParseOverviewCount(lines, out _))
            {
                return ContractError.InvalidField;
            }

            return ContractError.None;
        }

        private static byte[] FormatCount(uint value)
        {
            Span<byte> buffer = stackalloc byte[10];
            if (!value.TryFormat(buffer, out var written))
            {
                return "0"u8.ToArray();
            }

            return buffer[..written].ToArray();
        }

        private static int Append(Span<byte> destination, int offset, ReadOnlySpan<byte> value)
        {
            value.CopyTo(destination[offset..]);
            return offset + value.Length;
        }
    }
}
