namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Encodes and decodes ingestion batches.
    /// </summary>
    /// <remarks>
    /// Version 1 remains readable and writable so existing golden vectors stay valid.
    /// Version 2 is the current write format. Its header CRC covers magic, version,
    /// record count, producer identity, first sequence, and the payload CRC.
    /// Empty batches are not permitted.
    /// </remarks>
    public static class IngestionCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVB1"u8;

        /// <summary>
        /// Returns the encoded size of <paramref name="batch"/>, or an error when the batch is invalid.
        /// </summary>
        /// <param name="batch">Batch to measure.</param>
        /// <param name="bytes">Encoded size on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError GetEncodedSize(IngestionBatch batch, out int bytes)
        {
            bytes = 0;
            var error = ValidateBatch(batch);
            if (error != ContractError.None)
            {
                return error;
            }

            var payload = 0;
            foreach (var record in batch.Records)
            {
                error = GetRecordSize(record, out var recordBytes);
                if (error != ContractError.None)
                {
                    return error;
                }

                payload += recordBytes;
            }

            if (payload > OverviewDbLimits.MaxBatchPayloadBytes)
            {
                return ContractError.InvalidLength;
            }

            bytes = HeaderBytes(ResolveWriteVersion(batch.ContractVersion)) + payload;
            return ContractError.None;
        }

        /// <summary>
        /// Encodes a validated batch.
        /// </summary>
        /// <param name="batch">Batch to encode.</param>
        /// <param name="destination">Destination buffer.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncode(IngestionBatch batch, Span<byte> destination, out int written)
        {
            written = 0;
            var error = GetEncodedSize(batch, out var size);
            if (error != ContractError.None)
            {
                return error;
            }

            if (destination.Length < size)
            {
                return ContractError.DestinationTooSmall;
            }

            var version = ResolveWriteVersion(batch.ContractVersion);
            var headerBytes = HeaderBytes(version);
            var offset = headerBytes;
            foreach (var record in batch.Records)
            {
                error = EncodeRecord(record, destination[offset..], out var recordBytes);
                if (error != ContractError.None)
                {
                    return error;
                }

                offset += recordBytes;
            }

            Magic.CopyTo(destination);
            LittleEndian.WriteUInt16(destination, 4, version);
            LittleEndian.WriteUInt16(destination, 6, (ushort)batch.Records.Length);
            LittleEndian.WriteUInt64(destination, 8, batch.ProducerId);
            LittleEndian.WriteUInt64(destination, 16, batch.FirstProducerSeq);
            LittleEndian.WriteUInt32(destination, 24, Crc32C.Compute(destination.Slice(headerBytes, offset - headerBytes)));
            if (version == OverviewDbLimits.BatchContractVersion2)
            {
                LittleEndian.WriteUInt32(destination, 28, Crc32C.Compute(destination[..OverviewDbLimits.BatchHeaderBytes]));
            }

            written = offset;
            return ContractError.None;
        }

        /// <summary>
        /// Decodes one complete batch and rejects trailing bytes.
        /// </summary>
        /// <param name="source">Encoded batch.</param>
        /// <param name="batch">Decoded batch on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecode(ReadOnlySpan<byte> source, out IngestionBatch? batch)
        {
            batch = null;
            if (source.Length < OverviewDbLimits.BatchHeaderBytes)
            {
                return ContractError.Truncated;
            }

            if (!source[..4].SequenceEqual(Magic))
            {
                return ContractError.InvalidMagic;
            }

            var version = LittleEndian.ReadUInt16(source, 4);
            if (version is not OverviewDbLimits.BatchContractVersion1 and not OverviewDbLimits.BatchContractVersion2)
            {
                return ContractError.UnsupportedVersion;
            }

            var headerBytes = HeaderBytes(version);
            if (source.Length < headerBytes)
            {
                return ContractError.Truncated;
            }

            if (version == OverviewDbLimits.BatchContractVersion2
                && Crc32C.Compute(source[..OverviewDbLimits.BatchHeaderBytes]) != LittleEndian.ReadUInt32(source, 28))
            {
                return ContractError.ChecksumMismatch;
            }

            var recordCount = LittleEndian.ReadUInt16(source, 6);
            if (recordCount == 0)
            {
                return ContractError.InvalidLength;
            }

            var payload = source[headerBytes..];
            if (payload.Length > OverviewDbLimits.MaxBatchPayloadBytes)
            {
                return ContractError.InvalidLength;
            }

            if (Crc32C.Compute(payload) != LittleEndian.ReadUInt32(source, 24))
            {
                return ContractError.ChecksumMismatch;
            }

            var records = new IngestionRecord[recordCount];
            var offset = 0;
            var firstSeq = LittleEndian.ReadUInt64(source, 16);
            for (var i = 0; i < recordCount; i++)
            {
                var error = TryDecodeRecord(payload[offset..], out var record, out var consumed);
                if (error != ContractError.None)
                {
                    return error;
                }

                if (!IsExpectedProducerSeq(firstSeq, i, record!.ProducerSeq))
                {
                    return ContractError.InvalidField;
                }

                records[i] = record;
                offset += consumed;
            }

            if (offset != payload.Length)
            {
                return ContractError.TrailingBytes;
            }

            batch = new IngestionBatch
            {
                ContractVersion = version,
                ProducerId = LittleEndian.ReadUInt64(source, 8),
                FirstProducerSeq = firstSeq,
                Records = records,
            };
            return ContractError.None;
        }

        /// <summary>
        /// Returns whether <paramref name="producerSeq"/> is the contiguous sequence for record <paramref name="index"/>.
        /// </summary>
        /// <param name="firstProducerSeq">Sequence declared by the batch header.</param>
        /// <param name="index">Zero-based record index.</param>
        /// <param name="producerSeq">Sequence carried by the record.</param>
        /// <returns><see langword="true"/> when the sequence matches and does not overflow.</returns>
        public static bool IsExpectedProducerSeq(ulong firstProducerSeq, int index, ulong producerSeq)
        {
            if (index < 0 || firstProducerSeq > ulong.MaxValue - (ulong)index)
            {
                return false;
            }

            return producerSeq == firstProducerSeq + (ulong)index;
        }

        /// <summary>
        /// Validates one record without encoding it.
        /// </summary>
        /// <param name="record">Record to validate.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError ValidateRecord(IngestionRecord record)
        {
            if (record.SourceKind is not SourceKind.Live and not SourceKind.Historical)
            {
                return ContractError.InvalidField;
            }

            if (!ContractRules.IsAcceptableMessageId(record.MessageId)
                || !ContractRules.IsAcceptableOverviewField(record.Subject)
                || !ContractRules.IsAcceptableOverviewField(record.From)
                || !ContractRules.IsAcceptableOverviewField(record.References))
            {
                return ContractError.InvalidField;
            }

            var dateError = ContractRules.ValidateDate(record.SourceKind, record.DateMode, record.CanonicalUtc, record.DateRaw);
            if (dateError != ContractError.None)
            {
                return dateError;
            }

            if (record.Newsgroups.Length is < 1 or > OverviewDbLimits.MaxNewsgroupCount)
            {
                return ContractError.InvalidLength;
            }

            for (var i = 0; i < record.Newsgroups.Length; i++)
            {
                var name = record.Newsgroups[i];
                if (!ContractRules.IsCanonicalNewsgroup(name))
                {
                    return ContractError.InvalidField;
                }

                for (var j = 0; j < i; j++)
                {
                    if (name.AsSpan().SequenceEqual(record.Newsgroups[j]))
                    {
                        return ContractError.InvalidField;
                    }
                }
            }

            return GetRecordSize(record, out _);
        }

        private static ContractError ValidateBatch(IngestionBatch batch)
        {
            if (batch.ContractVersion is not 0 and not OverviewDbLimits.BatchContractVersion1 and not OverviewDbLimits.BatchContractVersion2)
            {
                return ContractError.UnsupportedVersion;
            }

            if (batch.Records.Length is < 1 or > OverviewDbLimits.MaxBatchRecords)
            {
                return ContractError.InvalidLength;
            }

            for (var i = 0; i < batch.Records.Length; i++)
            {
                var error = ValidateRecord(batch.Records[i]);
                if (error != ContractError.None)
                {
                    return error;
                }

                if (!IsExpectedProducerSeq(batch.FirstProducerSeq, i, batch.Records[i].ProducerSeq))
                {
                    return ContractError.InvalidField;
                }
            }

            return ContractError.None;
        }

        private static ContractError GetRecordSize(IngestionRecord record, out int bytes)
        {
            bytes = 0;
            var body = 40
                + record.MessageId.Length
                + record.Subject.Length
                + record.From.Length
                + record.References.Length
                + record.DateRaw.Length;
            foreach (var name in record.Newsgroups)
            {
                body += 2 + name.Length;
            }

            if (body is < OverviewDbLimits.MinRecordBodyBytes or > OverviewDbLimits.MaxRecordBodyBytes)
            {
                return ContractError.InvalidLength;
            }

            bytes = 4 + body;
            return ContractError.None;
        }

        private static ContractError EncodeRecord(IngestionRecord record, Span<byte> destination, out int written)
        {
            written = 0;
            var error = GetRecordSize(record, out var size);
            if (error != ContractError.None)
            {
                return error;
            }

            if (destination.Length < size)
            {
                return ContractError.DestinationTooSmall;
            }

            var body = size - 4;
            LittleEndian.WriteUInt32(destination, 0, (uint)body);
            destination[4] = (byte)record.SourceKind;
            destination[5] = (byte)record.DateMode;
            LittleEndian.WriteUInt16(destination, 6, (ushort)record.Newsgroups.Length);
            LittleEndian.WriteInt64(destination, 8, record.CanonicalUtc);
            LittleEndian.WriteUInt32(destination, 16, record.Bytes);
            LittleEndian.WriteUInt32(destination, 20, record.Lines);
            LittleEndian.WriteUInt64(destination, 24, record.ProducerSeq);
            LittleEndian.WriteUInt16(destination, 32, (ushort)record.MessageId.Length);
            LittleEndian.WriteUInt16(destination, 34, (ushort)record.Subject.Length);
            LittleEndian.WriteUInt16(destination, 36, (ushort)record.From.Length);
            LittleEndian.WriteUInt16(destination, 38, (ushort)record.References.Length);
            LittleEndian.WriteUInt16(destination, 40, (ushort)record.DateRaw.Length);
            LittleEndian.WriteUInt16(destination, 42, 0);

            var offset = 44;
            offset = Write(destination, offset, record.MessageId);
            offset = Write(destination, offset, record.Subject);
            offset = Write(destination, offset, record.From);
            offset = Write(destination, offset, record.References);
            offset = Write(destination, offset, record.DateRaw);
            foreach (var name in record.Newsgroups)
            {
                LittleEndian.WriteUInt16(destination, offset, (ushort)name.Length);
                offset += 2;
                offset = Write(destination, offset, name);
            }

            written = size;
            return ContractError.None;
        }

        private static ContractError TryDecodeRecord(ReadOnlySpan<byte> source, out IngestionRecord? record, out int consumed)
        {
            record = null;
            consumed = 0;
            if (source.Length < 4)
            {
                return ContractError.Truncated;
            }

            var bodyLength = LittleEndian.ReadUInt32(source, 0);
            if (bodyLength is < OverviewDbLimits.MinRecordBodyBytes or > OverviewDbLimits.MaxRecordBodyBytes)
            {
                return ContractError.InvalidLength;
            }

            if (source.Length < 4 + bodyLength)
            {
                return ContractError.Truncated;
            }

            var body = source.Slice(4, (int)bodyLength);
            var sourceKind = (SourceKind)body[0];
            var dateMode = (DateMode)body[1];
            if (sourceKind is not SourceKind.Live and not SourceKind.Historical
                || dateMode is not DateMode.Canonical and not DateMode.Raw)
            {
                return ContractError.InvalidField;
            }

            if (LittleEndian.ReadUInt16(body, 38) != 0)
            {
                return ContractError.InvalidField;
            }

            var groupCount = LittleEndian.ReadUInt16(body, 2);
            if (groupCount is < 1 or > OverviewDbLimits.MaxNewsgroupCount)
            {
                return ContractError.InvalidLength;
            }

            var messageIdLen = LittleEndian.ReadUInt16(body, 28);
            var subjectLen = LittleEndian.ReadUInt16(body, 30);
            var fromLen = LittleEndian.ReadUInt16(body, 32);
            var referencesLen = LittleEndian.ReadUInt16(body, 34);
            var dateRawLen = LittleEndian.ReadUInt16(body, 36);
            var fixedAndFields = 40 + messageIdLen + subjectLen + fromLen + referencesLen + dateRawLen;
            if (fixedAndFields > body.Length)
            {
                return ContractError.InvalidLength;
            }

            var offset = 40;
            var messageId = body.Slice(offset, messageIdLen).ToArray();
            offset += messageIdLen;
            var subject = body.Slice(offset, subjectLen).ToArray();
            offset += subjectLen;
            var from = body.Slice(offset, fromLen).ToArray();
            offset += fromLen;
            var references = body.Slice(offset, referencesLen).ToArray();
            offset += referencesLen;
            var dateRaw = body.Slice(offset, dateRawLen).ToArray();
            offset += dateRawLen;

            var groups = new byte[groupCount][];
            for (var i = 0; i < groupCount; i++)
            {
                if (body.Length - offset < 2)
                {
                    return ContractError.InvalidLength;
                }

                var nameLen = LittleEndian.ReadUInt16(body, offset);
                offset += 2;
                if (nameLen == 0 || nameLen > body.Length - offset)
                {
                    return ContractError.InvalidLength;
                }

                groups[i] = body.Slice(offset, nameLen).ToArray();
                offset += nameLen;
            }

            if (offset != body.Length)
            {
                return ContractError.InvalidLength;
            }

            record = new IngestionRecord
            {
                SourceKind = sourceKind,
                DateMode = dateMode,
                CanonicalUtc = LittleEndian.ReadInt64(body, 4),
                Bytes = LittleEndian.ReadUInt32(body, 12),
                Lines = LittleEndian.ReadUInt32(body, 16),
                ProducerSeq = LittleEndian.ReadUInt64(body, 20),
                MessageId = messageId,
                Subject = subject,
                From = from,
                References = references,
                DateRaw = dateRaw,
                Newsgroups = groups,
            };

            var error = ValidateRecord(record);
            if (error != ContractError.None)
            {
                record = null;
                return error;
            }

            consumed = 4 + (int)bodyLength;
            return ContractError.None;
        }

        private static int Write(Span<byte> destination, int offset, ReadOnlySpan<byte> value)
        {
            value.CopyTo(destination[offset..]);
            return offset + value.Length;
        }

        private static ushort ResolveWriteVersion(ushort contractVersion) =>
            contractVersion == 0 ? OverviewDbLimits.BatchContractVersion2 : contractVersion;

        private static int HeaderBytes(ushort version) =>
            version == OverviewDbLimits.BatchContractVersion2
                ? OverviewDbLimits.BatchHeaderV2Bytes
                : OverviewDbLimits.BatchHeaderBytes;
    }
}
