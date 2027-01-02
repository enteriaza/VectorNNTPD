namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Encodes and decodes version 1 log segment headers and frames.
    /// </summary>
    public static class LogCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVLG"u8;

        /// <summary>Encodes a 64-byte segment header.</summary>
        /// <param name="header">Header values.</param>
        /// <param name="destination">Destination of at least 64 bytes.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeHeader(LogSegmentHeader header, Span<byte> destination)
        {
            if (destination.Length < OverviewDbLimits.LogHeaderBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            destination[..OverviewDbLimits.LogHeaderBytes].Clear();
            Magic.CopyTo(destination);
            LittleEndian.WriteUInt16(destination, 4, OverviewDbLimits.FormatVersion);
            LittleEndian.WriteUInt64(destination, 8, header.PartitionId);
            LittleEndian.WriteUInt64(destination, 16, header.SegmentId);
            LittleEndian.WriteUInt64(destination, 24, header.FirstLogSeq);
            LittleEndian.WriteUInt64(destination, 32, header.CreatedUnix);
            LittleEndian.WriteUInt32(destination, 40, ComputeHeaderCrc(destination[..OverviewDbLimits.LogHeaderBytes]));
            return ContractError.None;
        }

        /// <summary>Decodes and checks a 64-byte segment header.</summary>
        /// <param name="source">Header bytes.</param>
        /// <param name="header">Decoded header on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeHeader(ReadOnlySpan<byte> source, out LogSegmentHeader? header)
        {
            header = null;
            if (source.Length < OverviewDbLimits.LogHeaderBytes)
            {
                return ContractError.Truncated;
            }

            var raw = source[..OverviewDbLimits.LogHeaderBytes];
            if (!raw[..4].SequenceEqual(Magic))
            {
                return ContractError.InvalidMagic;
            }

            if (LittleEndian.ReadUInt16(raw, 4) != OverviewDbLimits.FormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            if (LittleEndian.ReadUInt16(raw, 6) != 0 || !raw[44..].SequenceEqual(stackalloc byte[20]))
            {
                return ContractError.InvalidField;
            }

            if (ComputeHeaderCrc(raw) != LittleEndian.ReadUInt32(raw, 40))
            {
                return ContractError.ChecksumMismatch;
            }

            header = new LogSegmentHeader
            {
                PartitionId = LittleEndian.ReadUInt64(raw, 8),
                SegmentId = LittleEndian.ReadUInt64(raw, 16),
                FirstLogSeq = LittleEndian.ReadUInt64(raw, 24),
                CreatedUnix = LittleEndian.ReadUInt64(raw, 32),
            };
            return ContractError.None;
        }

        /// <summary>Returns the encoded frame size for <paramref name="payload"/>.</summary>
        /// <param name="payload">Payload to measure.</param>
        /// <param name="bytes">Frame size on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError GetFrameSize(LogPayload payload, out int bytes)
        {
            bytes = 0;
            var error = ValidatePayload(payload);
            if (error != ContractError.None)
            {
                return error;
            }

            bytes = OverviewDbLimits.LogFramePrefixBytes + PayloadSize(payload);
            return ContractError.None;
        }

        /// <summary>Encodes one log frame.</summary>
        /// <param name="payload">Payload to encode.</param>
        /// <param name="destination">Destination buffer.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeFrame(LogPayload payload, Span<byte> destination, out int written)
        {
            written = 0;
            var error = GetFrameSize(payload, out var size);
            if (error != ContractError.None)
            {
                return error;
            }

            if (destination.Length < size)
            {
                return ContractError.DestinationTooSmall;
            }

            var payloadBytes = size - OverviewDbLimits.LogFramePrefixBytes;
            var body = destination.Slice(OverviewDbLimits.LogFramePrefixBytes, payloadBytes);
            body[0] = (byte)OverviewDbLimits.FormatVersion;
            body[1] = (byte)payload.SourceKind;
            body[2] = (byte)payload.DateMode;
            body[3] = 0;
            LittleEndian.WriteUInt64(body, 4, payload.LogSeq);
            LittleEndian.WriteUInt32(body, 12, payload.GroupId);
            LittleEndian.WriteInt64(body, 16, payload.CanonicalUtc);
            LittleEndian.WriteUInt32(body, 24, payload.Bytes);
            LittleEndian.WriteUInt32(body, 28, payload.Lines);
            LittleEndian.WriteUInt16(body, 32, (ushort)payload.Subject.Length);
            LittleEndian.WriteUInt16(body, 34, (ushort)payload.From.Length);
            LittleEndian.WriteUInt16(body, 36, (ushort)payload.MessageId.Length);
            LittleEndian.WriteUInt16(body, 38, (ushort)payload.References.Length);
            LittleEndian.WriteUInt16(body, 40, (ushort)payload.DateRaw.Length);
            var offset = 42;
            payload.Subject.CopyTo(body[offset..]);
            offset += payload.Subject.Length;
            payload.From.CopyTo(body[offset..]);
            offset += payload.From.Length;
            payload.MessageId.CopyTo(body[offset..]);
            offset += payload.MessageId.Length;
            payload.References.CopyTo(body[offset..]);
            offset += payload.References.Length;
            payload.DateRaw.CopyTo(body[offset..]);

            LittleEndian.WriteUInt32(destination, 0, (uint)payloadBytes);
            LittleEndian.WriteUInt32(destination, 4, Crc32C.Compute(body));
            written = size;
            return ContractError.None;
        }

        /// <summary>Decodes one frame from the start of <paramref name="source"/>.</summary>
        /// <param name="source">Bytes beginning at a frame.</param>
        /// <param name="payload">Decoded payload on success.</param>
        /// <param name="consumed">Frame size on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeFrame(ReadOnlySpan<byte> source, out LogPayload? payload, out int consumed)
        {
            payload = null;
            consumed = 0;
            if (source.Length < OverviewDbLimits.LogFramePrefixBytes)
            {
                return ContractError.Truncated;
            }

            var payloadLength = LittleEndian.ReadUInt32(source, 0);
            if (payloadLength == 0 || payloadLength > OverviewDbLimits.MaxLogPayloadBytes)
            {
                return ContractError.InvalidLength;
            }

            if (source.Length < OverviewDbLimits.LogFramePrefixBytes + payloadLength)
            {
                return ContractError.Truncated;
            }

            var body = source.Slice(OverviewDbLimits.LogFramePrefixBytes, (int)payloadLength);
            if (Crc32C.Compute(body) != LittleEndian.ReadUInt32(source, 4))
            {
                return ContractError.ChecksumMismatch;
            }

            if (body.Length < 42)
            {
                return ContractError.InvalidLength;
            }

            if (body[0] != OverviewDbLimits.FormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            if (body[3] != 0)
            {
                return ContractError.InvalidField;
            }

            var sourceKind = (SourceKind)body[1];
            var dateMode = (DateMode)body[2];
            var subjectLen = LittleEndian.ReadUInt16(body, 32);
            var fromLen = LittleEndian.ReadUInt16(body, 34);
            var messageIdLen = LittleEndian.ReadUInt16(body, 36);
            var referencesLen = LittleEndian.ReadUInt16(body, 38);
            var dateRawLen = LittleEndian.ReadUInt16(body, 40);
            var expected = 42 + subjectLen + fromLen + messageIdLen + referencesLen + dateRawLen;
            if (expected != body.Length)
            {
                return ContractError.InvalidLength;
            }

            var offset = 42;
            var subject = body.Slice(offset, subjectLen).ToArray();
            offset += subjectLen;
            var from = body.Slice(offset, fromLen).ToArray();
            offset += fromLen;
            var messageId = body.Slice(offset, messageIdLen).ToArray();
            offset += messageIdLen;
            var references = body.Slice(offset, referencesLen).ToArray();
            offset += referencesLen;
            var dateRaw = body.Slice(offset, dateRawLen).ToArray();

            payload = new LogPayload
            {
                SourceKind = sourceKind,
                DateMode = dateMode,
                LogSeq = LittleEndian.ReadUInt64(body, 4),
                GroupId = LittleEndian.ReadUInt32(body, 12),
                CanonicalUtc = LittleEndian.ReadInt64(body, 16),
                Bytes = LittleEndian.ReadUInt32(body, 24),
                Lines = LittleEndian.ReadUInt32(body, 28),
                Subject = subject,
                From = from,
                MessageId = messageId,
                References = references,
                DateRaw = dateRaw,
            };

            var error = ValidatePayload(payload);
            if (error != ContractError.None)
            {
                payload = null;
                return error;
            }

            consumed = OverviewDbLimits.LogFramePrefixBytes + (int)payloadLength;
            return ContractError.None;
        }

        private static ContractError ValidatePayload(LogPayload payload)
        {
            if (payload.SourceKind is not SourceKind.Live and not SourceKind.Historical
                || payload.DateMode is not DateMode.Canonical and not DateMode.Raw
                || !ContractRules.IsAcceptableMessageId(payload.MessageId)
                || !ContractRules.IsAcceptableOverviewField(payload.Subject)
                || !ContractRules.IsAcceptableOverviewField(payload.From)
                || !ContractRules.IsAcceptableOverviewField(payload.References))
            {
                return ContractError.InvalidField;
            }

            var dateError = ContractRules.ValidateDate(payload.SourceKind, payload.DateMode, payload.CanonicalUtc, payload.DateRaw);
            if (dateError != ContractError.None)
            {
                return dateError;
            }

            var size = PayloadSize(payload);
            return size is < 47 or > OverviewDbLimits.MaxLogPayloadBytes
                ? ContractError.InvalidLength
                : ContractError.None;
        }

        private static int PayloadSize(LogPayload payload) =>
            42
            + payload.Subject.Length
            + payload.From.Length
            + payload.MessageId.Length
            + payload.References.Length
            + payload.DateRaw.Length;

        private static uint ComputeHeaderCrc(ReadOnlySpan<byte> header)
        {
            Span<byte> copy = stackalloc byte[OverviewDbLimits.LogHeaderBytes];
            header.CopyTo(copy);
            copy[40] = 0;
            copy[41] = 0;
            copy[42] = 0;
            copy[43] = 0;
            return Crc32C.Compute(copy);
        }
    }
}
