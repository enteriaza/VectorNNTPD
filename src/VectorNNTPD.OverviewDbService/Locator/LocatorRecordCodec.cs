using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Encodes and decodes version 1 locator membership-reference frames.
    /// </summary>
    public static class LocatorRecordCodec
    {
        /// <summary>
        /// Validates a membership reference against the locator contract.
        /// </summary>
        /// <param name="reference">Candidate reference.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError Validate(LocatorMembershipReference reference)
        {
            ArgumentNullException.ThrowIfNull(reference);
            return Validate(reference.MessageIdSpan, reference.NewsgroupSpan, reference.PartitionId, reference.ArticleNumber);
        }

        /// <summary>
        /// Validates membership-reference fields without rewriting them.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="articleNumber">Unsigned article number.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError Validate(ReadOnlySpan<byte> messageId, ReadOnlySpan<byte> newsgroup, ulong partitionId, ulong articleNumber)
        {
            if (!ContractRules.IsAcceptableMessageId(messageId) || !ContractRules.IsCanonicalNewsgroup(newsgroup))
            {
                return ContractError.InvalidField;
            }

            if (partitionId == 0 || articleNumber == 0)
            {
                return ContractError.InvalidField;
            }

            return ContractError.None;
        }

        /// <summary>Returns the encoded payload size for the given field lengths.</summary>
        /// <param name="messageIdLength">Message-ID length.</param>
        /// <param name="newsgroupLength">Newsgroup length.</param>
        /// <returns>Payload size in bytes.</returns>
        public static int PayloadSize(int messageIdLength, int newsgroupLength) =>
            2 + 1 + 2 + messageIdLength + 2 + newsgroupLength + 8 + 8;

        /// <summary>
        /// Encodes one membership-reference payload.
        /// </summary>
        /// <param name="reference">Reference to encode.</param>
        /// <param name="destination">Destination of at least <see cref="LocatorLimits.MaxPayloadBytes"/> bytes.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodePayload(LocatorMembershipReference reference, Span<byte> destination, out int written)
        {
            ArgumentNullException.ThrowIfNull(reference);
            written = 0;
            var error = Validate(reference);
            if (error != ContractError.None)
            {
                return error;
            }

            var size = PayloadSize(reference.MessageIdSpan.Length, reference.NewsgroupSpan.Length);
            if (destination.Length < size)
            {
                return ContractError.DestinationTooSmall;
            }

            var offset = 0;
            LittleEndian.WriteUInt16(destination, offset, LocatorLimits.FormatVersion);
            offset += 2;
            destination[offset++] = LocatorLimits.MembershipReferenceKind;
            LittleEndian.WriteUInt16(destination, offset, (ushort)reference.MessageIdSpan.Length);
            offset += 2;
            reference.MessageIdSpan.CopyTo(destination[offset..]);
            offset += reference.MessageIdSpan.Length;
            LittleEndian.WriteUInt16(destination, offset, (ushort)reference.NewsgroupSpan.Length);
            offset += 2;
            reference.NewsgroupSpan.CopyTo(destination[offset..]);
            offset += reference.NewsgroupSpan.Length;
            LittleEndian.WriteUInt64(destination, offset, reference.PartitionId);
            offset += 8;
            LittleEndian.WriteUInt64(destination, offset, reference.ArticleNumber);
            written = size;
            return ContractError.None;
        }

        /// <summary>
        /// Decodes one membership-reference payload.
        /// </summary>
        /// <param name="source">Payload bytes.</param>
        /// <param name="reference">Decoded reference on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodePayload(ReadOnlySpan<byte> source, out LocatorMembershipReference? reference)
        {
            reference = null;
            if (source.Length < LocatorLimits.MinPayloadBytes)
            {
                return ContractError.Truncated;
            }

            if (source.Length > LocatorLimits.MaxPayloadBytes)
            {
                return ContractError.InvalidLength;
            }

            var offset = 0;
            if (LittleEndian.ReadUInt16(source, offset) != LocatorLimits.FormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            offset += 2;
            var kind = source[offset++];
            if (kind != LocatorLimits.MembershipReferenceKind)
            {
                return ContractError.InvalidField;
            }

            if (offset + 2 > source.Length)
            {
                return ContractError.Truncated;
            }

            var messageIdLength = LittleEndian.ReadUInt16(source, offset);
            offset += 2;
            if (messageIdLength is < OverviewDbLimits.MinMessageIdLength or > OverviewDbLimits.MaxMessageIdLength)
            {
                return ContractError.InvalidLength;
            }

            if (offset + messageIdLength + 2 > source.Length)
            {
                return ContractError.Truncated;
            }

            var messageId = source.Slice(offset, messageIdLength);
            offset += messageIdLength;
            var newsgroupLength = LittleEndian.ReadUInt16(source, offset);
            offset += 2;
            if (newsgroupLength is < 1 or > OverviewDbLimits.MaxNewsgroupNameLength)
            {
                return ContractError.InvalidLength;
            }

            if (offset + newsgroupLength + 16 != source.Length)
            {
                return offset + newsgroupLength + 16 > source.Length ? ContractError.Truncated : ContractError.TrailingBytes;
            }

            var newsgroup = source.Slice(offset, newsgroupLength);
            offset += newsgroupLength;
            var partitionId = LittleEndian.ReadUInt64(source, offset);
            offset += 8;
            var articleNumber = LittleEndian.ReadUInt64(source, offset);
            var error = Validate(messageId, newsgroup, partitionId, articleNumber);
            if (error != ContractError.None)
            {
                return error;
            }

            reference = new LocatorMembershipReference(messageId, newsgroup, partitionId, articleNumber);
            return ContractError.None;
        }

        /// <summary>Returns the encoded frame size for <paramref name="reference"/>.</summary>
        /// <param name="reference">Reference to measure.</param>
        /// <param name="bytes">Frame size on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError GetFrameSize(LocatorMembershipReference reference, out int bytes)
        {
            bytes = 0;
            var error = Validate(reference);
            if (error != ContractError.None)
            {
                return error;
            }

            bytes = LocatorLimits.FramePrefixBytes + PayloadSize(reference.MessageIdSpan.Length, reference.NewsgroupSpan.Length);
            return ContractError.None;
        }

        /// <summary>
        /// Encodes one CRC-protected locator frame.
        /// </summary>
        /// <param name="reference">Reference to encode.</param>
        /// <param name="destination">Destination span.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncodeFrame(LocatorMembershipReference reference, Span<byte> destination, out int written)
        {
            written = 0;
            var sizeError = GetFrameSize(reference, out var frameBytes);
            if (sizeError != ContractError.None)
            {
                return sizeError;
            }

            if (destination.Length < frameBytes)
            {
                return ContractError.DestinationTooSmall;
            }

            var payload = destination.Slice(LocatorLimits.FramePrefixBytes, frameBytes - LocatorLimits.FramePrefixBytes);
            var payloadError = TryEncodePayload(reference, payload, out var payloadBytes);
            if (payloadError != ContractError.None)
            {
                return payloadError;
            }

            LittleEndian.WriteUInt32(destination, 0, (uint)payloadBytes);
            LittleEndian.WriteUInt32(destination, 4, Crc32C.Compute(payload[..payloadBytes]));
            written = frameBytes;
            return ContractError.None;
        }

        /// <summary>
        /// Decodes one CRC-protected locator frame.
        /// </summary>
        /// <param name="source">Frame bytes.</param>
        /// <param name="reference">Decoded reference on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecodeFrame(ReadOnlySpan<byte> source, out LocatorMembershipReference? reference)
        {
            reference = null;
            if (source.Length < LocatorLimits.FramePrefixBytes)
            {
                return ContractError.Truncated;
            }

            var payloadLength = LittleEndian.ReadUInt32(source, 0);
            if (payloadLength is < LocatorLimits.MinPayloadBytes or > LocatorLimits.MaxPayloadBytes)
            {
                return ContractError.InvalidLength;
            }

            var frameLength = LocatorLimits.FramePrefixBytes + (int)payloadLength;
            if (source.Length < frameLength)
            {
                return ContractError.Truncated;
            }

            if (source.Length > frameLength)
            {
                return ContractError.TrailingBytes;
            }

            var payload = source.Slice(LocatorLimits.FramePrefixBytes, (int)payloadLength);
            if (Crc32C.Compute(payload) != LittleEndian.ReadUInt32(source, 4))
            {
                return ContractError.ChecksumMismatch;
            }

            return TryDecodePayload(payload, out reference);
        }
    }
}
