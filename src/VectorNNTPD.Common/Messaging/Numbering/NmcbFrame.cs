namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>Callback event kinds.</summary>
    internal enum NmcbEventKind : byte
    {
        /// <summary>Named membership and generation are durably stored.</summary>
        Committed = 1,

        /// <summary>Forbidden replacement of a stored occupant.</summary>
        Replaced = 2,

        /// <summary>Incoming generation or owner generation was stale.</summary>
        RejectedStale = 3,

        /// <summary>Named membership is no longer available.</summary>
        Removed = 4,

        /// <summary>Snapshot of the currently stored occupant of one number.</summary>
        CurrentState = 5,

        /// <summary>Group-level availability snapshot.</summary>
        GroupSnapshot = 6,

        /// <summary>Incoming publication named an already stored identity; stored number is authoritative.</summary>
        DuplicateIdentity = 7,
    }

    /// <summary>Decoded NMCB callback record.</summary>
    /// <remarks>
    /// GroupSnapshot carries article number 0 and allocation generation 0.
    /// Every other event kind requires a non-zero article number.
    /// Only flag bit 0 is defined; it reports whether the group currently has stored membership.
    /// </remarks>
    internal sealed class NmcbFrame
    {
        /// <summary>Callback event that this record reports.</summary>
        internal required NmcbEventKind EventKind { get; init; }

        /// <summary>Record flags. Bit 0 is <see cref="GroupHasStoredMembership"/>; bits 1–7 must be zero.</summary>
        internal required byte Flags { get; init; }

        /// <summary>Availability version that this callback claims. Apply availability only when this is newer.</summary>
        internal required ulong AvailabilityVersion { get; init; }

        /// <summary>Owner generation associated with the durable membership decision.</summary>
        internal required ulong OwnerGeneration { get; init; }

        /// <summary>Allocation generation of the named membership. Zero on GroupSnapshot.</summary>
        internal required ulong AllocationGeneration { get; init; }

        /// <summary>Article number of the named membership. Zero on GroupSnapshot.</summary>
        internal required ulong ArticleNumber { get; init; }

        /// <summary>Previous occupant generation when the callback reports replacement or prior identity.</summary>
        internal required ulong PreviousAllocationGeneration { get; init; }

        /// <summary>Generation currently stored for the named number, when the callback reports stored state.</summary>
        internal required ulong StoredGeneration { get; init; }

        /// <summary>Highest article number that OverviewDB currently reports as available in the group.</summary>
        internal required ulong AvailableHigh { get; init; }

        /// <summary>32-byte BLAKE3 group identity.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>32-byte Message-ID identity of the named membership.</summary>
        internal required byte[] MessageIdHash { get; init; }

        /// <summary>32-byte Message-ID identity of a previous occupant, or a zero hash when unused.</summary>
        internal required byte[] PreviousMessageIdHash { get; init; }

        /// <summary>32-byte Message-ID identity currently stored for the named number, or a zero hash when unused.</summary>
        internal required byte[] StoredMessageIdHash { get; init; }

        /// <summary>Exact newsgroup octets. Length is 1 through 255.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>Exact Message-ID octets of the named membership. May be empty when the event does not name one.</summary>
        internal required byte[] MessageIdOctets { get; init; }

        /// <summary>Exact Message-ID octets of a previous occupant. May be empty.</summary>
        internal required byte[] PreviousMessageIdOctets { get; init; }

        /// <summary>Exact Message-ID octets currently stored for the named number. May be empty.</summary>
        internal required byte[] StoredMessageIdOctets { get; init; }

        /// <summary>Gets whether the group currently has stored membership.</summary>
        internal bool GroupHasStoredMembership => (Flags & 1) != 0;
    }

    /// <summary>Decoded NMCB batch.</summary>
    internal sealed class NmcbBatch
    {
        /// <summary>Batch sequence copied from the v2 envelope.</summary>
        internal required ulong BatchSequence { get; init; }

        /// <summary>Decoded callback records in wire order. Count matches the envelope record count.</summary>
        internal required IReadOnlyList<NmcbFrame> Records { get; init; }
    }

    /// <summary>NMCB v2 batch encode and decode.</summary>
    /// <remarks>
    /// Each record is a 4-byte body length followed by a 200-byte prefix and four octet strings.
    /// The prefix holds event kind, flags, seven 64-bit fields, four 32-byte hashes, four 16-bit
    /// lengths, and six unused padding bytes. Decode rejects unknown event kinds, reserved flags,
    /// group length outside 1–255, leftover bytes, and article-number rules that depend on event kind.
    /// </remarks>
    internal static class NmcbCodec
    {
        /// <summary>Magic octets <c>NMCB</c>.</summary>
        internal static ReadOnlySpan<byte> Magic => "NMCB"u8;

        /// <summary>
        /// Fixed 200-byte record prefix. Length fields occupy offsets 186–193; bytes 194–199 are unused padding.
        /// </summary>
        private const int RecordPrefixLength = 200;

        /// <summary>Reusable 32-byte zero hash used when a callback field has no identity.</summary>
        private static readonly byte[] ZeroHash = new byte[NumberingLimits.HashLength];

        /// <summary>Encodes one NMCB batch.</summary>
        /// <param name="batchSequence">Batch sequence written into the v2 header.</param>
        /// <param name="records">Non-empty callback records to encode in order.</param>
        /// <returns>A complete NMCB body including the CRC-32C trailer.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="records"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="records"/> is empty.</exception>
        internal static byte[] Encode(ulong batchSequence, IReadOnlyList<NmcbFrame> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                throw new ArgumentOutOfRangeException(nameof(records), "NMCB record count must be non-zero.");
            }

            var size = NumberingLimits.BatchHeaderLength + NumberingLimits.CrcLength;
            foreach (var record in records)
            {
                size += 4 + RecordBodyLength(record);
            }

            var frame = new byte[size];
            BatchEnvelope.WriteHeader(frame, Magic, (uint)records.Count, batchSequence);
            var offset = NumberingLimits.BatchHeaderLength;
            foreach (var record in records)
            {
                var bodyLength = RecordBodyLength(record);
                NumberingBinary.WriteUInt32(frame.AsSpan(offset), (uint)bodyLength);
                WriteRecord(frame.AsSpan(offset + 4, bodyLength), record);
                offset += 4 + bodyLength;
            }

            NumberingCrc.WriteTrailer(frame);
            return frame;
        }

        /// <summary>Encodes a single-record callback batch.</summary>
        /// <param name="frame">Callback record to wrap.</param>
        /// <returns>A complete NMCB body with batch sequence 0.</returns>
        internal static byte[] Encode(NmcbFrame frame) => Encode(0, [frame]);

        /// <summary>Creates a zeroed hash.</summary>
        /// <returns>A new 32-byte array of zeros. Callers may mutate the returned array.</returns>
        internal static byte[] EmptyHash() => (byte[])ZeroHash.Clone();

        /// <summary>Decodes an NMCB batch.</summary>
        /// <param name="body">Complete AMQP body.</param>
        /// <param name="maxBodyBytes">Configured maximum NMCB body length.</param>
        /// <param name="batch">Decoded batch on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns>
        /// <see langword="true"/> when the envelope and every record decode.
        /// One invalid record rejects the whole batch.
        /// </returns>
        internal static bool TryDecode(ReadOnlyMemory<byte> body, int maxBodyBytes, out NmcbBatch? batch, out string error)
        {
            batch = null;
            if (!BatchEnvelope.TryReadHeader(body.Span, maxBodyBytes, Magic, out var recordCount, out var batchSequence, out error))
            {
                return false;
            }

            var records = new List<NmcbFrame>((int)recordCount);
            var offset = NumberingLimits.BatchHeaderLength;
            var end = body.Length - NumberingLimits.CrcLength;
            for (var i = 0; i < recordCount; i++)
            {
                if (offset + 4 > end)
                {
                    error = "NMCB record is truncated.";
                    return false;
                }

                var recordLength = NumberingBinary.ReadUInt32(body.Span[offset..]);
                offset += 4;
                if (recordLength < RecordPrefixLength + NumberingLimits.MinGroupOctets || offset + recordLength > end)
                {
                    error = "NMCB record length is invalid.";
                    return false;
                }

                if (!TryDecodeRecord(body.Span.Slice(offset, (int)recordLength), out var record, out error) || record is null)
                {
                    return false;
                }

                records.Add(record);
                offset += (int)recordLength;
            }

            if (offset != end)
            {
                error = "NMCB leftover bytes after the declared records.";
                return false;
            }

            batch = new NmcbBatch { BatchSequence = batchSequence, Records = records };
            return true;
        }

        /// <summary>Writes one NMCB record body into <paramref name="destination"/>.</summary>
        /// <param name="destination">Record body buffer sized by <see cref="RecordBodyLength"/>.</param>
        /// <param name="frame">Record to encode. Hash arrays must be 32 bytes.</param>
        private static void WriteRecord(Span<byte> destination, NmcbFrame frame)
        {
            destination[0] = (byte)frame.EventKind;
            destination[1] = frame.Flags;
            NumberingBinary.WriteUInt64(destination[2..], frame.AvailabilityVersion);
            NumberingBinary.WriteUInt64(destination[10..], frame.OwnerGeneration);
            NumberingBinary.WriteUInt64(destination[18..], frame.AllocationGeneration);
            NumberingBinary.WriteUInt64(destination[26..], frame.ArticleNumber);
            NumberingBinary.WriteUInt64(destination[34..], frame.PreviousAllocationGeneration);
            NumberingBinary.WriteUInt64(destination[42..], frame.StoredGeneration);
            NumberingBinary.WriteUInt64(destination[50..], frame.AvailableHigh);
            frame.GroupHash.CopyTo(destination[58..]);
            frame.MessageIdHash.CopyTo(destination[90..]);
            frame.PreviousMessageIdHash.CopyTo(destination[122..]);
            frame.StoredMessageIdHash.CopyTo(destination[154..]);
            NumberingBinary.WriteUInt16(destination[186..], (ushort)frame.GroupOctets.Length);
            NumberingBinary.WriteUInt16(destination[188..], (ushort)frame.MessageIdOctets.Length);
            NumberingBinary.WriteUInt16(destination[190..], (ushort)frame.PreviousMessageIdOctets.Length);
            NumberingBinary.WriteUInt16(destination[192..], (ushort)frame.StoredMessageIdOctets.Length);
            var offset = RecordPrefixLength;
            frame.GroupOctets.CopyTo(destination[offset..]);
            offset += frame.GroupOctets.Length;
            frame.MessageIdOctets.CopyTo(destination[offset..]);
            offset += frame.MessageIdOctets.Length;
            frame.PreviousMessageIdOctets.CopyTo(destination[offset..]);
            offset += frame.PreviousMessageIdOctets.Length;
            frame.StoredMessageIdOctets.CopyTo(destination[offset..]);
        }

        /// <summary>Decodes one NMCB record body after the length prefix.</summary>
        /// <param name="span">Exact record body bytes.</param>
        /// <param name="frame">Decoded record on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns><see langword="true"/> when the record is valid.</returns>
        private static bool TryDecodeRecord(ReadOnlySpan<byte> span, out NmcbFrame? frame, out string error)
        {
            frame = null;
            error = string.Empty;
            var kind = (NmcbEventKind)span[0];
            if (kind is < NmcbEventKind.Committed or > NmcbEventKind.DuplicateIdentity)
            {
                error = "NMCB event kind is invalid.";
                return false;
            }

            var flags = span[1];
            if ((flags & 0xFE) != 0)
            {
                error = "NMCB reserved flags must be zero.";
                return false;
            }

            var groupLength = NumberingBinary.ReadUInt16(span[186..]);
            var messageLength = NumberingBinary.ReadUInt16(span[188..]);
            var previousLength = NumberingBinary.ReadUInt16(span[190..]);
            var storedLength = NumberingBinary.ReadUInt16(span[192..]);
            if (groupLength is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets)
            {
                error = "NMCB newsgroup length is outside the contract range.";
                return false;
            }

            var expected = RecordPrefixLength + groupLength + messageLength + previousLength + storedLength;
            if (span.Length != expected)
            {
                error = "NMCB record length does not match declared fields.";
                return false;
            }

            var offset = RecordPrefixLength;
            var groupOctets = span.Slice(offset, groupLength).ToArray();
            offset += groupLength;
            var messageOctets = span.Slice(offset, messageLength).ToArray();
            offset += messageLength;
            var previousOctets = span.Slice(offset, previousLength).ToArray();
            offset += previousLength;
            var storedOctets = span.Slice(offset, storedLength).ToArray();
            var articleNumber = NumberingBinary.ReadUInt64(span[26..]);
            var allocationGeneration = NumberingBinary.ReadUInt64(span[18..]);
            if (kind != NmcbEventKind.GroupSnapshot && articleNumber == 0)
            {
                error = "NMCB article number must be non-zero except on GroupSnapshot.";
                return false;
            }

            if (kind == NmcbEventKind.GroupSnapshot && (articleNumber != 0 || allocationGeneration != 0))
            {
                error = "NMCB GroupSnapshot must carry article number 0 and allocation generation 0.";
                return false;
            }

            frame = new NmcbFrame
            {
                EventKind = kind,
                Flags = flags,
                AvailabilityVersion = NumberingBinary.ReadUInt64(span[2..]),
                OwnerGeneration = NumberingBinary.ReadUInt64(span[10..]),
                AllocationGeneration = allocationGeneration,
                ArticleNumber = articleNumber,
                PreviousAllocationGeneration = NumberingBinary.ReadUInt64(span[34..]),
                StoredGeneration = NumberingBinary.ReadUInt64(span[42..]),
                AvailableHigh = NumberingBinary.ReadUInt64(span[50..]),
                GroupHash = span.Slice(58, NumberingLimits.HashLength).ToArray(),
                MessageIdHash = span.Slice(90, NumberingLimits.HashLength).ToArray(),
                PreviousMessageIdHash = span.Slice(122, NumberingLimits.HashLength).ToArray(),
                StoredMessageIdHash = span.Slice(154, NumberingLimits.HashLength).ToArray(),
                GroupOctets = groupOctets,
                MessageIdOctets = messageOctets,
                PreviousMessageIdOctets = previousOctets,
                StoredMessageIdOctets = storedOctets,
            };
            return true;
        }

        /// <summary>Computes the encoded body length of one NMCB record, excluding the 4-byte length prefix.</summary>
        /// <param name="frame">Record whose octet-string lengths determine the body size.</param>
        /// <returns>Prefix length plus the four octet-string lengths.</returns>
        private static int RecordBodyLength(NmcbFrame frame) =>
            RecordPrefixLength
            + frame.GroupOctets.Length
            + frame.MessageIdOctets.Length
            + frame.PreviousMessageIdOctets.Length
            + frame.StoredMessageIdOctets.Length;
    }
}
