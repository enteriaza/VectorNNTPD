namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>One numbered membership record inside NMOB.</summary>
    /// <remarks>
    /// One record represents exactly one membership. The consumer uses
    /// <see cref="GroupOctets"/> and must not fan out over the embedded overview newsgroup list.
    /// The overview payload bytes must be identical to the originating NMIB payload.
    /// Article number 0 is invalid.
    /// </remarks>
    internal sealed class NmobRecord
    {
        /// <summary>Owner generation that allocated this membership.</summary>
        internal required ulong OwnerGeneration { get; init; }

        /// <summary>Allocation generation of this membership.</summary>
        internal required ulong AllocationGeneration { get; init; }

        /// <summary>Allocated article number. Must be non-zero.</summary>
        internal required ulong ArticleNumber { get; init; }

        /// <summary>32-byte BLAKE3 group identity.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>32-byte Message-ID identity.</summary>
        internal required byte[] MessageIdHash { get; init; }

        /// <summary>Exact membership newsgroup octets. Length is 1 through 255.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>OverviewArticleV1 bytes. Lifetime is the decoded batch body when decoded.</summary>
        internal required ReadOnlyMemory<byte> OverviewPayload { get; init; }
    }

    /// <summary>Decoded NMOB batch.</summary>
    internal sealed class NmobBatch
    {
        /// <summary>Batch sequence copied from the v2 envelope.</summary>
        internal required ulong BatchSequence { get; init; }

        /// <summary>Decoded membership records in wire order.</summary>
        internal required IReadOnlyList<NmobRecord> Records { get; init; }
    }

    /// <summary>NMOB encode and decode.</summary>
    /// <remarks>
    /// Frame version is 2. Each record is: length u32, owner generation u64, allocation generation u64,
    /// article number u64, group hash 32, Message-ID hash 32, group length u16, group octets,
    /// overview length u32, OverviewArticleV1 bytes. One invalid record rejects the whole batch.
    /// </remarks>
    internal static class NmobCodec
    {
        /// <summary>Magic octets <c>NMOB</c>.</summary>
        internal static ReadOnlySpan<byte> Magic => "NMOB"u8;

        /// <summary>Encodes one NMOB batch.</summary>
        /// <param name="batchSequence">Batch sequence written into the v2 header.</param>
        /// <param name="records">Non-empty membership records to encode in order.</param>
        /// <returns>A complete NMOB body including the CRC-32C trailer.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="records"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="records"/> is empty.</exception>
        /// <exception cref="InvalidOperationException">Thrown when a record carries article number 0.</exception>
        internal static byte[] Encode(ulong batchSequence, IReadOnlyList<NmobRecord> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                throw new ArgumentOutOfRangeException(nameof(records), "NMOB record count must be non-zero.");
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
                if (record.ArticleNumber == 0)
                {
                    throw new InvalidOperationException("NMOB article number 0 is invalid.");
                }

                var bodyLength = RecordBodyLength(record);
                NumberingBinary.WriteUInt32(frame.AsSpan(offset), (uint)bodyLength);
                offset += 4;
                NumberingBinary.WriteUInt64(frame.AsSpan(offset), record.OwnerGeneration);
                NumberingBinary.WriteUInt64(frame.AsSpan(offset + 8), record.AllocationGeneration);
                NumberingBinary.WriteUInt64(frame.AsSpan(offset + 16), record.ArticleNumber);
                record.GroupHash.CopyTo(frame.AsSpan(offset + 24));
                record.MessageIdHash.CopyTo(frame.AsSpan(offset + 56));
                NumberingBinary.WriteUInt16(frame.AsSpan(offset + 88), (ushort)record.GroupOctets.Length);
                record.GroupOctets.CopyTo(frame.AsSpan(offset + 90));
                var payloadOffset = offset + 90 + record.GroupOctets.Length;
                NumberingBinary.WriteUInt32(frame.AsSpan(payloadOffset), (uint)record.OverviewPayload.Length);
                record.OverviewPayload.Span.CopyTo(frame.AsSpan(payloadOffset + 4));
                offset += bodyLength;
            }

            NumberingCrc.WriteTrailer(frame);
            return frame;
        }

        /// <summary>Decodes an NMOB batch.</summary>
        /// <param name="body">Complete AMQP body.</param>
        /// <param name="maxBodyBytes">Configured maximum NMOB body length.</param>
        /// <param name="batch">Decoded batch on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns>
        /// <see langword="true"/> when the envelope and every record decode.
        /// One invalid record rejects the whole batch.
        /// </returns>
        internal static bool TryDecode(ReadOnlyMemory<byte> body, int maxBodyBytes, out NmobBatch? batch, out string error)
        {
            batch = null;
            if (!BatchEnvelope.TryReadHeader(body.Span, maxBodyBytes, Magic, out var recordCount, out var batchSequence, out error))
            {
                return false;
            }

            var records = new List<NmobRecord>((int)recordCount);
            var offset = NumberingLimits.BatchHeaderLength;
            var end = body.Length - NumberingLimits.CrcLength;
            for (var i = 0; i < recordCount; i++)
            {
                if (offset + 4 > end)
                {
                    error = "NMOB record is truncated.";
                    return false;
                }

                var recordLength = NumberingBinary.ReadUInt32(body.Span[offset..]);
                offset += 4;
                if (recordLength < 94 || offset + recordLength > end)
                {
                    error = "NMOB record length is invalid.";
                    return false;
                }

                if (!TryDecodeRecord(body.Slice(offset, (int)recordLength), out var record, out error) || record is null)
                {
                    return false;
                }

                records.Add(record);
                offset += (int)recordLength;
            }

            if (offset != end)
            {
                error = "NMOB leftover bytes after the declared records.";
                return false;
            }

            batch = new NmobBatch { BatchSequence = batchSequence, Records = records };
            return true;
        }

        /// <summary>Decodes one NMOB record body after the length prefix.</summary>
        /// <param name="record">Exact record body, sliced from the batch body.</param>
        /// <param name="decoded">Decoded membership on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns><see langword="true"/> when the record is valid.</returns>
        private static bool TryDecodeRecord(ReadOnlyMemory<byte> record, out NmobRecord? decoded, out string error)
        {
            decoded = null;
            error = string.Empty;
            var span = record.Span;
            var articleNumber = NumberingBinary.ReadUInt64(span[16..]);
            if (articleNumber == 0)
            {
                error = "NMOB article number 0 is invalid.";
                return false;
            }

            var groupLength = NumberingBinary.ReadUInt16(span[88..]);
            if (groupLength is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets
                || 90 + groupLength + 4 > span.Length)
            {
                error = "NMOB newsgroup length is invalid.";
                return false;
            }

            var payloadLength = NumberingBinary.ReadUInt32(span[(90 + groupLength)..]);
            if (94 + groupLength + payloadLength != span.Length)
            {
                error = "NMOB overview payload length is invalid.";
                return false;
            }

            decoded = new NmobRecord
            {
                OwnerGeneration = NumberingBinary.ReadUInt64(span),
                AllocationGeneration = NumberingBinary.ReadUInt64(span[8..]),
                ArticleNumber = articleNumber,
                GroupHash = span.Slice(24, NumberingLimits.HashLength).ToArray(),
                MessageIdHash = span.Slice(56, NumberingLimits.HashLength).ToArray(),
                GroupOctets = span.Slice(90, groupLength).ToArray(),
                OverviewPayload = record.Slice(94 + groupLength, (int)payloadLength),
            };
            return true;
        }

        /// <summary>Computes the encoded body length of one NMOB record, excluding the 4-byte length prefix.</summary>
        /// <param name="record">Record whose group and overview lengths determine the body size.</param>
        /// <returns>Fixed fields plus group octets and overview payload lengths.</returns>
        private static int RecordBodyLength(NmobRecord record) =>
            8 + 8 + 8 + 32 + 32 + 2 + record.GroupOctets.Length + 4 + record.OverviewPayload.Length;
    }
}
