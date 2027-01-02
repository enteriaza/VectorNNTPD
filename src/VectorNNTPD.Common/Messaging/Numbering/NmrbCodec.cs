namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>NMRB result status.</summary>
    internal enum NmrbStatus : byte
    {
        /// <summary>Fresh allocation.</summary>
        Allocated = 1,

        /// <summary>Live duplicate replay.</summary>
        DuplicateReplay = 2,

        /// <summary>Record rejected.</summary>
        Rejected = 3,
    }

    /// <summary>One allocated membership returned to the producer.</summary>
    /// <remarks>
    /// The membership list on a successful NMRB record is the complete allocation set for that
    /// article and is sufficient to construct <c>Xref</c> with hostname
    /// <see cref="NumberingLimits.XrefHostname"/>.
    /// </remarks>
    internal sealed class NmrbMembership
    {
        /// <summary>Exact newsgroup octets for this membership. Length is 1 through 255.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>Allocated article number. Must be non-zero.</summary>
        internal required ulong ArticleNumber { get; init; }

        /// <summary>Allocation generation of this membership.</summary>
        internal required ulong AllocationGeneration { get; init; }

        /// <summary>Owner generation that allocated this membership.</summary>
        internal required ulong OwnerGeneration { get; init; }
    }

    /// <summary>One NMRB result record.</summary>
    internal sealed class NmrbRecord
    {
        /// <summary>Producer identity copied from the originating NMIB record.</summary>
        internal required ulong ProducerId { get; init; }

        /// <summary>Producer sequence copied from the originating NMIB record.</summary>
        internal required ulong ProducerSeq { get; init; }

        /// <summary>Allocation, duplicate-replay, or rejection outcome.</summary>
        internal required NmrbStatus Status { get; init; }

        /// <summary>UTF-8 rejection reason. Empty on success.</summary>
        internal required byte[] RejectReason { get; init; }

        /// <summary>Complete membership set. Empty when <see cref="Status"/> is <see cref="NmrbStatus.Rejected"/>.</summary>
        internal required IReadOnlyList<NmrbMembership> Memberships { get; init; }
    }

    /// <summary>Decoded NMRB batch.</summary>
    internal sealed class NmrbBatch
    {
        /// <summary>Batch sequence copied from the v2 envelope.</summary>
        internal required ulong BatchSequence { get; init; }

        /// <summary>Decoded result records in wire order.</summary>
        internal required IReadOnlyList<NmrbRecord> Records { get; init; }
    }

    /// <summary>NMRB encode and decode.</summary>
    /// <remarks>
    /// Frame version is 2. Each record is: length u32, producer id u64, producer seq u64,
    /// status u8, reject-reason length u16, reject-reason octets, membership count u16,
    /// then membership blocks of group length u16, group octets, article number u64,
    /// allocation generation u64, and owner generation u64.
    /// A rejected record must carry zero memberships. Article number 0 is invalid.
    /// One invalid record rejects the whole batch.
    /// </remarks>
    internal static class NmrbCodec
    {
        /// <summary>Magic octets <c>NMRB</c>.</summary>
        internal static ReadOnlySpan<byte> Magic => "NMRB"u8;

        /// <summary>Encodes one NMRB batch.</summary>
        /// <param name="batchSequence">Batch sequence written into the v2 header.</param>
        /// <param name="records">Non-empty result records to encode in order.</param>
        /// <returns>A complete NMRB body including the CRC-32C trailer.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="records"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="records"/> is empty.</exception>
        internal static byte[] Encode(ulong batchSequence, IReadOnlyList<NmrbRecord> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                throw new ArgumentOutOfRangeException(nameof(records), "NMRB record count must be non-zero.");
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
                offset += 4;
                NumberingBinary.WriteUInt64(frame.AsSpan(offset), record.ProducerId);
                NumberingBinary.WriteUInt64(frame.AsSpan(offset + 8), record.ProducerSeq);
                frame[offset + 16] = (byte)record.Status;
                NumberingBinary.WriteUInt16(frame.AsSpan(offset + 17), (ushort)record.RejectReason.Length);
                record.RejectReason.CopyTo(frame.AsSpan(offset + 19));
                var membershipOffset = offset + 19 + record.RejectReason.Length;
                NumberingBinary.WriteUInt16(frame.AsSpan(membershipOffset), (ushort)record.Memberships.Count);
                membershipOffset += 2;
                foreach (var membership in record.Memberships)
                {
                    NumberingBinary.WriteUInt16(frame.AsSpan(membershipOffset), (ushort)membership.GroupOctets.Length);
                    membership.GroupOctets.CopyTo(frame.AsSpan(membershipOffset + 2));
                    membershipOffset += 2 + membership.GroupOctets.Length;
                    NumberingBinary.WriteUInt64(frame.AsSpan(membershipOffset), membership.ArticleNumber);
                    NumberingBinary.WriteUInt64(frame.AsSpan(membershipOffset + 8), membership.AllocationGeneration);
                    NumberingBinary.WriteUInt64(frame.AsSpan(membershipOffset + 16), membership.OwnerGeneration);
                    membershipOffset += 24;
                }

                offset += bodyLength;
            }

            NumberingCrc.WriteTrailer(frame);
            return frame;
        }

        /// <summary>Decodes an NMRB batch.</summary>
        /// <param name="body">Complete AMQP body.</param>
        /// <param name="maxBodyBytes">Configured maximum NMRB body length.</param>
        /// <param name="batch">Decoded batch on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns>
        /// <see langword="true"/> when the envelope and every record decode.
        /// One invalid record rejects the whole batch.
        /// </returns>
        internal static bool TryDecode(ReadOnlyMemory<byte> body, int maxBodyBytes, out NmrbBatch? batch, out string error)
        {
            batch = null;
            if (!BatchEnvelope.TryReadHeader(body.Span, maxBodyBytes, Magic, out var recordCount, out var batchSequence, out error))
            {
                return false;
            }

            var records = new List<NmrbRecord>((int)recordCount);
            var offset = NumberingLimits.BatchHeaderLength;
            var end = body.Length - NumberingLimits.CrcLength;
            for (var i = 0; i < recordCount; i++)
            {
                if (offset + 4 > end)
                {
                    error = "NMRB record is truncated.";
                    return false;
                }

                var recordLength = NumberingBinary.ReadUInt32(body.Span[offset..]);
                offset += 4;
                if (recordLength < 21 || offset + recordLength > end)
                {
                    error = "NMRB record length is invalid.";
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
                error = "NMRB leftover bytes after the declared records.";
                return false;
            }

            batch = new NmrbBatch { BatchSequence = batchSequence, Records = records };
            return true;
        }

        /// <summary>Decodes one NMRB record body after the length prefix.</summary>
        /// <param name="span">Exact record body bytes.</param>
        /// <param name="record">Decoded result on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns><see langword="true"/> when the record is valid.</returns>
        private static bool TryDecodeRecord(ReadOnlySpan<byte> span, out NmrbRecord? record, out string error)
        {
            record = null;
            error = string.Empty;
            var status = (NmrbStatus)span[16];
            if (status is < NmrbStatus.Allocated or > NmrbStatus.Rejected)
            {
                error = "NMRB status is invalid.";
                return false;
            }

            var reasonLength = NumberingBinary.ReadUInt16(span[17..]);
            if (19 + reasonLength + 2 > span.Length)
            {
                error = "NMRB reject reason is truncated.";
                return false;
            }

            var membershipCount = NumberingBinary.ReadUInt16(span[(19 + reasonLength)..]);
            if (status == NmrbStatus.Rejected && membershipCount != 0)
            {
                error = "NMRB rejection must carry zero memberships.";
                return false;
            }

            var offset = 21 + reasonLength;
            var memberships = new List<NmrbMembership>(membershipCount);
            for (var i = 0; i < membershipCount; i++)
            {
                if (offset + 2 > span.Length)
                {
                    error = "NMRB membership is truncated.";
                    return false;
                }

                var groupLength = NumberingBinary.ReadUInt16(span[offset..]);
                offset += 2;
                if (groupLength is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets
                    || offset + groupLength + 24 > span.Length)
                {
                    error = "NMRB membership length is invalid.";
                    return false;
                }

                var articleNumber = NumberingBinary.ReadUInt64(span[(offset + groupLength)..]);
                if (articleNumber == 0)
                {
                    error = "NMRB article number 0 is invalid.";
                    return false;
                }

                memberships.Add(new NmrbMembership
                {
                    GroupOctets = span.Slice(offset, groupLength).ToArray(),
                    ArticleNumber = articleNumber,
                    AllocationGeneration = NumberingBinary.ReadUInt64(span[(offset + groupLength + 8)..]),
                    OwnerGeneration = NumberingBinary.ReadUInt64(span[(offset + groupLength + 16)..]),
                });
                offset += groupLength + 24;
            }

            if (offset != span.Length)
            {
                error = "NMRB record leftover bytes.";
                return false;
            }

            record = new NmrbRecord
            {
                ProducerId = NumberingBinary.ReadUInt64(span),
                ProducerSeq = NumberingBinary.ReadUInt64(span[8..]),
                Status = status,
                RejectReason = span.Slice(19, reasonLength).ToArray(),
                Memberships = memberships,
            };
            return true;
        }

        /// <summary>Computes the encoded body length of one NMRB record, excluding the 4-byte length prefix.</summary>
        /// <param name="record">Record whose reject reason and memberships determine the body size.</param>
        /// <returns>Fixed fields plus reject-reason octets and membership blocks.</returns>
        private static int RecordBodyLength(NmrbRecord record)
        {
            var size = 8 + 8 + 1 + 2 + record.RejectReason.Length + 2;
            foreach (var membership in record.Memberships)
            {
                size += 2 + membership.GroupOctets.Length + 24;
            }

            return size;
        }
    }
}
