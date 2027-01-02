using VectorNNTPD.Common.Articles.OverviewDb;

namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>One decoded NMIB input record. Invalid records keep <see cref="Error"/> set.</summary>
    /// <remarks>
    /// A valid envelope may contain invalid records. The runtime allocates valid records and
    /// publishes a per-record NMRB rejection for invalid ones. One bad article does not discard
    /// unrelated records in the same batch.
    /// </remarks>
    internal sealed class NmibRecord
    {
        /// <summary>Producer identity. Must be non-zero and equal the overview payload producer identity.</summary>
        internal required ulong ProducerId { get; init; }

        /// <summary>Producer sequence. Must be non-zero and equal the overview payload producer sequence.</summary>
        internal required ulong ProducerSeq { get; init; }

        /// <summary>Producer result routing key, 1 through 255 octets when the record is valid.</summary>
        internal required byte[] ReplyKey { get; init; }

        /// <summary>
        /// OverviewArticleV1 bytes copied from the record. Lifetime is the decoded batch body.
        /// </summary>
        internal required ReadOnlyMemory<byte> OverviewPayload { get; init; }

        /// <summary>Decoded overview when <see cref="IsValid"/> is true; otherwise unused.</summary>
        internal OverviewArticleV1? Overview { get; init; }

        /// <summary>Rejection reason when the record is invalid; otherwise <see langword="null"/>.</summary>
        internal string? Error { get; init; }

        /// <summary>Gets whether this record decoded and passed identity and newsgroup checks.</summary>
        internal bool IsValid => Error is null && Overview is not null;
    }

    /// <summary>Decoded NMIB batch.</summary>
    internal sealed class NmibBatch
    {
        /// <summary>Batch sequence copied from the v2 envelope.</summary>
        internal required ulong BatchSequence { get; init; }

        /// <summary>Decoded input records in wire order, including invalid records retained with an error.</summary>
        internal required IReadOnlyList<NmibRecord> Records { get; init; }
    }

    /// <summary>NMIB encode and decode.</summary>
    /// <remarks>
    /// Frame version is 2. Each record is: length u32, producer id u64, producer seq u64,
    /// reply-key length u16, reply-key octets, overview length u32, OverviewArticleV1 bytes.
    /// An invalid envelope fails the whole batch. An invalid record is retained with
    /// <see cref="NmibRecord.Error"/> set.
    /// </remarks>
    internal static class NmibCodec
    {
        /// <summary>Magic octets <c>NMIB</c>.</summary>
        internal static ReadOnlySpan<byte> Magic => "NMIB"u8;

        /// <summary>Encodes one NMIB batch.</summary>
        /// <param name="batchSequence">Batch sequence written into the v2 header.</param>
        /// <param name="records">Non-empty input records to encode in order.</param>
        /// <returns>A complete NMIB body including the CRC-32C trailer.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="records"/> is null.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="records"/> is empty.</exception>
        /// <remarks>Encode trusts the caller. Decode validates identity, payload, and newsgroups.</remarks>
        internal static byte[] Encode(ulong batchSequence, IReadOnlyList<NmibRecord> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                throw new ArgumentOutOfRangeException(nameof(records), "NMIB record count must be non-zero.");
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
                NumberingBinary.WriteUInt16(frame.AsSpan(offset + 16), (ushort)record.ReplyKey.Length);
                record.ReplyKey.CopyTo(frame.AsSpan(offset + 18));
                var payloadOffset = offset + 18 + record.ReplyKey.Length;
                NumberingBinary.WriteUInt32(frame.AsSpan(payloadOffset), (uint)record.OverviewPayload.Length);
                record.OverviewPayload.Span.CopyTo(frame.AsSpan(payloadOffset + 4));
                offset += bodyLength;
            }

            NumberingCrc.WriteTrailer(frame);
            return frame;
        }

        /// <summary>
        /// Decodes a batch envelope. Invalid records are retained with an error so one bad article
        /// does not discard unrelated records.
        /// </summary>
        /// <param name="body">Complete AMQP body.</param>
        /// <param name="maxBodyBytes">Configured maximum NMIB body length.</param>
        /// <param name="batch">Decoded batch on envelope success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on envelope success; otherwise a stable batch rejection reason.</param>
        /// <returns>
        /// <see langword="true"/> when the envelope and record framing are valid.
        /// Per-record validation failures do not fail the batch.
        /// </returns>
        internal static bool TryDecode(ReadOnlyMemory<byte> body, int maxBodyBytes, out NmibBatch? batch, out string error)
        {
            batch = null;
            error = string.Empty;
            if (!BatchEnvelope.TryReadHeader(body.Span, maxBodyBytes, Magic, out var recordCount, out var batchSequence, out error))
            {
                return false;
            }

            var records = new List<NmibRecord>((int)recordCount);
            var offset = NumberingLimits.BatchHeaderLength;
            var end = body.Length - NumberingLimits.CrcLength;
            for (var i = 0; i < recordCount; i++)
            {
                if (offset + 4 > end)
                {
                    error = "NMIB record is truncated.";
                    return false;
                }

                var recordLength = NumberingBinary.ReadUInt32(body.Span[offset..]);
                offset += 4;
                if (recordLength < 22 || offset + recordLength > end)
                {
                    error = "NMIB record length is invalid.";
                    return false;
                }

                records.Add(DecodeRecord(body.Slice(offset, (int)recordLength)));
                offset += (int)recordLength;
            }

            if (offset != end)
            {
                error = "NMIB leftover bytes after the declared records.";
                return false;
            }

            batch = new NmibBatch { BatchSequence = batchSequence, Records = records };
            return true;
        }

        /// <summary>Decodes one NMIB record. Structural or identity failures produce an invalid record.</summary>
        /// <param name="record">Exact record body, sliced from the batch body.</param>
        /// <returns>A valid record, or an invalid record that keeps producer fields and an error.</returns>
        private static NmibRecord DecodeRecord(ReadOnlyMemory<byte> record)
        {
            var span = record.Span;
            var producerId = NumberingBinary.ReadUInt64(span);
            var producerSeq = NumberingBinary.ReadUInt64(span[8..]);
            var replyLength = NumberingBinary.ReadUInt16(span[16..]);
            if (replyLength is < 1 or > NumberingLimits.MaxReplyKeyOctets || 18 + replyLength + 4 > span.Length)
            {
                return Invalid(producerId, producerSeq, [], ReadOnlyMemory<byte>.Empty, "NMIB reply key length is invalid.");
            }

            var replyKey = span.Slice(18, replyLength).ToArray();
            var payloadLength = NumberingBinary.ReadUInt32(span[(18 + replyLength)..]);
            var payloadOffset = 22 + replyLength;
            if (payloadOffset + payloadLength != span.Length)
            {
                return Invalid(producerId, producerSeq, replyKey, ReadOnlyMemory<byte>.Empty, "NMIB overview payload length is invalid.");
            }

            var payload = record.Slice(payloadOffset, (int)payloadLength);
            if (producerId == 0 || producerSeq == 0)
            {
                return Invalid(producerId, producerSeq, replyKey, payload, "NMIB producer identity or sequence is zero.");
            }

            OverviewArticleV1 overview;
            try
            {
                overview = OverviewArticleV1Codec.Decode(payload.Span);
            }
            catch (InvalidOperationException)
            {
                return Invalid(producerId, producerSeq, replyKey, payload, "NMIB overview payload is invalid.");
            }

            if (overview.ProducerId != producerId || overview.ProducerSeq != producerSeq)
            {
                return Invalid(producerId, producerSeq, replyKey, payload, "NMIB producer identity does not match the overview payload.");
            }

            Span<byte> messageIdHash = stackalloc byte[NumberingLimits.HashLength];
            NumberingIdentity.HashMessageId(overview.MessageId, messageIdHash);
            if (!messageIdHash.SequenceEqual(overview.ArticleId))
            {
                return Invalid(producerId, producerSeq, replyKey, payload, "NMIB article identity does not match the Message-ID digest.");
            }

            if (overview.Newsgroups.Count == 0)
            {
                return Invalid(producerId, producerSeq, replyKey, payload, "NMIB overview payload names no newsgroup.");
            }

            foreach (var group in overview.Newsgroups)
            {
                if (!GroupName.TryValidate(group, out var groupError))
                {
                    return Invalid(producerId, producerSeq, replyKey, payload, groupError);
                }
            }

            return new NmibRecord
            {
                ProducerId = producerId,
                ProducerSeq = producerSeq,
                ReplyKey = replyKey,
                OverviewPayload = payload,
                Overview = overview,
            };
        }

        /// <summary>Builds an invalid NMIB record that still identifies the producer when those fields were readable.</summary>
        /// <param name="producerId">Producer identity read from the record, or 0 when unread.</param>
        /// <param name="producerSeq">Producer sequence read from the record, or 0 when unread.</param>
        /// <param name="replyKey">Reply key copied when its length was valid; otherwise empty.</param>
        /// <param name="payload">Overview payload slice when framing was valid; otherwise empty.</param>
        /// <param name="error">Stable per-record rejection reason.</param>
        /// <returns>A record whose <see cref="NmibRecord.IsValid"/> is false.</returns>
        private static NmibRecord Invalid(
            ulong producerId,
            ulong producerSeq,
            byte[] replyKey,
            ReadOnlyMemory<byte> payload,
            string error) =>
            new()
            {
                ProducerId = producerId,
                ProducerSeq = producerSeq,
                ReplyKey = replyKey,
                OverviewPayload = payload,
                Error = error,
            };

        /// <summary>Computes the encoded body length of one NMIB record, excluding the 4-byte length prefix.</summary>
        /// <param name="record">Record whose reply key and overview payload lengths determine the body size.</param>
        /// <returns>Fixed fields plus reply-key and overview payload lengths.</returns>
        private static int RecordBodyLength(NmibRecord record) =>
            8 + 8 + 2 + record.ReplyKey.Length + 4 + record.OverviewPayload.Length;
    }
}
