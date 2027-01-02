namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Compact protobuf encoder/decoder for <see cref="OverviewArticleV1"/>.
    /// </summary>
    /// <remarks>
    /// Canonicalises <see cref="ArticleRecord"/> overview fields, then encodes schema
    /// version 2 with producer identity. The article body is not copied. Header fields
    /// are written as protobuf length-delimited <c>bytes</c> (not UTF-8-decoded).
    /// Decode copies those octets unchanged so values with <c>0x80</c>–<c>0xFF</c>
    /// round-trip. Retries must republish journal-stored bytes rather than encoding
    /// again. RabbitMQ transport is not this type's responsibility.
    /// </remarks>
    internal static class OverviewArticleV1Codec
    {
        /// <summary>Protobuf wire type 0, used for schema version, bytes, and lines.</summary>
        private const int WireVarint = 0;

        /// <summary>Protobuf wire type 2, used for article id and the text fields.</summary>
        private const int WireLengthDelimited = 2;

        /// <summary>Field number 1. Varint schema version.</summary>
        private const int FieldSchemaVersion = 1;

        /// <summary>Field number 2. Length-delimited 32-byte <see cref="ArticleId"/> digest.</summary>
        private const int FieldArticleId = 2;

        /// <summary>Field number 3. Length-delimited Message-ID header value octets.</summary>
        private const int FieldMessageId = 3;

        /// <summary>Field number 4. Repeated length-delimited newsgroup token octets.</summary>
        private const int FieldNewsgroups = 4;

        /// <summary>Field number 5. Length-delimited Subject header value octets.</summary>
        private const int FieldSubject = 5;

        /// <summary>Field number 6. Length-delimited From header value octets.</summary>
        private const int FieldFrom = 6;

        /// <summary>Field number 7. Length-delimited winning Date header value octets.</summary>
        private const int FieldDate = 7;

        /// <summary>Field number 8. Length-delimited References header value octets.</summary>
        private const int FieldReferences = 8;

        /// <summary>Field number 9. Varint article size. Negative <see cref="ArticleRecord.ArtSize"/> is written as 0.</summary>
        private const int FieldBytes = 9;

        /// <summary>Field number 10. Varint body line count. Negative <see cref="ArticleRecord.ArtLines"/> is written as 0.</summary>
        private const int FieldLines = 10;

        /// <summary>Field number 11. Varint stable producer identity.</summary>
        private const int FieldProducerId = 11;

        /// <summary>Field number 12. Varint producer sequence.</summary>
        private const int FieldProducerSeq = 12;

        /// <summary>
        /// Per comma-separated Newsgroups piece added by <see cref="GetMaxEncodedSize"/>.
        /// Slack for that token's key and length varint, not a measured tag size.
        /// </summary>
        private const int TagOverhead = 10;

        /// <summary>
        /// Fixed slack in <see cref="GetMaxEncodedSize"/> for the scalar keys, varints, and article-id framing.
        /// </summary>
        private const int FixedScalarOverhead = 128;

        /// <summary>
        /// Upper bound of the encoded payload for <paramref name="record"/>.
        /// </summary>
        /// <param name="record">Canonical article whose overview fields will be encoded.</param>
        /// <returns>A rent size large enough for <see cref="Encode(in ArticleRecord, ulong, ulong, Span{byte})"/>.</returns>
        internal static int GetMaxEncodedSize(in ArticleRecord record)
        {
            var newsgroups = record.Newsgroups;
            var groupTagOverhead = 0;
            var remaining = newsgroups;
            while (!remaining.IsEmpty)
            {
                groupTagOverhead += TagOverhead;
                var comma = remaining.IndexOf((byte)',');
                remaining = comma < 0 ? default : remaining[(comma + 1)..];
            }

            return FixedScalarOverhead
                + ArticleId.Length
                + record.MessageId.Length
                + newsgroups.Length
                + groupTagOverhead
                + record.Subject.Length
                + record.From.Length
                + record.Date.Length
                + record.References.Length;
        }

        /// <summary>
        /// Canonicalises <paramref name="record"/> and encodes schema version 2 with producer identity.
        /// </summary>
        /// <param name="record">CanonicalV1 article. The body is not copied.</param>
        /// <param name="producerId">Non-zero producer identity.</param>
        /// <param name="producerSeq">Non-zero producer sequence assigned to this submission.</param>
        /// <param name="destination">Caller-provided buffer; see <see cref="GetMaxEncodedSize"/>.</param>
        /// <returns>The number of bytes written.</returns>
        /// <exception cref="ArgumentException">Thrown when the destination is too small or producer fields are zero.</exception>
        /// <exception cref="OverviewCanonicalisationException">Thrown when metadata cannot be canonicalised.</exception>
        internal static int Encode(in ArticleRecord record, ulong producerId, ulong producerSeq, Span<byte> destination)
        {
            var canonical = OverviewArticleCanonicaliser.Canonicalise(record);
            return Encode(canonical, producerId, producerSeq, destination);
        }

        /// <summary>
        /// Encodes already canonical overview fields with producer identity.
        /// </summary>
        internal static int Encode(OverviewCanonicalArticle canonical, ulong producerId, ulong producerSeq, Span<byte> destination)
        {
            ArgumentNullException.ThrowIfNull(canonical);
            if (producerId == 0 || producerSeq == 0)
            {
                throw new ArgumentException("OverviewDB producer identity and sequence must be non-zero.");
            }

            var written = 0;
            written += WriteVarintField(destination[written..], FieldSchemaVersion, OverviewArticleV1.CurrentSchemaVersion);
            written += WriteBytesField(destination[written..], FieldArticleId, canonical.ArticleId);
            written += WriteBytesField(destination[written..], FieldMessageId, canonical.MessageId);
            foreach (var group in canonical.Newsgroups)
            {
                written += WriteBytesField(destination[written..], FieldNewsgroups, group);
            }

            written += WriteBytesField(destination[written..], FieldSubject, canonical.Subject);
            written += WriteBytesField(destination[written..], FieldFrom, canonical.From);
            written += WriteBytesField(destination[written..], FieldDate, canonical.Date);
            written += WriteBytesField(destination[written..], FieldReferences, canonical.References);
            written += WriteVarintField(destination[written..], FieldBytes, canonical.Bytes);
            written += WriteVarintField(destination[written..], FieldLines, canonical.Lines);
            written += WriteVarintField64(destination[written..], FieldProducerId, producerId);
            written += WriteVarintField64(destination[written..], FieldProducerSeq, producerSeq);
            return written;
        }

        /// <summary>
        /// Allocates a compact encoded payload for tests and diagnostics.
        /// </summary>
        internal static byte[] Encode(OverviewCanonicalArticle canonical, ulong producerId, ulong producerSeq)
        {
            var buffer = new byte[FixedScalarOverhead
                + canonical.ArticleId.Length
                + canonical.MessageId.Length
                + canonical.Subject.Length
                + canonical.From.Length
                + canonical.Date.Length
                + canonical.References.Length
                + canonical.Newsgroups.Sum(static group => group.Length + TagOverhead)];
            var written = Encode(canonical, producerId, producerSeq, buffer);
            if (written == buffer.Length)
            {
                return buffer;
            }

            var exact = new byte[written];
            buffer.AsSpan(0, written).CopyTo(exact);
            return exact;
        }

        /// <summary>
        /// Allocates a compact encoded payload for tests and diagnostics.
        /// </summary>
        /// <param name="record">Canonical article to encode.</param>
        /// <param name="producerId">Non-zero producer identity.</param>
        /// <param name="producerSeq">Non-zero producer sequence.</param>
        /// <returns>The protobuf bytes, sized exactly to the encoded length.</returns>
        internal static byte[] Encode(in ArticleRecord record, ulong producerId, ulong producerSeq)
        {
            var buffer = new byte[GetMaxEncodedSize(record)];
            var written = Encode(record, producerId, producerSeq, buffer);
            if (written == buffer.Length)
            {
                return buffer;
            }

            var exact = new byte[written];
            buffer.AsSpan(0, written).CopyTo(exact);
            return exact;
        }

        /// <summary>
        /// Decodes a protobuf payload produced by <see cref="Encode(in ArticleRecord, ulong, ulong, Span{byte})"/>.
        /// </summary>
        /// <param name="payload">OverviewDB handoff bytes.</param>
        /// <returns>The decoded message.</returns>
        /// <exception cref="InvalidOperationException">Thrown when the payload is truncated or uses an unknown wire type.</exception>
        internal static OverviewArticleV1 Decode(ReadOnlySpan<byte> payload)
        {
            var message = new OverviewArticleV1();
            var remaining = payload;
            while (!remaining.IsEmpty)
            {
                remaining = ReadVarint(remaining, out var key);
                var field = (int)(key >> 3);
                var wire = (int)(key & 0x7);
                switch (wire)
                {
                    case WireVarint:
                        remaining = ReadVarint(remaining, out var number);
                        switch (field)
                        {
                            case FieldSchemaVersion:
                                message.SchemaVersion = (uint)number;
                                break;
                            case FieldBytes:
                                message.Bytes = (uint)number;
                                break;
                            case FieldLines:
                                message.Lines = (uint)number;
                                break;
                            case FieldProducerId:
                                message.ProducerId = number;
                                break;
                            case FieldProducerSeq:
                                message.ProducerSeq = number;
                                break;
                        }

                        break;
                    case WireLengthDelimited:
                        remaining = ReadVarint(remaining, out var length);
                        if (length > (ulong)remaining.Length)
                        {
                            throw new InvalidOperationException("OverviewDB protobuf payload is truncated.");
                        }

                        var slice = remaining[..(int)length];
                        remaining = remaining[(int)length..];
                        switch (field)
                        {
                            case FieldArticleId:
                                message.ArticleId = CopyFieldBytes(slice);
                                break;
                            case FieldMessageId:
                                message.MessageId = CopyFieldBytes(slice);
                                break;
                            case FieldNewsgroups:
                                message.Newsgroups.Add(CopyFieldBytes(slice));
                                break;
                            case FieldSubject:
                                message.Subject = CopyFieldBytes(slice);
                                break;
                            case FieldFrom:
                                message.From = CopyFieldBytes(slice);
                                break;
                            case FieldDate:
                                message.Date = CopyFieldBytes(slice);
                                break;
                            case FieldReferences:
                                message.References = CopyFieldBytes(slice);
                                break;
                        }

                        break;
                    default:
                        throw new InvalidOperationException($"Unsupported protobuf wire type {wire}.");
                }
            }

            ValidateDecoded(message);
            return message;
        }

        /// <summary>Rejects unsupported schema versions and missing producer identity.</summary>
        /// <param name="message">Decoded message.</param>
        internal static void ValidateDecoded(OverviewArticleV1 message)
        {
            ArgumentNullException.ThrowIfNull(message);
            if (message.SchemaVersion != OverviewArticleV1.CurrentSchemaVersion)
            {
                throw new InvalidOperationException($"Unsupported OverviewDB schema version {message.SchemaVersion}.");
            }

            if (message.ProducerId == 0 || message.ProducerSeq == 0)
            {
                throw new InvalidOperationException("OverviewDB producer identity and sequence are required.");
            }

            if (message.ArticleId.Length != ArticleId.Length)
            {
                throw new InvalidOperationException("OverviewDB article identity must be 32 bytes.");
            }
        }

        /// <summary>
        /// Returns whether <paramref name="payload"/> contains every byte of <paramref name="artData"/>.
        /// </summary>
        /// <param name="payload">Encoded overview message.</param>
        /// <param name="artData">Canonical article bytes.</param>
        /// <returns><see langword="true"/> when the full article is present as a contiguous span.</returns>
        internal static bool ContainsCompleteArticle(ReadOnlySpan<byte> payload, ReadOnlySpan<byte> artData)
            => artData.Length > 0 && payload.IndexOf(artData) >= 0;

        /// <summary>
        /// Copies length-delimited overview field octets. Empty slices reuse <see cref="Array.Empty{T}"/>.
        /// </summary>
        /// <param name="slice">Field payload from the protobuf stream.</param>
        /// <returns>Owned copy of <paramref name="slice"/>, or an empty array when the field length is zero.</returns>
        private static byte[] CopyFieldBytes(ReadOnlySpan<byte> slice)
            => slice.IsEmpty ? [] : slice.ToArray();

        /// <summary>Writes a protobuf key with wire type <see cref="WireVarint"/> and then <paramref name="value"/>.</summary>
        /// <param name="destination">Remaining encode buffer.</param>
        /// <param name="fieldNumber">Protobuf field number.</param>
        /// <param name="value">Unsigned scalar.</param>
        /// <returns>Bytes written.</returns>
        /// <exception cref="ArgumentException">Thrown when <paramref name="destination"/> is too small.</exception>
        private static int WriteVarintField(Span<byte> destination, int fieldNumber, uint value)
        {
            var written = WriteKey(destination, fieldNumber, WireVarint);
            written += WriteVarint(destination[written..], value);
            return written;
        }

        /// <summary>
        /// Writes a length-delimited field by copying <paramref name="value"/> unchanged. Does not UTF-8-encode.
        /// </summary>
        /// <param name="destination">Remaining encode buffer.</param>
        /// <param name="fieldNumber">Protobuf field number.</param>
        /// <param name="value">Raw field bytes.</param>
        /// <returns>Bytes written, including key, length, and payload.</returns>
        /// <exception cref="ArgumentException">Thrown when the key, length, or payload does not fit.</exception>
        private static int WriteBytesField(Span<byte> destination, int fieldNumber, ReadOnlySpan<byte> value)
        {
            var written = WriteKey(destination, fieldNumber, WireLengthDelimited);
            written += WriteVarint(destination[written..], (uint)value.Length);
            if (destination.Length - written < value.Length)
            {
                throw new ArgumentException("OverviewDB protobuf destination is too small.", nameof(destination));
            }

            value.CopyTo(destination[written..]);
            return written + value.Length;
        }

        /// <summary>Writes a 64-bit varint field.</summary>
        private static int WriteVarintField64(Span<byte> destination, int fieldNumber, ulong value)
        {
            var written = WriteKey(destination, fieldNumber, WireVarint);
            written += WriteVarint64(destination[written..], value);
            return written;
        }

        /// <summary>Writes <c>(fieldNumber &lt;&lt; 3) | wireType</c> as a varint.</summary>
        /// <param name="destination">Remaining encode buffer.</param>
        /// <param name="fieldNumber">Protobuf field number.</param>
        /// <param name="wireType"><see cref="WireVarint"/> or <see cref="WireLengthDelimited"/>.</param>
        /// <returns>Bytes written.</returns>
        /// <exception cref="ArgumentException">Thrown when <paramref name="destination"/> is too small.</exception>
        private static int WriteKey(Span<byte> destination, int fieldNumber, int wireType) =>
            WriteVarint(destination, ((uint)fieldNumber << 3) | (uint)wireType);

        /// <summary>
        /// Writes <paramref name="value"/> as a protobuf varint, 7 bits per byte with the continuation bit <c>0x80</c>.
        /// </summary>
        /// <param name="destination">Remaining encode buffer.</param>
        /// <param name="value">Unsigned value. At most five bytes are emitted.</param>
        /// <returns>Bytes written.</returns>
        /// <exception cref="ArgumentException">Thrown when a continuation or final byte would pass the end of <paramref name="destination"/>.</exception>
        private static int WriteVarint(Span<byte> destination, uint value)
        {
            var written = 0;
            while (value >= 0x80)
            {
                if (written >= destination.Length)
                {
                    throw new ArgumentException("OverviewDB protobuf destination is too small.", nameof(destination));
                }

                destination[written++] = (byte)(value | 0x80);
                value >>= 7;
            }

            if (written >= destination.Length)
            {
                throw new ArgumentException("OverviewDB protobuf destination is too small.", nameof(destination));
            }

            destination[written++] = (byte)value;
            return written;
        }

        /// <summary>Writes an unsigned 64-bit protobuf varint.</summary>
        private static int WriteVarint64(Span<byte> destination, ulong value)
        {
            var written = 0;
            while (value >= 0x80)
            {
                if (written >= destination.Length)
                {
                    throw new ArgumentException("OverviewDB protobuf destination is too small.", nameof(destination));
                }

                destination[written++] = (byte)(value | 0x80);
                value >>= 7;
            }

            if (written >= destination.Length)
            {
                throw new ArgumentException("OverviewDB protobuf destination is too small.", nameof(destination));
            }

            destination[written++] = (byte)value;
            return written;
        }

        /// <summary>
        /// Reads one protobuf varint from the front of <paramref name="source"/>.
        /// </summary>
        /// <param name="source">Remaining payload.</param>
        /// <param name="value">Decoded integer. Low 7 bits of each byte are accumulated until the continuation bit is clear.</param>
        /// <returns>The unread suffix after the varint.</returns>
        /// <exception cref="InvalidOperationException">
        /// Thrown when the payload ends before a byte with bit <c>0x80</c> clear, or when the shift would exceed 63
        /// (<c>OverviewDB protobuf varint is too long.</c> / <c>OverviewDB protobuf payload is truncated.</c>).
        /// </exception>
        private static ReadOnlySpan<byte> ReadVarint(ReadOnlySpan<byte> source, out ulong value)
        {
            value = 0;
            var shift = 0;
            var index = 0;
            while (index < source.Length)
            {
                var b = source[index++];
                value |= (ulong)(b & 0x7F) << shift;
                if ((b & 0x80) == 0)
                {
                    return source[index..];
                }

                shift += 7;
                if (shift > 63)
                {
                    throw new InvalidOperationException("OverviewDB protobuf varint is too long.");
                }
            }

            throw new InvalidOperationException("OverviewDB protobuf payload is truncated.");
        }
    }
}
