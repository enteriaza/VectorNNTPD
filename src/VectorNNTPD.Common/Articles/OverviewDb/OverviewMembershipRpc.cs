using System.Buffers.Binary;
using System.Text;

namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Byte-oriented membership RPC frames exchanged between Reader/Transit publishers and OverviewDB servers.
    /// </summary>
    /// <remarks>
    /// Message-ID and newsgroup octets are copied unchanged. Article bodies are never included.
    /// A response is durable only when the receiver has committed or confirmed the membership.
    /// </remarks>
    internal static class OverviewMembershipRpc
    {
        /// <summary>Frame magic <c>OVDM</c>.</summary>
        public const uint Magic = 0x4D44564F;

        /// <summary>Current RPC version.</summary>
        public const ushort Version = 1;

        /// <summary>Lookup operation.</summary>
        public const byte OperationLookup = 1;

        /// <summary>Frozen publish operation.</summary>
        public const byte OperationPublish = 2;

        /// <summary>Frozen publish of a contiguous producer-sequence window.</summary>
        public const byte OperationPublishBatch = 3;

        /// <summary>Lookup of several memberships on one frozen partition.</summary>
        public const byte OperationLookupBatch = 4;

        /// <summary>Maximum records in one publish batch. Matches the publisher window.</summary>
        public const int MaxBatchRecords = 64;

        /// <summary>Maximum encoded frame body.</summary>
        public const int MaxFrameBytes = 1_048_576;

        /// <summary>Length prefix size in bytes.</summary>
        public const int LengthPrefixBytes = 4;

        /// <summary>Writes one length-prefixed frame.</summary>
        /// <param name="stream">Destination stream.</param>
        /// <param name="payload">Frame body.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the frame is written.</returns>
        public static async Task WriteFrameAsync(Stream stream, byte[] payload, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(stream);
            ArgumentNullException.ThrowIfNull(payload);
            if (payload.Length is < 1 or > MaxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB membership RPC frame length is invalid.");
            }

            var prefix = new byte[LengthPrefixBytes];
            BinaryPrimitives.WriteUInt32LittleEndian(prefix, (uint)payload.Length);
            await stream.WriteAsync(prefix, cancellationToken).ConfigureAwait(false);
            await stream.WriteAsync(payload, cancellationToken).ConfigureAwait(false);
            await stream.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Reads one length-prefixed frame.</summary>
        /// <param name="stream">Source stream.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The frame body.</returns>
        public static async Task<byte[]> ReadFrameAsync(Stream stream, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(stream);
            var prefix = new byte[LengthPrefixBytes];
            await ReadExactAsync(stream, prefix, cancellationToken).ConfigureAwait(false);
            var length = BinaryPrimitives.ReadUInt32LittleEndian(prefix);
            if (length is < 1 or > MaxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB membership RPC frame length is invalid.");
            }

            var payload = new byte[length];
            await ReadExactAsync(stream, payload, cancellationToken).ConfigureAwait(false);
            return payload;
        }

        /// <summary>Encodes a lookup request.</summary>
        public static byte[] EncodeLookup(
            byte[] newsgroup,
            byte[] messageId,
            ulong partitionId,
            int serverId,
            ulong generation)
        {
            var writer = new BufferWriter();
            WriteHeader(writer, OperationLookup);
            writer.WriteUInt64(partitionId);
            writer.WriteInt32(serverId);
            writer.WriteUInt64(generation);
            writer.WriteBytes(newsgroup);
            writer.WriteBytes(messageId);
            return writer.ToArray();
        }

        /// <summary>Encodes a lookup batch against one frozen partition owner.</summary>
        public static byte[] EncodeLookupBatch(
            ulong partitionId,
            int serverId,
            ulong generation,
            byte[][] newsgroups,
            byte[][] messageIds)
        {
            ArgumentNullException.ThrowIfNull(newsgroups);
            ArgumentNullException.ThrowIfNull(messageIds);
            if (newsgroups.Length != messageIds.Length || newsgroups.Length is < 1 or > MaxBatchRecords)
            {
                throw new InvalidOperationException("OverviewDB membership lookup batch size is invalid.");
            }

            var writer = new BufferWriter();
            WriteHeader(writer, OperationLookupBatch);
            writer.WriteUInt64(partitionId);
            writer.WriteInt32(serverId);
            writer.WriteUInt64(generation);
            writer.WriteUInt32((uint)newsgroups.Length);
            for (var i = 0; i < newsgroups.Length; i++)
            {
                writer.WriteBytes(newsgroups[i]);
                writer.WriteBytes(messageIds[i]);
            }

            return writer.ToArray();
        }

        /// <summary>Encodes a frozen publish request.</summary>
        public static byte[] EncodePublish(OverviewMembershipPublishRequest request)
        {
            ArgumentNullException.ThrowIfNull(request);
            var writer = new BufferWriter();
            WriteHeader(writer, OperationPublish);
            writer.WriteUInt64(request.PartitionId);
            writer.WriteInt32(request.ServerId);
            writer.WriteUInt64(request.Generation);
            writer.WriteUInt64(request.ProducerId);
            writer.WriteUInt64(request.ProducerSeq);
            writer.WriteBytes(request.Newsgroup);
            writer.WriteBytes(request.Article.MessageId);
            writer.WriteBytes(request.Article.Subject);
            writer.WriteBytes(request.Article.From);
            writer.WriteBytes(request.Article.Date);
            writer.WriteBytes(request.Article.References);
            writer.WriteUInt32(request.Article.Bytes);
            writer.WriteUInt32(request.Article.Lines);
            writer.WriteUInt64(request.ArticleNumber);
            return writer.ToArray();
        }

        /// <summary>Encodes a frozen publish batch. Every record shares partition, owner, generation, and producer.</summary>
        /// <param name="requests">Contiguous frozen membership requests.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodePublishBatch(OverviewMembershipPublishRequest[] requests)
        {
            ArgumentNullException.ThrowIfNull(requests);
            if (requests.Length is < 1 or > MaxBatchRecords)
            {
                throw new InvalidOperationException("OverviewDB membership publish batch size is invalid.");
            }

            var first = requests[0];
            var writer = new BufferWriter();
            WriteHeader(writer, OperationPublishBatch);
            writer.WriteUInt64(first.PartitionId);
            writer.WriteInt32(first.ServerId);
            writer.WriteUInt64(first.Generation);
            writer.WriteUInt64(first.ProducerId);
            writer.WriteUInt32((uint)requests.Length);
            for (var i = 0; i < requests.Length; i++)
            {
                var request = requests[i];
                if (request.PartitionId != first.PartitionId
                    || request.ServerId != first.ServerId
                    || request.Generation != first.Generation
                    || request.ProducerId != first.ProducerId)
                {
                    throw new InvalidOperationException("OverviewDB membership publish batch records must share one frozen owner.");
                }

                writer.WriteUInt64(request.ProducerSeq);
                writer.WriteBytes(request.Newsgroup);
                writer.WriteBytes(request.Article.MessageId);
                writer.WriteBytes(request.Article.Subject);
                writer.WriteBytes(request.Article.From);
                writer.WriteBytes(request.Article.Date);
                writer.WriteBytes(request.Article.References);
                writer.WriteUInt32(request.Article.Bytes);
                writer.WriteUInt32(request.Article.Lines);
                writer.WriteUInt64(request.ArticleNumber);
            }

            return writer.ToArray();
        }

        /// <summary>Decodes a request frame.</summary>
        public static OverviewMembershipRpcRequest DecodeRequest(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            ReadHeader(reader, out var operation);
            var request = new OverviewMembershipRpcRequest
            {
                Operation = operation,
                PartitionId = reader.ReadUInt64(),
                ServerId = reader.ReadInt32(),
                Generation = reader.ReadUInt64(),
            };
            if (operation == OperationPublish)
            {
                request.ProducerId = reader.ReadUInt64();
                request.ProducerSeq = reader.ReadUInt64();
            }
            else if (operation == OperationLookupBatch)
            {
                var count = reader.ReadUInt32();
                if (count is < 1 or > MaxBatchRecords)
                {
                    throw new InvalidOperationException("OverviewDB membership lookup batch size is invalid.");
                }

                var records = new OverviewMembershipRpcRequest[count];
                for (var i = 0; i < records.Length; i++)
                {
                    records[i] = new OverviewMembershipRpcRequest
                    {
                        Operation = OperationLookup,
                        PartitionId = request.PartitionId,
                        ServerId = request.ServerId,
                        Generation = request.Generation,
                        Newsgroup = reader.ReadBytes(),
                        MessageId = reader.ReadBytes(),
                    };
                }

                request.Records = records;
                request.Newsgroup = records[0].Newsgroup;
                request.MessageId = records[0].MessageId;
                reader.ThrowIfRemaining();
                return request;
            }
            else if (operation == OperationPublishBatch)
            {
                request.ProducerId = reader.ReadUInt64();
                var count = reader.ReadUInt32();
                if (count is < 1 or > MaxBatchRecords)
                {
                    throw new InvalidOperationException("OverviewDB membership publish batch size is invalid.");
                }

                var records = new OverviewMembershipRpcRequest[count];
                for (var i = 0; i < records.Length; i++)
                {
                    records[i] = new OverviewMembershipRpcRequest
                    {
                        Operation = OperationPublish,
                        PartitionId = request.PartitionId,
                        ServerId = request.ServerId,
                        Generation = request.Generation,
                        ProducerId = request.ProducerId,
                        ProducerSeq = reader.ReadUInt64(),
                        Newsgroup = reader.ReadBytes(),
                        MessageId = reader.ReadBytes(),
                        Subject = reader.ReadBytes(),
                        From = reader.ReadBytes(),
                        Date = reader.ReadBytes(),
                        References = reader.ReadBytes(),
                        Bytes = reader.ReadUInt32(),
                        Lines = reader.ReadUInt32(),
                        ArticleNumber = reader.ReadUInt64(),
                    };
                }

                request.Records = records;
                request.ProducerSeq = records[0].ProducerSeq;
                request.Newsgroup = records[0].Newsgroup;
                request.MessageId = records[0].MessageId;
                reader.ThrowIfRemaining();
                return request;
            }

            request.Newsgroup = reader.ReadBytes();
            request.MessageId = reader.ReadBytes();
            if (operation == OperationPublish)
            {
                request.Subject = reader.ReadBytes();
                request.From = reader.ReadBytes();
                request.Date = reader.ReadBytes();
                request.References = reader.ReadBytes();
                request.Bytes = reader.ReadUInt32();
                request.Lines = reader.ReadUInt32();
                request.ArticleNumber = reader.ReadUInt64();
            }

            reader.ThrowIfRemaining();
            return request;
        }

        /// <summary>Encodes a response frame.</summary>
        public static byte[] EncodeResponse(OverviewMembershipRpcResponse response)
        {
            ArgumentNullException.ThrowIfNull(response);
            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(response.Status);
            writer.WriteUInt64(response.PartitionId);
            writer.WriteUInt64(response.Generation);
            writer.WriteUInt64(response.ArticleNumber);
            writer.WriteUInt64(response.ProducerSeq);
            writer.WriteBytes(Encoding.UTF8.GetBytes(response.FailureReason ?? string.Empty));
            return writer.ToArray();
        }

        /// <summary>Decodes a response frame.</summary>
        public static OverviewMembershipRpcResponse DecodeResponse(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB membership RPC response header is invalid.");
            }

            var response = new OverviewMembershipRpcResponse
            {
                Status = reader.ReadByte(),
                PartitionId = reader.ReadUInt64(),
                Generation = reader.ReadUInt64(),
                ArticleNumber = reader.ReadUInt64(),
                ProducerSeq = reader.ReadUInt64(),
                FailureReason = Encoding.UTF8.GetString(reader.ReadBytes()),
            };
            reader.ThrowIfRemaining();
            return response;
        }

        /// <summary>Encodes one response per publish-batch record.</summary>
        /// <param name="responses">Per-record durable outcomes.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeBatchResponse(OverviewMembershipRpcResponse[] responses)
        {
            ArgumentNullException.ThrowIfNull(responses);
            if (responses.Length is < 1 or > MaxBatchRecords)
            {
                throw new InvalidOperationException("OverviewDB membership publish batch size is invalid.");
            }

            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteUInt32((uint)responses.Length);
            for (var i = 0; i < responses.Length; i++)
            {
                var response = responses[i];
                writer.WriteByte(response.Status);
                writer.WriteUInt64(response.PartitionId);
                writer.WriteUInt64(response.Generation);
                writer.WriteUInt64(response.ArticleNumber);
                writer.WriteUInt64(response.ProducerSeq);
                writer.WriteBytes(Encoding.UTF8.GetBytes(response.FailureReason ?? string.Empty));
            }

            return writer.ToArray();
        }

        /// <summary>Decodes a publish-batch response.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>Per-record outcomes. Transport completion is not durable success.</returns>
        public static OverviewMembershipRpcResponse[] DecodeBatchResponse(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB membership RPC response header is invalid.");
            }

            var count = reader.ReadUInt32();
            if (count is < 1 or > MaxBatchRecords)
            {
                throw new InvalidOperationException("OverviewDB membership publish batch size is invalid.");
            }

            var responses = new OverviewMembershipRpcResponse[count];
            for (var i = 0; i < responses.Length; i++)
            {
                responses[i] = new OverviewMembershipRpcResponse
                {
                    Status = reader.ReadByte(),
                    PartitionId = reader.ReadUInt64(),
                    Generation = reader.ReadUInt64(),
                    ArticleNumber = reader.ReadUInt64(),
                    ProducerSeq = reader.ReadUInt64(),
                    FailureReason = Encoding.UTF8.GetString(reader.ReadBytes()),
                };
            }

            reader.ThrowIfRemaining();
            return responses;
        }

        private static void WriteHeader(BufferWriter writer, byte operation)
        {
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(operation);
        }

        private static void ReadHeader(BufferReader reader, out byte operation)
        {
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB membership RPC request header is invalid.");
            }

            operation = reader.ReadByte();
            if (operation is not OperationLookup and not OperationPublish and not OperationPublishBatch and not OperationLookupBatch)
            {
                throw new InvalidOperationException("OverviewDB membership RPC operation is invalid.");
            }
        }

        private static async Task ReadExactAsync(Stream stream, byte[] buffer, CancellationToken cancellationToken)
        {
            var offset = 0;
            while (offset < buffer.Length)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), cancellationToken)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    throw new IOException("OverviewDB membership RPC connection closed before the frame completed.");
                }

                offset += read;
            }
        }

        private sealed class BufferWriter
        {
            private readonly MemoryStream _stream = new();

            public void WriteByte(byte value) => _stream.WriteByte(value);

            public void WriteUInt16(ushort value)
            {
                Span<byte> buffer = stackalloc byte[2];
                BinaryPrimitives.WriteUInt16LittleEndian(buffer, value);
                _stream.Write(buffer);
            }

            public void WriteUInt32(uint value)
            {
                Span<byte> buffer = stackalloc byte[4];
                BinaryPrimitives.WriteUInt32LittleEndian(buffer, value);
                _stream.Write(buffer);
            }

            public void WriteInt32(int value)
            {
                Span<byte> buffer = stackalloc byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(buffer, value);
                _stream.Write(buffer);
            }

            public void WriteUInt64(ulong value)
            {
                Span<byte> buffer = stackalloc byte[8];
                BinaryPrimitives.WriteUInt64LittleEndian(buffer, value);
                _stream.Write(buffer);
            }

            public void WriteBytes(byte[]? value)
            {
                var bytes = value ?? [];
                WriteUInt32((uint)bytes.Length);
                if (bytes.Length > 0)
                {
                    _stream.Write(bytes);
                }
            }

            public byte[] ToArray() => _stream.ToArray();
        }

        private sealed class BufferReader
        {
            private readonly byte[] _payload;
            private int _offset;

            public BufferReader(byte[] payload) => _payload = payload;

            public byte ReadByte()
            {
                Ensure(1);
                return _payload[_offset++];
            }

            public ushort ReadUInt16()
            {
                Ensure(2);
                var value = BinaryPrimitives.ReadUInt16LittleEndian(_payload.AsSpan(_offset, 2));
                _offset += 2;
                return value;
            }

            public uint ReadUInt32()
            {
                Ensure(4);
                var value = BinaryPrimitives.ReadUInt32LittleEndian(_payload.AsSpan(_offset, 4));
                _offset += 4;
                return value;
            }

            public int ReadInt32()
            {
                Ensure(4);
                var value = BinaryPrimitives.ReadInt32LittleEndian(_payload.AsSpan(_offset, 4));
                _offset += 4;
                return value;
            }

            public ulong ReadUInt64()
            {
                Ensure(8);
                var value = BinaryPrimitives.ReadUInt64LittleEndian(_payload.AsSpan(_offset, 8));
                _offset += 8;
                return value;
            }

            public byte[] ReadBytes()
            {
                var length = ReadUInt32();
                if (length > MaxFrameBytes)
                {
                    throw new InvalidOperationException("OverviewDB membership RPC field length is invalid.");
                }

                Ensure((int)length);
                var bytes = _payload.AsSpan(_offset, (int)length).ToArray();
                _offset += (int)length;
                return bytes;
            }

            public void ThrowIfRemaining()
            {
                if (_offset != _payload.Length)
                {
                    throw new InvalidOperationException("OverviewDB membership RPC frame has trailing bytes.");
                }
            }

            private void Ensure(int count)
            {
                if (_offset + count > _payload.Length)
                {
                    throw new InvalidOperationException("OverviewDB membership RPC frame is truncated.");
                }
            }
        }
    }

    /// <summary>Decoded membership RPC request.</summary>
    internal sealed class OverviewMembershipRpcRequest
    {
        public byte Operation { get; init; }

        public ulong PartitionId { get; init; }

        public int ServerId { get; init; }

        public ulong Generation { get; init; }

        public ulong ProducerId { get; set; }

        public ulong ProducerSeq { get; set; }

        public byte[] Newsgroup { get; set; } = [];

        public byte[] MessageId { get; set; } = [];

        public byte[] Subject { get; set; } = [];

        public byte[] From { get; set; } = [];

        public byte[] Date { get; set; } = [];

        public byte[] References { get; set; } = [];

        public uint Bytes { get; set; }

        public uint Lines { get; set; }

        /// <summary>Authoritative NumberingService article number. Zero is invalid for a new membership.</summary>
        public ulong ArticleNumber { get; set; }

        /// <summary>Publish-batch records when <see cref="Operation"/> is <c>OperationPublishBatch</c>.</summary>
        public OverviewMembershipRpcRequest[] Records { get; set; } = [];
    }

    /// <summary>Decoded membership RPC response. Durable success is never inferred from transport completion.</summary>
    internal sealed class OverviewMembershipRpcResponse
    {
        public required byte Status { get; init; }

        public ulong PartitionId { get; init; }

        public ulong Generation { get; init; }

        public ulong ArticleNumber { get; init; }

        public ulong ProducerSeq { get; init; }

        public string? FailureReason { get; init; }
    }
}
