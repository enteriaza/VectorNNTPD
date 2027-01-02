using System.Buffers.Binary;
using System.Text;
using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Byte-oriented <c>OVDL</c> version 1 frames exchanged between OverviewDB partition owners and locator-shard owners.
    /// </summary>
    /// <remarks>
    /// Message-ID and newsgroup octets are copied unchanged. Overview text and article bodies are never included.
    /// Version 1 serves <see cref="OperationUpsertConfirm"/>, <see cref="OperationLookupMessageId"/>,
    /// and <see cref="OperationExportMemberships"/>. CopyShard remains rejected.
    /// </remarks>
    internal static partial class OverviewLocatorRpc
    {
        /// <summary>Frame magic <c>OVDL</c>.</summary>
        public const uint Magic = 0x4C44564F;

        /// <summary>Current locator RPC version.</summary>
        public const ushort Version = 1;

        /// <summary>Durably write or confirm one membership reference.</summary>
        public const byte OperationUpsertConfirm = 1;

        /// <summary>Group-less Message-ID lookup of every membership on this shard.</summary>
        public const byte OperationLookupMessageId = 2;

        /// <summary>Stream recovered partition memberships for locator rebuild.</summary>
        public const byte OperationExportMemberships = 3;

        /// <summary>Rejected CopyShard operation retained so older callers fail closed.</summary>
        public const byte OperationCopyShard = 4;

        /// <summary>Stream locator-shard membership references for movement copy.</summary>
        public const byte OperationExportShard = 5;

        /// <summary>Prepare isolated destination staging for a recorded movement.</summary>
        public const byte OperationMovePrepare = 6;

        /// <summary>Apply one copied membership page to destination staging.</summary>
        public const byte OperationMoveApply = 7;

        /// <summary>Validate destination staging identity and assignment.</summary>
        public const byte OperationMoveVerify = 8;

        /// <summary>Publish verified destination staging after the catalogue switch.</summary>
        public const byte OperationMoveActivate = 9;

        /// <summary>Maximum memberships packed into one ExportMemberships response.</summary>
        public const int MaxExportMemberships = 512;

        /// <summary>Maximum memberships in one LookupMessageId response.</summary>
        public const int MaxLookupMemberships = LocatorLimits.MaxLookupMemberships;

        /// <summary>Maximum encoded frame body, matching membership RPC.</summary>
        public const int MaxFrameBytes = 1_048_576;

        /// <summary>Length prefix size in bytes.</summary>
        public const int LengthPrefixBytes = 4;

        /// <summary>Maximum encoded failure-reason octets.</summary>
        public const int MaxFailureReasonBytes = 1_024;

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
                throw new InvalidOperationException("OverviewDB locator RPC frame length is invalid.");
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
                throw new InvalidOperationException("OverviewDB locator RPC frame length is invalid.");
            }

            var payload = new byte[length];
            await ReadExactAsync(stream, payload, cancellationToken).ConfigureAwait(false);
            return payload;
        }

        /// <summary>Encodes an UpsertConfirm request.</summary>
        /// <param name="request">Request fields. Identity octets are copied unchanged.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeUpsertConfirm(OverviewLocatorRpcRequest request)
        {
            ArgumentNullException.ThrowIfNull(request);
            ValidateIdentity(request.MessageId, request.Newsgroup, request.PartitionId, request.ArticleNumber);
            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(OperationUpsertConfirm);
            writer.WriteUInt64(request.ShardId);
            writer.WriteInt32(request.ServerId);
            writer.WriteUInt64(request.Generation);
            writer.WriteUInt16(request.BucketId);
            writer.WriteBytes(request.MessageId);
            writer.WriteBytes(request.Newsgroup);
            writer.WriteUInt64(request.PartitionId);
            writer.WriteUInt64(request.ArticleNumber);
            return writer.ToArray();
        }

        /// <summary>Reads the version-1 operation code after validating magic and version.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The operation code.</returns>
        public static byte PeekOperation(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC request header is invalid.");
            }

            return reader.ReadByte();
        }

        /// <summary>Encodes a LookupMessageId request. Identity octets are copied unchanged.</summary>
        /// <param name="request">Lookup request fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeLookup(OverviewLocatorLookupRequest request)
        {
            ArgumentNullException.ThrowIfNull(request);
            ValidateMessageId(request.MessageId);
            if (request.ShardId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC shard identity is invalid.");
            }

            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(OperationLookupMessageId);
            writer.WriteUInt64(request.ShardId);
            writer.WriteInt32(request.ServerId);
            writer.WriteUInt64(request.Generation);
            writer.WriteUInt16(request.BucketId);
            writer.WriteBytes(request.MessageId);
            return writer.ToArray();
        }

        /// <summary>Decodes a LookupMessageId request. Unsupported operations and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded lookup request.</returns>
        public static OverviewLocatorLookupRequest DecodeLookupRequest(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC request header is invalid.");
            }

            var operation = reader.ReadByte();
            if (operation != OperationLookupMessageId)
            {
                throw new InvalidOperationException("OverviewDB locator RPC operation is invalid.");
            }

            var request = new OverviewLocatorLookupRequest
            {
                Operation = operation,
                ShardId = reader.ReadUInt64(),
                ServerId = reader.ReadInt32(),
                Generation = reader.ReadUInt64(),
                BucketId = reader.ReadUInt16(),
                MessageId = reader.ReadBytes(OverviewDbLimits.MaxMessageIdLength),
            };
            reader.ThrowIfRemaining();
            ValidateMessageId(request.MessageId);
            if (request.ShardId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC shard identity is invalid.");
            }

            return request;
        }

        /// <summary>Decodes a request frame. Unsupported operations and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded request.</returns>
        public static OverviewLocatorRpcRequest DecodeRequest(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC request header is invalid.");
            }

            var operation = reader.ReadByte();
            if (operation != OperationUpsertConfirm)
            {
                throw new InvalidOperationException("OverviewDB locator RPC operation is invalid.");
            }

            var request = new OverviewLocatorRpcRequest
            {
                Operation = operation,
                ShardId = reader.ReadUInt64(),
                ServerId = reader.ReadInt32(),
                Generation = reader.ReadUInt64(),
                BucketId = reader.ReadUInt16(),
                MessageId = reader.ReadBytes(OverviewDbLimits.MaxMessageIdLength),
                Newsgroup = reader.ReadBytes(OverviewDbLimits.MaxNewsgroupNameLength),
                PartitionId = reader.ReadUInt64(),
                ArticleNumber = reader.ReadUInt64(),
            };
            reader.ThrowIfRemaining();
            ValidateIdentity(request.MessageId, request.Newsgroup, request.PartitionId, request.ArticleNumber);
            if (request.ShardId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC shard identity is invalid.");
            }

            return request;
        }

        /// <summary>Encodes a classified response.</summary>
        /// <param name="response">Response fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeResponse(OverviewLocatorRpcResponse response)
        {
            ArgumentNullException.ThrowIfNull(response);
            if (!IsDefinedStatus(response.Status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC response status is invalid.");
            }

            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(response.Status);
            writer.WriteUInt64(response.ShardId);
            writer.WriteUInt64(response.Generation);
            writer.WriteUInt64(response.PartitionId);
            writer.WriteUInt64(response.ArticleNumber);
            writer.WriteBytes(EncodeFailureReason(response.FailureReason));
            return writer.ToArray();
        }

        /// <summary>Decodes a response frame. Unknown statuses and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded response.</returns>
        public static OverviewLocatorRpcResponse DecodeResponse(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC response header is invalid.");
            }

            var status = reader.ReadByte();
            if (!IsDefinedStatus(status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC response status is invalid.");
            }

            var response = new OverviewLocatorRpcResponse
            {
                Status = status,
                ShardId = reader.ReadUInt64(),
                Generation = reader.ReadUInt64(),
                PartitionId = reader.ReadUInt64(),
                ArticleNumber = reader.ReadUInt64(),
                FailureReason = DecodeFailureReason(reader.ReadBytes(MaxFailureReasonBytes)),
            };
            reader.ThrowIfRemaining();
            return response;
        }

        /// <summary>Encodes a classified LookupMessageId response.</summary>
        /// <param name="response">Lookup response fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeLookupResponse(OverviewLocatorLookupResponse response)
        {
            ArgumentNullException.ThrowIfNull(response);
            if (!IsDefinedLookupStatus(response.Status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC lookup status is invalid.");
            }

            var memberships = response.Memberships ?? [];
            ValidateLookupMemberships(response.Status, memberships);
            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(response.Status);
            writer.WriteUInt64(response.ShardId);
            writer.WriteUInt64(response.Generation);
            writer.WriteBytes(response.MessageId);
            writer.WriteUInt16((ushort)memberships.Length);
            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                writer.WriteBytes(membership.Newsgroup);
                writer.WriteUInt64(membership.PartitionId);
                writer.WriteUInt64(membership.ArticleNumber);
            }

            writer.WriteBytes(EncodeFailureReason(response.FailureReason));
            return writer.ToArray();
        }

        /// <summary>Decodes a LookupMessageId response. Unknown statuses, oversized collections, and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded lookup response.</returns>
        public static OverviewLocatorLookupResponse DecodeLookupResponse(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC response header is invalid.");
            }

            var status = reader.ReadByte();
            if (!IsDefinedLookupStatus(status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC lookup status is invalid.");
            }

            var shardId = reader.ReadUInt64();
            var generation = reader.ReadUInt64();
            var messageId = reader.ReadBytes(OverviewDbLimits.MaxMessageIdLength);
            var count = reader.ReadUInt16();
            if (count > MaxLookupMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC lookup membership count is invalid.");
            }

            var memberships = new OverviewLocatorLookupMembership[count];
            for (var i = 0; i < count; i++)
            {
                memberships[i] = new OverviewLocatorLookupMembership
                {
                    Newsgroup = reader.ReadBytes(OverviewDbLimits.MaxNewsgroupNameLength),
                    PartitionId = reader.ReadUInt64(),
                    ArticleNumber = reader.ReadUInt64(),
                };
            }

            var response = new OverviewLocatorLookupResponse
            {
                Status = status,
                ShardId = shardId,
                Generation = generation,
                MessageId = messageId,
                Memberships = memberships,
                FailureReason = DecodeFailureReason(reader.ReadBytes(MaxFailureReasonBytes)),
            };
            reader.ThrowIfRemaining();
            ValidateLookupMemberships(response.Status, memberships);
            if (messageId.Length > 0)
            {
                ValidateMessageId(messageId);
            }

            return response;
        }

        /// <summary>Encodes an ExportMemberships request.</summary>
        /// <param name="request">Request fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeExport(OverviewLocatorExportRequest request)
        {
            ArgumentNullException.ThrowIfNull(request);
            if (request.PartitionId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC partition identity is invalid.");
            }

            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(OperationExportMemberships);
            writer.WriteUInt64(request.PartitionId);
            writer.WriteInt32(request.ServerId);
            writer.WriteUInt64(request.Generation);
            writer.WriteUInt32(request.ContinuationIndex);
            return writer.ToArray();
        }

        /// <summary>Decodes an ExportMemberships request. Unsupported operations and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded export request.</returns>
        public static OverviewLocatorExportRequest DecodeExportRequest(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC request header is invalid.");
            }

            var operation = reader.ReadByte();
            if (operation != OperationExportMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC operation is invalid.");
            }

            var request = new OverviewLocatorExportRequest
            {
                Operation = operation,
                PartitionId = reader.ReadUInt64(),
                ServerId = reader.ReadInt32(),
                Generation = reader.ReadUInt64(),
                ContinuationIndex = reader.ReadUInt32(),
            };
            reader.ThrowIfRemaining();
            if (request.PartitionId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC partition identity is invalid.");
            }

            return request;
        }

        /// <summary>Encodes a classified ExportMemberships response.</summary>
        /// <param name="response">Export response fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeExportResponse(OverviewLocatorExportResponse response)
        {
            ArgumentNullException.ThrowIfNull(response);
            if (!IsDefinedExportStatus(response.Status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC export status is invalid.");
            }

            var memberships = response.Memberships ?? [];
            ValidateExportMemberships(response.Status, memberships);
            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(response.Status);
            writer.WriteUInt64(response.PartitionId);
            writer.WriteUInt64(response.Generation);
            writer.WriteUInt64(response.LastCommittedLogSeq);
            writer.WriteUInt32(response.NextContinuationIndex);
            writer.WriteUInt16((ushort)memberships.Length);
            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                writer.WriteBytes(membership.Newsgroup);
                writer.WriteBytes(membership.MessageId);
                writer.WriteUInt64(membership.ArticleNumber);
            }

            writer.WriteBytes(EncodeFailureReason(response.FailureReason));
            var encoded = writer.ToArray();
            if (encoded.Length > MaxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB locator RPC export frame is too large.");
            }

            return encoded;
        }

        /// <summary>Decodes an ExportMemberships response. Unknown statuses, oversized collections, and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded export response.</returns>
        public static OverviewLocatorExportResponse DecodeExportResponse(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC response header is invalid.");
            }

            var status = reader.ReadByte();
            if (!IsDefinedExportStatus(status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC export status is invalid.");
            }

            var partitionId = reader.ReadUInt64();
            var generation = reader.ReadUInt64();
            var lastCommittedLogSeq = reader.ReadUInt64();
            var nextContinuation = reader.ReadUInt32();
            var count = reader.ReadUInt16();
            if (count > MaxExportMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC export membership count is invalid.");
            }

            var memberships = new OverviewLocatorExportMembership[count];
            for (var i = 0; i < count; i++)
            {
                memberships[i] = new OverviewLocatorExportMembership
                {
                    Newsgroup = reader.ReadBytes(OverviewDbLimits.MaxNewsgroupNameLength),
                    MessageId = reader.ReadBytes(OverviewDbLimits.MaxMessageIdLength),
                    ArticleNumber = reader.ReadUInt64(),
                };
            }

            var response = new OverviewLocatorExportResponse
            {
                Status = status,
                PartitionId = partitionId,
                Generation = generation,
                LastCommittedLogSeq = lastCommittedLogSeq,
                NextContinuationIndex = nextContinuation,
                Memberships = memberships,
                FailureReason = DecodeFailureReason(reader.ReadBytes(MaxFailureReasonBytes)),
            };
            reader.ThrowIfRemaining();
            ValidateExportMemberships(status, memberships);
            return response;
        }

        /// <summary>Returns whether <paramref name="status"/> is a defined ExportMemberships outcome.</summary>
        /// <param name="status">Status byte.</param>
        /// <returns><see langword="true"/> when the status is recognised for export.</returns>
        public static bool IsDefinedExportStatus(byte status) =>
            status is (byte)OverviewLocatorRpcStatus.CatalogueUnavailable
                or (byte)OverviewLocatorRpcStatus.OwnershipMismatch
                or (byte)OverviewLocatorRpcStatus.GenerationMismatch
                or (byte)OverviewLocatorRpcStatus.InvalidRequest
                or (byte)OverviewLocatorRpcStatus.Indeterminate
                or (byte)OverviewLocatorRpcStatus.ExportComplete
                or (byte)OverviewLocatorRpcStatus.ExportContinue
                or (byte)OverviewLocatorRpcStatus.PartitionUnavailable;

        /// <summary>Returns whether <paramref name="status"/> is a defined UpsertConfirm outcome.</summary>
        /// <param name="status">Status byte.</param>
        /// <returns><see langword="true"/> when the status is recognised.</returns>
        public static bool IsDefinedStatus(byte status) =>
            status is >= (byte)OverviewLocatorRpcStatus.Durable and <= (byte)OverviewLocatorRpcStatus.ShardNotWritable;

        /// <summary>Returns whether <paramref name="status"/> is a defined LookupMessageId outcome.</summary>
        /// <param name="status">Status byte.</param>
        /// <returns><see langword="true"/> when the status is recognised for lookup.</returns>
        public static bool IsDefinedLookupStatus(byte status) =>
            status is (byte)OverviewLocatorRpcStatus.CatalogueUnavailable
                or (byte)OverviewLocatorRpcStatus.ShardUnavailable
                or (byte)OverviewLocatorRpcStatus.OwnershipMismatch
                or (byte)OverviewLocatorRpcStatus.GenerationMismatch
                or (byte)OverviewLocatorRpcStatus.InvalidRequest
                or (byte)OverviewLocatorRpcStatus.Conflict
                or (byte)OverviewLocatorRpcStatus.Indeterminate
                or (byte)OverviewLocatorRpcStatus.BucketMismatch
                or (byte)OverviewLocatorRpcStatus.Found
                or (byte)OverviewLocatorRpcStatus.NotFound
                or (byte)OverviewLocatorRpcStatus.ShardNotReadable;

        private static void ValidateMessageId(byte[] messageId)
        {
            if (!ContractRules.IsAcceptableMessageId(messageId))
            {
                throw new InvalidOperationException("OverviewDB locator RPC Message-ID is invalid.");
            }
        }

        private static void ValidateLookupMemberships(byte status, OverviewLocatorLookupMembership[] memberships)
        {
            if (memberships.Length > MaxLookupMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC lookup membership count is invalid.");
            }

            if (status == (byte)OverviewLocatorRpcStatus.Found)
            {
                if (memberships.Length == 0)
                {
                    throw new InvalidOperationException("OverviewDB locator RPC Found response has no memberships.");
                }
            }
            else if (memberships.Length != 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC non-Found response must not carry memberships.");
            }

            if (status != (byte)OverviewLocatorRpcStatus.Found)
            {
                return;
            }

            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                if (!ContractRules.IsCanonicalNewsgroup(membership.Newsgroup)
                    || membership.PartitionId == 0
                    || membership.ArticleNumber == 0)
                {
                    throw new InvalidOperationException("OverviewDB locator RPC lookup membership is invalid.");
                }
            }
        }

        private static void ValidateExportMemberships(byte status, OverviewLocatorExportMembership[] memberships)
        {
            if (memberships.Length > MaxExportMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC export membership count is invalid.");
            }

            if (status is not ((byte)OverviewLocatorRpcStatus.ExportComplete or (byte)OverviewLocatorRpcStatus.ExportContinue)
                && memberships.Length != 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC non-success export response must not carry memberships.");
            }

            if (status == (byte)OverviewLocatorRpcStatus.ExportContinue && memberships.Length == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC continuation export response has no memberships.");
            }

            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                if (!ContractRules.IsCanonicalNewsgroup(membership.Newsgroup)
                    || !ContractRules.IsAcceptableMessageId(membership.MessageId)
                    || membership.ArticleNumber == 0)
                {
                    throw new InvalidOperationException("OverviewDB locator RPC export membership is invalid.");
                }
            }
        }

        private static void ValidateIdentity(byte[] messageId, byte[] newsgroup, ulong partitionId, ulong articleNumber)
        {
            if (LocatorRecordCodec.Validate(messageId, newsgroup, partitionId, articleNumber) != ContractError.None)
            {
                throw new InvalidOperationException("OverviewDB locator RPC identity is invalid.");
            }
        }

        private static byte[] EncodeFailureReason(string? reason)
        {
            if (string.IsNullOrEmpty(reason))
            {
                return [];
            }

            var bytes = Encoding.UTF8.GetBytes(reason);
            if (bytes.Length <= MaxFailureReasonBytes)
            {
                return bytes;
            }

            return bytes.AsSpan(0, MaxFailureReasonBytes).ToArray();
        }

        private static string DecodeFailureReason(byte[] bytes) =>
            bytes.Length == 0 ? string.Empty : Encoding.UTF8.GetString(bytes);

        private static async Task ReadExactAsync(Stream stream, byte[] buffer, CancellationToken cancellationToken)
        {
            var offset = 0;
            while (offset < buffer.Length)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(offset, buffer.Length - offset), cancellationToken)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    throw new IOException("OverviewDB locator RPC connection closed before the frame completed.");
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

            public byte[] ReadBytes(int maxLength)
            {
                var length = ReadUInt32();
                if (length > (uint)maxLength || length > MaxFrameBytes)
                {
                    throw new InvalidOperationException("OverviewDB locator RPC field length is invalid.");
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
                    throw new InvalidOperationException("OverviewDB locator RPC frame has trailing bytes.");
                }
            }

            private void Ensure(int count)
            {
                if (count < 0 || _offset + count > _payload.Length)
                {
                    throw new InvalidOperationException("OverviewDB locator RPC frame is truncated.");
                }
            }
        }
    }

    /// <summary>Decoded UpsertConfirm request. Caller generation is advisory only.</summary>
    internal sealed class OverviewLocatorRpcRequest
    {
        /// <summary>Operation code.</summary>
        public byte Operation { get; init; }

        /// <summary>Target shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Advisory owner observed by the sender. The receiver does not treat this as authority.</summary>
        public int ServerId { get; init; }

        /// <summary>Advisory generation observed by the sender. The receiver does not treat this as authority.</summary>
        public ulong Generation { get; init; }

        /// <summary>Bucket identity claimed by the sender. The receiver recomputes it from the Message-ID.</summary>
        public ushort BucketId { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        public byte[] MessageId { get; init; } = [];

        /// <summary>Canonical newsgroup octets.</summary>
        public byte[] Newsgroup { get; init; } = [];

        /// <summary>Frozen partition identity.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Frozen article number.</summary>
        public ulong ArticleNumber { get; init; }
    }

    /// <summary>Decoded UpsertConfirm response. Durable success is never inferred from transport completion.</summary>
    internal sealed class OverviewLocatorRpcResponse
    {
        /// <summary>Classified outcome.</summary>
        public required byte Status { get; init; }

        /// <summary>Shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Live generation observed by the receiver.</summary>
        public ulong Generation { get; init; }

        /// <summary>Frozen partition identity.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Frozen article number.</summary>
        public ulong ArticleNumber { get; init; }

        /// <summary>Diagnostic reason. Empty on success.</summary>
        public string? FailureReason { get; init; }
    }

    /// <summary>Decoded LookupMessageId request. Caller generation is advisory only.</summary>
    internal sealed class OverviewLocatorLookupRequest
    {
        /// <summary>Operation code.</summary>
        public byte Operation { get; init; }

        /// <summary>Target shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Advisory owner observed by the sender. The receiver does not treat this as authority.</summary>
        public int ServerId { get; init; }

        /// <summary>Advisory generation observed by the sender. The receiver does not treat this as authority.</summary>
        public ulong Generation { get; init; }

        /// <summary>Bucket identity claimed by the sender. The receiver recomputes it from the Message-ID.</summary>
        public ushort BucketId { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        public byte[] MessageId { get; init; } = [];
    }

    /// <summary>One membership reference returned by LookupMessageId.</summary>
    internal sealed class OverviewLocatorLookupMembership
    {
        /// <summary>Canonical newsgroup octets.</summary>
        public byte[] Newsgroup { get; init; } = [];

        /// <summary>Stable partition identity.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Unsigned 64-bit article number.</summary>
        public ulong ArticleNumber { get; init; }
    }

    /// <summary>Decoded LookupMessageId response. Absence is never inferred from transport completion.</summary>
    internal sealed class OverviewLocatorLookupResponse
    {
        /// <summary>Classified outcome.</summary>
        public required byte Status { get; init; }

        /// <summary>Shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Live generation observed by the receiver.</summary>
        public ulong Generation { get; init; }

        /// <summary>Exact Message-ID octets echoed from the request or recovered store.</summary>
        public byte[] MessageId { get; init; } = [];

        /// <summary>Matching memberships. Empty unless <see cref="Status"/> is Found.</summary>
        public OverviewLocatorLookupMembership[] Memberships { get; init; } = [];

        /// <summary>Diagnostic reason. Empty on Found or NotFound.</summary>
        public string? FailureReason { get; init; }
    }

    /// <summary>Decoded ExportMemberships request. Caller generation is advisory only.</summary>
    internal sealed class OverviewLocatorExportRequest
    {
        /// <summary>Operation code.</summary>
        public byte Operation { get; init; }

        /// <summary>Partition whose recovered memberships are requested.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Advisory owner observed by the sender. The receiver does not treat this as authority.</summary>
        public int ServerId { get; init; }

        /// <summary>Advisory generation observed by the sender. The receiver does not treat this as authority.</summary>
        public ulong Generation { get; init; }

        /// <summary>Zero-based index of the next membership to return.</summary>
        public uint ContinuationIndex { get; init; }
    }

    /// <summary>One membership returned by ExportMemberships.</summary>
    internal sealed class OverviewLocatorExportMembership
    {
        /// <summary>Canonical newsgroup octets.</summary>
        public byte[] Newsgroup { get; init; } = [];

        /// <summary>Exact Message-ID octets.</summary>
        public byte[] MessageId { get; init; } = [];

        /// <summary>Unsigned 64-bit article number.</summary>
        public ulong ArticleNumber { get; init; }
    }

    /// <summary>Decoded ExportMemberships response. An empty page is complete only with ExportComplete.</summary>
    internal sealed class OverviewLocatorExportResponse
    {
        /// <summary>Classified outcome.</summary>
        public required byte Status { get; init; }

        /// <summary>Partition identity.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Live generation observed by the receiver.</summary>
        public ulong Generation { get; init; }

        /// <summary>Partition log watermark observed while exporting.</summary>
        public ulong LastCommittedLogSeq { get; init; }

        /// <summary>Continuation index for the next request. Equal to the consumed count when complete.</summary>
        public uint NextContinuationIndex { get; init; }

        /// <summary>Memberships in this page.</summary>
        public OverviewLocatorExportMembership[] Memberships { get; init; } = [];

        /// <summary>Diagnostic reason. Empty on success.</summary>
        public string? FailureReason { get; init; }
    }
}
