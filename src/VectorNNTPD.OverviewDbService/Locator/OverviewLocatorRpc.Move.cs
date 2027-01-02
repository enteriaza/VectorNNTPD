using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>OVDL movement frames used to copy and activate one locator shard.</summary>
    internal static partial class OverviewLocatorRpc
    {
        /// <summary>Encodes an ExportShard or destination-control movement request.</summary>
        /// <param name="request">Request fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeMoveRequest(OverviewLocatorMoveRpcRequest request)
        {
            ArgumentNullException.ThrowIfNull(request);
            if (request.Operation is < OperationExportShard or > OperationMoveActivate)
            {
                throw new InvalidOperationException("OverviewDB locator RPC operation is invalid.");
            }

            if (request.ShardId == 0 || request.MovementId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement identity is invalid.");
            }

            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(request.Operation);
            writer.WriteUInt64(request.MovementId);
            writer.WriteUInt64(request.ShardId);
            writer.WriteInt32(request.ServerId);
            writer.WriteUInt64(request.Generation);
            writer.WriteUInt32(request.ContinuationIndex);
            var memberships = request.Memberships ?? [];
            if (memberships.Length > MaxExportMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement page is too large.");
            }

            writer.WriteUInt16((ushort)memberships.Length);
            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                writer.WriteBytes(membership.Newsgroup);
                writer.WriteBytes(membership.MessageId);
                writer.WriteUInt64(membership.PartitionId);
                writer.WriteUInt64(membership.ArticleNumber);
            }

            var encoded = writer.ToArray();
            if (encoded.Length > MaxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement frame is too large.");
            }

            return encoded;
        }

        /// <summary>Decodes an ExportShard or destination-control movement request.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded request.</returns>
        public static OverviewLocatorMoveRpcRequest DecodeMoveRequest(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC request header is invalid.");
            }

            var operation = reader.ReadByte();
            if (operation is < OperationExportShard or > OperationMoveActivate)
            {
                throw new InvalidOperationException("OverviewDB locator RPC operation is invalid.");
            }

            var request = new OverviewLocatorMoveRpcRequest
            {
                Operation = operation,
                MovementId = reader.ReadUInt64(),
                ShardId = reader.ReadUInt64(),
                ServerId = reader.ReadInt32(),
                Generation = reader.ReadUInt64(),
                ContinuationIndex = reader.ReadUInt32(),
            };
            var count = reader.ReadUInt16();
            if (count > MaxExportMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement page is too large.");
            }

            var memberships = new OverviewLocatorMoveMembership[count];
            for (var i = 0; i < count; i++)
            {
                memberships[i] = new OverviewLocatorMoveMembership
                {
                    Newsgroup = reader.ReadBytes(OverviewDbLimits.MaxNewsgroupNameLength),
                    MessageId = reader.ReadBytes(OverviewDbLimits.MaxMessageIdLength),
                    PartitionId = reader.ReadUInt64(),
                    ArticleNumber = reader.ReadUInt64(),
                };
            }

            request.Memberships = memberships;
            reader.ThrowIfRemaining();
            if (request.ShardId == 0 || request.MovementId == 0)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement identity is invalid.");
            }

            return request;
        }

        /// <summary>Encodes a classified movement response.</summary>
        /// <param name="response">Response fields.</param>
        /// <returns>The encoded frame body.</returns>
        public static byte[] EncodeMoveResponse(OverviewLocatorMoveRpcResponse response)
        {
            ArgumentNullException.ThrowIfNull(response);
            if (!IsDefinedMoveStatus(response.Status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement status is invalid.");
            }

            var memberships = response.Memberships ?? [];
            var writer = new BufferWriter();
            writer.WriteUInt32(Magic);
            writer.WriteUInt16(Version);
            writer.WriteByte(response.Status);
            writer.WriteUInt64(response.MovementId);
            writer.WriteUInt64(response.ShardId);
            writer.WriteUInt64(response.Generation);
            writer.WriteUInt64(response.LastCommittedLogSeq);
            writer.WriteUInt32(response.NextContinuationIndex);
            writer.WriteInt32(response.RecordCount);
            writer.WriteBytes(response.Fingerprint ?? []);
            writer.WriteUInt16((ushort)memberships.Length);
            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                writer.WriteBytes(membership.Newsgroup);
                writer.WriteBytes(membership.MessageId);
                writer.WriteUInt64(membership.PartitionId);
                writer.WriteUInt64(membership.ArticleNumber);
            }

            writer.WriteBytes(EncodeFailureReason(response.FailureReason));
            var encoded = writer.ToArray();
            if (encoded.Length > MaxFrameBytes)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement frame is too large.");
            }

            return encoded;
        }

        /// <summary>Decodes a movement response. Unknown statuses and trailing bytes fail closed.</summary>
        /// <param name="payload">Frame body.</param>
        /// <returns>The decoded response.</returns>
        public static OverviewLocatorMoveRpcResponse DecodeMoveResponse(byte[] payload)
        {
            ArgumentNullException.ThrowIfNull(payload);
            var reader = new BufferReader(payload);
            if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            {
                throw new InvalidOperationException("OverviewDB locator RPC response header is invalid.");
            }

            var status = reader.ReadByte();
            if (!IsDefinedMoveStatus(status))
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement status is invalid.");
            }

            var response = new OverviewLocatorMoveRpcResponse
            {
                Status = status,
                MovementId = reader.ReadUInt64(),
                ShardId = reader.ReadUInt64(),
                Generation = reader.ReadUInt64(),
                LastCommittedLogSeq = reader.ReadUInt64(),
                NextContinuationIndex = reader.ReadUInt32(),
                RecordCount = reader.ReadInt32(),
                Fingerprint = reader.ReadBytes(64),
            };
            var count = reader.ReadUInt16();
            if (count > MaxExportMemberships)
            {
                throw new InvalidOperationException("OverviewDB locator RPC movement page is too large.");
            }

            var memberships = new OverviewLocatorMoveMembership[count];
            for (var i = 0; i < count; i++)
            {
                memberships[i] = new OverviewLocatorMoveMembership
                {
                    Newsgroup = reader.ReadBytes(OverviewDbLimits.MaxNewsgroupNameLength),
                    MessageId = reader.ReadBytes(OverviewDbLimits.MaxMessageIdLength),
                    PartitionId = reader.ReadUInt64(),
                    ArticleNumber = reader.ReadUInt64(),
                };
            }

            response.Memberships = memberships;
            response.FailureReason = DecodeFailureReason(reader.ReadBytes(MaxFailureReasonBytes));
            reader.ThrowIfRemaining();
            return response;
        }

        /// <summary>Returns whether <paramref name="status"/> is a defined movement outcome.</summary>
        /// <param name="status">Status byte.</param>
        /// <returns><see langword="true"/> when the status is recognised.</returns>
        public static bool IsDefinedMoveStatus(byte status) =>
            status is (byte)OverviewLocatorRpcStatus.Durable
                or (byte)OverviewLocatorRpcStatus.AlreadyPresent
                or (byte)OverviewLocatorRpcStatus.CatalogueUnavailable
                or (byte)OverviewLocatorRpcStatus.ShardUnavailable
                or (byte)OverviewLocatorRpcStatus.OwnershipMismatch
                or (byte)OverviewLocatorRpcStatus.GenerationMismatch
                or (byte)OverviewLocatorRpcStatus.InvalidRequest
                or (byte)OverviewLocatorRpcStatus.Conflict
                or (byte)OverviewLocatorRpcStatus.Indeterminate
                or (byte)OverviewLocatorRpcStatus.ShardNotWritable
                or (byte)OverviewLocatorRpcStatus.ShardNotReadable
                or (byte)OverviewLocatorRpcStatus.ExportComplete
                or (byte)OverviewLocatorRpcStatus.ExportContinue
                or (byte)OverviewLocatorRpcStatus.MoveCompleted;
    }

    /// <summary>Decoded ExportShard or destination-control request. Caller generation is advisory only.</summary>
    internal sealed class OverviewLocatorMoveRpcRequest
    {
        /// <summary>Operation code.</summary>
        public byte Operation { get; init; }

        /// <summary>Durable movement identity.</summary>
        public ulong MovementId { get; init; }

        /// <summary>Physical shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Advisory owner observed by the sender.</summary>
        public int ServerId { get; init; }

        /// <summary>Advisory generation observed by the sender.</summary>
        public ulong Generation { get; init; }

        /// <summary>Zero-based index of the next membership to return or apply.</summary>
        public uint ContinuationIndex { get; init; }

        /// <summary>Memberships in a MoveApply page.</summary>
        public OverviewLocatorMoveMembership[] Memberships { get; set; } = [];
    }

    /// <summary>One locator membership reference copied during movement.</summary>
    internal sealed class OverviewLocatorMoveMembership
    {
        /// <summary>Canonical newsgroup octets.</summary>
        public byte[] Newsgroup { get; init; } = [];

        /// <summary>Exact Message-ID octets.</summary>
        public byte[] MessageId { get; init; } = [];

        /// <summary>Stable partition identity.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Unsigned 64-bit article number.</summary>
        public ulong ArticleNumber { get; init; }
    }

    /// <summary>Decoded movement response. Transport completion is never durable success.</summary>
    internal sealed class OverviewLocatorMoveRpcResponse
    {
        /// <summary>Classified outcome.</summary>
        public required byte Status { get; init; }

        /// <summary>Durable movement identity.</summary>
        public ulong MovementId { get; init; }

        /// <summary>Physical shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Live generation observed by the receiver.</summary>
        public ulong Generation { get; init; }

        /// <summary>Locator log watermark observed while exporting or verifying.</summary>
        public ulong LastCommittedLogSeq { get; init; }

        /// <summary>Continuation index for the next export request.</summary>
        public uint NextContinuationIndex { get; init; }

        /// <summary>Verified membership count.</summary>
        public int RecordCount { get; init; }

        /// <summary>SHA-256 fingerprint of sorted identity and assignment octets.</summary>
        public byte[] Fingerprint { get; init; } = [];

        /// <summary>Memberships in an ExportShard page.</summary>
        public OverviewLocatorMoveMembership[] Memberships { get; set; } = [];

        /// <summary>Diagnostic reason. Empty on success.</summary>
        public string? FailureReason { get; set; }
    }
}
