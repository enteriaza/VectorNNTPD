using System.Buffers.Binary;

namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>Compact binary NumberingService heartbeat payload stored in Redis.</summary>
    /// <remarks>
    /// The Redis key is <c>nntpd:numbering:hb</c>. Publication interval is 1,000 ms and Redis native TTL is 2 seconds.
    /// Those timing values are codec constants. The payload is a 42-byte NMHB v1 frame in little-endian:
    /// magic, version, 16-byte instance id, owner generation, readiness, accepting flag, Unix milliseconds, and TTL seconds.
    /// </remarks>
    internal static class NumberingHeartbeatCodec
    {
        /// <summary>Heartbeat key used by NumberingService.</summary>
        /// <value>UTF-8 bytes of <c>nntpd:numbering:hb</c>.</value>
        internal static ReadOnlyMemory<byte> Key { get; } = "nntpd:numbering:hb"u8.ToArray();

        /// <summary>Settled publication interval.</summary>
        /// <value>1,000 milliseconds. The heartbeat loop waits this interval after each publication attempt.</value>
        internal static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(1000);

        /// <summary>Settled Redis native TTL.</summary>
        /// <value>2 seconds. Redis key expiry is exactly this duration.</value>
        internal static readonly TimeSpan Ttl = TimeSpan.FromSeconds(2);

        /// <summary>NMHB magic.</summary>
        private static ReadOnlySpan<byte> Magic => "NMHB"u8;

        /// <summary>Encodes one heartbeat value.</summary>
        /// <param name="instanceId">Current process identity.</param>
        /// <param name="ownerGeneration">Current owner-generation fencing token.</param>
        /// <param name="readiness">Producer-visible readiness stored as a single byte.</param>
        /// <param name="acceptingBatches"><see langword="true"/> only when the publisher treats the process as accepting work.</param>
        /// <param name="heartbeatUnixMs">Publication time in UTC Unix milliseconds.</param>
        /// <returns>A 42-byte NMHB v1 payload whose TTL field is 2.</returns>
        internal static byte[] Encode(
            Guid instanceId,
            ulong ownerGeneration,
            NumberingHeartbeatReadiness readiness,
            bool acceptingBatches,
            long heartbeatUnixMs)
        {
            var payload = new byte[4 + 2 + 16 + 8 + 1 + 1 + 8 + 2];
            Magic.CopyTo(payload);
            BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(4), 1);
            instanceId.TryWriteBytes(payload.AsSpan(6, 16));
            BinaryPrimitives.WriteUInt64LittleEndian(payload.AsSpan(22), ownerGeneration);
            payload[30] = (byte)readiness;
            payload[31] = acceptingBatches ? (byte)1 : (byte)0;
            BinaryPrimitives.WriteInt64LittleEndian(payload.AsSpan(32), heartbeatUnixMs);
            BinaryPrimitives.WriteUInt16LittleEndian(payload.AsSpan(40), 2);
            return payload;
        }

        /// <summary>Decodes a heartbeat value. Returns false when the payload is malformed.</summary>
        /// <param name="payload">Candidate heartbeat bytes.</param>
        /// <param name="heartbeat">Decoded heartbeat, or default when decoding fails.</param>
        /// <returns>
        /// <see langword="true"/> when the payload is exactly 42 bytes, magic is NMHB, version is 1, and TTL seconds is 2.
        /// </returns>
        internal static bool TryDecode(ReadOnlySpan<byte> payload, out NumberingHeartbeat heartbeat)
        {
            heartbeat = default;
            if (payload.Length != 42 || !payload[..4].SequenceEqual(Magic))
            {
                return false;
            }

            if (BinaryPrimitives.ReadUInt16LittleEndian(payload[4..]) != 1)
            {
                return false;
            }

            heartbeat = new NumberingHeartbeat(
                new Guid(payload.Slice(6, 16)),
                BinaryPrimitives.ReadUInt64LittleEndian(payload[22..]),
                (NumberingHeartbeatReadiness)payload[30],
                payload[31] == 1,
                BinaryPrimitives.ReadInt64LittleEndian(payload[32..]),
                BinaryPrimitives.ReadUInt16LittleEndian(payload[40..]));
            return heartbeat.TtlSeconds == 2;
        }
    }

    /// <summary>Producer-visible NumberingService readiness stored in the heartbeat.</summary>
    internal enum NumberingHeartbeatReadiness : byte
    {
        /// <summary>
        /// Log-only sentinel used before the first heartbeat readiness is published.
        /// Not written into Redis heartbeat payloads.
        /// </summary>
        None = 0,

        /// <summary>Process is starting and not yet ready to allocate.</summary>
        Starting = 1,

        /// <summary>Ownership, recovery, RabbitMQ, and allocation readiness are established.</summary>
        Healthy = 2,

        /// <summary>Service is running but not accepting new work.</summary>
        Degraded = 3,

        /// <summary>Service cannot be treated as available.</summary>
        Unavailable = 4,

        /// <summary>Graceful shutdown is in progress.</summary>
        Stopping = 5,
    }

    /// <summary>Decoded NumberingService heartbeat.</summary>
    /// <param name="InstanceId">Current process identity.</param>
    /// <param name="OwnerGeneration">Current owner-generation fencing token.</param>
    /// <param name="Readiness">Producer-visible readiness.</param>
    /// <param name="AcceptingBatches"><see langword="true"/> when the encoded accepting flag is 1.</param>
    /// <param name="HeartbeatUnixMs">Publication time in UTC Unix milliseconds.</param>
    /// <param name="TtlSeconds">Redis expiry stored in the payload. Decode succeeds only when this value is 2.</param>
    internal readonly record struct NumberingHeartbeat(
        Guid InstanceId,
        ulong OwnerGeneration,
        NumberingHeartbeatReadiness Readiness,
        bool AcceptingBatches,
        long HeartbeatUnixMs,
        ushort TtlSeconds);
}
