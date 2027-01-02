namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>Fixed numbering-frame and identity limits from the approved architecture and catalogue policy.</summary>
    internal static class NumberingLimits
    {
        /// <summary>CRC-32C trailer length.</summary>
        internal const int CrcLength = 4;

        /// <summary>Common batch header length through batch sequence.</summary>
        internal const int BatchHeaderLength = 20;

        /// <summary>Maximum membership-token length in UTF-8 octets.</summary>
        internal const int MaxGroupOctets = 255;

        /// <summary>Minimum membership-token length.</summary>
        internal const int MinGroupOctets = 1;

        /// <summary>Maximum Message-ID length including brackets.</summary>
        internal const int MaxMessageIdOctets = 250;

        /// <summary>Minimum Message-ID length including brackets.</summary>
        internal const int MinMessageIdOctets = 5;

        /// <summary>Digest length.</summary>
        internal const int HashLength = 32;

        /// <summary>Identity key length: GroupHash || MessageIdHash.</summary>
        internal const int IdentityLength = 64;

        /// <summary>Unsigned 64-bit little-endian BLOB length.</summary>
        internal const int UInt64BlobLength = 8;

        /// <summary>Batch frame version. NMIB, NMRB, NMOB, and NMCB all use version 2.</summary>
        internal const ushort FrameVersion = 2;

        /// <summary>NMSR snapshot-request frame version. Snapshot requests use version 1.</summary>
        internal const ushort SnapshotRequestVersion = 1;

        /// <summary>Producer reply-key maximum length.</summary>
        internal const int MaxReplyKeyOctets = 255;

        /// <summary>Xref hostname octets. Numbering memberships use this stable hostname.</summary>
        internal static ReadOnlySpan<byte> XrefHostname => "number.vectornntp.net"u8;
    }
}
