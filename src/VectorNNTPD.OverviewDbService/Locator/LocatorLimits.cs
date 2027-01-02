namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Version 1 locator format sizes. These values are frozen for this locator generation.
    /// </summary>
    public static class LocatorLimits
    {
        /// <summary>Supported locator record, segment, and sidecar format version.</summary>
        public const ushort FormatVersion = 1;

        /// <summary>Record kind for one D6 membership reference.</summary>
        public const byte MembershipReferenceKind = 1;

        /// <summary>Reserved D9 replacement kind. Stage 2 fails closed if a complete frame uses it.</summary>
        public const byte MembershipReferenceReplacedKind = 2;

        /// <summary>Virtual bucket count. Equal to 2^16.</summary>
        public const int VirtualBucketCount = 65_536;

        /// <summary>Locator segment header length, matching the partition log header size.</summary>
        public const int SegmentHeaderBytes = 64;

        /// <summary>Frame prefix length: payload length and CRC-32C.</summary>
        public const int FramePrefixBytes = 8;

        /// <summary>Minimum membership-reference payload length.</summary>
        public const int MinPayloadBytes = 29;

        /// <summary>Maximum membership-reference payload length.</summary>
        public const int MaxPayloadBytes = 529;

        /// <summary>Sidecar encoded length for version 1.</summary>
        public const int SidecarBytes = 26;

        /// <summary>Maximum memberships returned by one group-less Message-ID lookup.</summary>
        public const int MaxLookupMemberships = 256;
    }
}
