namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Version 1 sizes and Phase 1 parser ceilings from <c>OVERVIEWDB-BINARY-FORMATS.md</c>.
    /// </summary>
    public static class OverviewDbLimits
    {
        /// <summary>Supported log, serving, and manifest format version.</summary>
        public const ushort FormatVersion = 1;

        /// <summary>Identity page format version that stores unsigned 64-bit article numbers.</summary>
        public const ushort IdentityFormatVersion = 2;

        /// <summary>Ingestion batch contract version whose CRC covers record bytes only.</summary>
        public const ushort BatchContractVersion1 = 1;

        /// <summary>Ingestion batch contract version that also protects the header.</summary>
        public const ushort BatchContractVersion2 = 2;

        /// <summary>Version 1 ingestion batch header length.</summary>
        public const int BatchHeaderBytes = 28;

        /// <summary>Version 2 ingestion batch header length.</summary>
        public const int BatchHeaderV2Bytes = 32;

        /// <summary>Maximum records in one batch, the <c>u16</c> encoding maximum.</summary>
        public const int MaxBatchRecords = 65535;

        /// <summary>Maximum ingestion record body length.</summary>
        public const int MaxRecordBodyBytes = 1_048_576;

        /// <summary>Minimum ingestion record body length.</summary>
        public const int MinRecordBodyBytes = 40;

        /// <summary>Maximum concatenated record bytes in one batch.</summary>
        public const int MaxBatchPayloadBytes = 16_777_216;

        /// <summary>Maximum newsgroup names in one ingestion record.</summary>
        public const int MaxNewsgroupCount = 256;

        /// <summary>Maximum newsgroup name length.</summary>
        public const int MaxNewsgroupNameLength = 256;

        /// <summary>Minimum accepted Message-ID length, including brackets.</summary>
        public const int MinMessageIdLength = 5;

        /// <summary>Maximum Message-ID length, including brackets.</summary>
        public const int MaxMessageIdLength = 250;

        /// <summary>Maximum historical raw Date length.</summary>
        public const int MaxDateRawLength = 998;

        /// <summary>Canonical overview Date length.</summary>
        public const int CanonicalDateLength = 31;

        /// <summary>Log segment header length.</summary>
        public const int LogHeaderBytes = 64;

        /// <summary>Log frame prefix length.</summary>
        public const int LogFramePrefixBytes = 8;

        /// <summary>Minimum log payload length.</summary>
        public const int MinLogPayloadBytes = 42;

        /// <summary>Maximum log payload length.</summary>
        public const int MaxLogPayloadBytes = 1_048_576;

        /// <summary>Identity entry length: fingerprint, group identity, and unsigned 64-bit article number.</summary>
        public const int IdentityEntryBytes = 20;

        /// <summary>Identity page length.</summary>
        public const int IdentityPageBytes = 4096;

        /// <summary>Identity page header length.</summary>
        public const int IdentityHeaderBytes = 16;

        /// <summary>Identity entries stored in one page.</summary>
        public const int IdentityEntriesPerPage = 204;

        /// <summary>Sparse index entry length.</summary>
        public const int SparseEntryBytes = 32;

        /// <summary>Identity fence entry length.</summary>
        public const int FenceEntryBytes = 24;

        /// <summary>Group directory entry length.</summary>
        public const int GroupEntryBytes = 32;

        /// <summary>Serving block header length.</summary>
        public const int ServingBlockHeaderBytes = 36;

        /// <summary>Maximum serving compressed or uncompressed payload.</summary>
        public const int MaxServingPayloadBytes = 1_048_576;

        /// <summary>Manifest header length.</summary>
        public const int ManifestHeaderBytes = 32;

        /// <summary>Maximum manifest file entries.</summary>
        public const int MaxManifestFiles = 1_000_000;

        /// <summary>Maximum manifest path length.</summary>
        public const int MaxManifestPathLength = 1024;

        /// <summary>Largest article number in the accepted unsigned 64-bit representation.</summary>
        public const ulong MaxArticleNumber = ulong.MaxValue;

        /// <summary>Article-number index entry length: group identity, article number, and log sequence.</summary>
        public const int ArticleIndexEntryBytes = 20;

        /// <summary>CRC-32C of ASCII <c>123456789</c>.</summary>
        public const uint Crc32CCheckValue = 0xE3069283;
    }
}
