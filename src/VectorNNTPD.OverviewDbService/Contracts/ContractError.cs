namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Deterministic rejection reason for a contract encode or decode.
    /// </summary>
    public enum ContractError
    {
        /// <summary>The operation succeeded.</summary>
        None = 0,

        /// <summary>The input ended before a required field.</summary>
        Truncated,

        /// <summary>Bytes remain after a complete structure.</summary>
        TrailingBytes,

        /// <summary>The magic value is not the expected format name.</summary>
        InvalidMagic,

        /// <summary>The version is not version 1.</summary>
        UnsupportedVersion,

        /// <summary>A length is zero, overflows, or does not match the payload.</summary>
        InvalidLength,

        /// <summary>A field value, enum, flag, or reserved byte is invalid.</summary>
        InvalidField,

        /// <summary>A stored CRC-32C does not match the covered bytes.</summary>
        ChecksumMismatch,

        /// <summary>The destination span is shorter than the encoded structure.</summary>
        DestinationTooSmall,
    }
}
