namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>Snapshot request kinds consumed from <c>overviewdb.numbering.snapshot</c>.</summary>
    internal enum NmsrRequestKind : byte
    {
        /// <summary>Request a <c>GroupSnapshot</c> callback.</summary>
        GroupSnapshot = 1,

        /// <summary>Request a <c>CurrentState</c> callback for one article number.</summary>
        CurrentState = 2,
    }

    /// <summary>Decoded snapshot request.</summary>
    internal sealed class NmsrFrame
    {
        /// <summary>Group snapshot or current-state request.</summary>
        internal required NmsrRequestKind Kind { get; init; }

        /// <summary>Article number for CurrentState. GroupSnapshot commonly carries 0; decode does not require that.</summary>
        internal required ulong ArticleNumber { get; init; }

        /// <summary>32-byte BLAKE3 group identity.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>Exact newsgroup octets. Length is 1 through 255.</summary>
        internal required byte[] GroupOctets { get; init; }
    }

    /// <summary>NMSR encode and decode.</summary>
    /// <remarks>
    /// NMSR is not a v2 batch. Layout is little-endian: magic <c>NMSR</c>, version
    /// <see cref="NumberingLimits.SnapshotRequestVersion"/> (1), kind u8, flags u8 = 0,
    /// article number u64, group hash 32, group length u16, group octets, CRC-32C.
    /// CurrentState requires a non-zero article number.
    /// </remarks>
    internal static class NmsrCodec
    {
        /// <summary>Magic octets <c>NMSR</c>.</summary>
        internal static ReadOnlySpan<byte> Magic => "NMSR"u8;

        /// <summary>Fixed prefix through newsgroup length.</summary>
        internal const int PrefixLength = 50;

        /// <summary>Encodes a snapshot request.</summary>
        /// <param name="kind">Group snapshot or current-state request.</param>
        /// <param name="articleNumber">Article number. CurrentState callers pass a non-zero value; encode does not enforce that.</param>
        /// <param name="groupHash">Exactly 32-byte group hash.</param>
        /// <param name="groupOctets">Newsgroup octets whose length is 1 through 255.</param>
        /// <returns>A complete NMSR body including the CRC-32C trailer.</returns>
        /// <exception cref="ArgumentException">Thrown when <paramref name="groupHash"/> is not 32 bytes.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="groupOctets"/> length is outside 1–255.</exception>
        internal static byte[] Encode(NmsrRequestKind kind, ulong articleNumber, ReadOnlySpan<byte> groupHash, ReadOnlySpan<byte> groupOctets)
        {
            if (groupHash.Length != NumberingLimits.HashLength)
            {
                throw new ArgumentException("Group hash must be 32 bytes.", nameof(groupHash));
            }

            if (groupOctets.Length is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets)
            {
                throw new ArgumentOutOfRangeException(nameof(groupOctets));
            }

            var frame = new byte[PrefixLength + groupOctets.Length + NumberingLimits.CrcLength];
            Magic.CopyTo(frame);
            NumberingBinary.WriteUInt16(frame.AsSpan(4), NumberingLimits.SnapshotRequestVersion);
            frame[6] = (byte)kind;
            frame[7] = 0;
            NumberingBinary.WriteUInt64(frame.AsSpan(8), articleNumber);
            groupHash.CopyTo(frame.AsSpan(16));
            NumberingBinary.WriteUInt16(frame.AsSpan(48), (ushort)groupOctets.Length);
            groupOctets.CopyTo(frame.AsSpan(PrefixLength));
            NumberingCrc.WriteTrailer(frame);
            return frame;
        }

        /// <summary>Decodes a snapshot request.</summary>
        /// <param name="body">Complete AMQP body.</param>
        /// <param name="maxBodyBytes">Caller-configured maximum body length.</param>
        /// <param name="frame">Decoded request on success; otherwise <see langword="null"/>.</param>
        /// <param name="error">Empty on success; otherwise a stable rejection reason.</param>
        /// <returns><see langword="true"/> when magic, version 1, flags, kind, length, CRC, and CurrentState article number are valid.</returns>
        internal static bool TryDecode(ReadOnlyMemory<byte> body, int maxBodyBytes, out NmsrFrame? frame, out string error)
        {
            frame = null;
            error = string.Empty;
            if (body.Length > maxBodyBytes || body.Length < PrefixLength + NumberingLimits.MinGroupOctets + NumberingLimits.CrcLength)
            {
                error = "NMSR body length is invalid.";
                return false;
            }

            var span = body.Span;
            if (!span[..4].SequenceEqual(Magic)
                || NumberingBinary.ReadUInt16(span[4..]) != NumberingLimits.SnapshotRequestVersion
                || span[7] != 0)
            {
                error = "NMSR magic, version, or flags are invalid.";
                return false;
            }

            var kind = (NmsrRequestKind)span[6];
            if (kind is not NmsrRequestKind.GroupSnapshot and not NmsrRequestKind.CurrentState)
            {
                error = "NMSR request kind is invalid.";
                return false;
            }

            var groupLength = NumberingBinary.ReadUInt16(span[48..]);
            if (groupLength is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets
                || span.Length != PrefixLength + groupLength + NumberingLimits.CrcLength
                || !NumberingCrc.TrailerMatches(span))
            {
                error = "NMSR length or CRC-32C is invalid.";
                return false;
            }

            var articleNumber = NumberingBinary.ReadUInt64(span[8..]);
            if (kind == NmsrRequestKind.CurrentState && articleNumber == 0)
            {
                error = "NMSR CurrentState requires a non-zero article number.";
                return false;
            }

            frame = new NmsrFrame
            {
                Kind = kind,
                ArticleNumber = articleNumber,
                GroupHash = span.Slice(16, NumberingLimits.HashLength).ToArray(),
                GroupOctets = span.Slice(PrefixLength, groupLength).ToArray(),
            };
            return true;
        }
    }
}
