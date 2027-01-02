namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>Manifest file kinds proposed for version 1.</summary>
    public enum ManifestFileKind : ushort
    {
        /// <summary>Ingestion log segment.</summary>
        Log = 1,

        /// <summary>Identity index.</summary>
        Identity = 2,

        /// <summary>Sparse serving index.</summary>
        Sparse = 3,

        /// <summary>Serving segment.</summary>
        Serving = 4,

        /// <summary>Bloom filter. The Bloom byte layout remains unresolved.</summary>
        Bloom = 5,

        /// <summary>Identity fence directory.</summary>
        Fence = 6,

        /// <summary>Group directory.</summary>
        GroupDirectory = 7,
    }

    /// <summary>One manifest file entry.</summary>
    public sealed class ManifestFile
    {
        /// <summary>File kind.</summary>
        public ManifestFileKind Kind { get; init; }

        /// <summary>Relative path octets.</summary>
        public required byte[] Path { get; init; }

        /// <summary>File length in bytes.</summary>
        public ulong Length { get; init; }

        /// <summary>CRC-32C of the file bytes.</summary>
        public uint Crc32C { get; init; }
    }

    /// <summary>Version 1 generation manifest.</summary>
    public sealed class Manifest
    {
        /// <summary>Ownership partition.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Published generation.</summary>
        public ulong Generation { get; init; }

        /// <summary>Files in this generation.</summary>
        public required ManifestFile[] Files { get; init; }
    }

    /// <summary>
    /// Encodes and decodes version 1 manifests.
    /// </summary>
    public static class ManifestCodec
    {
        private static ReadOnlySpan<byte> Magic => "OVMF"u8;

        /// <summary>Returns the encoded manifest size.</summary>
        /// <param name="manifest">Manifest to measure.</param>
        /// <param name="bytes">Encoded size on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError GetEncodedSize(Manifest manifest, out int bytes)
        {
            bytes = 0;
            var error = Validate(manifest);
            if (error != ContractError.None)
            {
                return error;
            }

            var size = OverviewDbLimits.ManifestHeaderBytes + 4;
            foreach (var file in manifest.Files)
            {
                size += 16 + file.Path.Length;
            }

            bytes = size;
            return ContractError.None;
        }

        /// <summary>Encodes a manifest.</summary>
        /// <param name="manifest">Manifest to encode.</param>
        /// <param name="destination">Destination buffer.</param>
        /// <param name="written">Bytes written on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryEncode(Manifest manifest, Span<byte> destination, out int written)
        {
            written = 0;
            var error = GetEncodedSize(manifest, out var size);
            if (error != ContractError.None)
            {
                return error;
            }

            if (destination.Length < size)
            {
                return ContractError.DestinationTooSmall;
            }

            Magic.CopyTo(destination);
            LittleEndian.WriteUInt16(destination, 4, OverviewDbLimits.FormatVersion);
            LittleEndian.WriteUInt16(destination, 6, 0);
            LittleEndian.WriteUInt64(destination, 8, manifest.PartitionId);
            LittleEndian.WriteUInt64(destination, 16, manifest.Generation);
            LittleEndian.WriteUInt64(destination, 24, (ulong)manifest.Files.Length);
            var offset = OverviewDbLimits.ManifestHeaderBytes;
            foreach (var file in manifest.Files)
            {
                LittleEndian.WriteUInt16(destination, offset, (ushort)file.Kind);
                LittleEndian.WriteUInt16(destination, offset + 2, (ushort)file.Path.Length);
                LittleEndian.WriteUInt64(destination, offset + 4, file.Length);
                LittleEndian.WriteUInt32(destination, offset + 12, file.Crc32C);
                file.Path.CopyTo(destination[(offset + 16)..]);
                offset += 16 + file.Path.Length;
            }

            LittleEndian.WriteUInt32(destination, offset, Crc32C.Compute(destination[..offset]));
            written = size;
            return ContractError.None;
        }

        /// <summary>Decodes one complete manifest.</summary>
        /// <param name="source">Manifest bytes.</param>
        /// <param name="manifest">Decoded manifest on success.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError TryDecode(ReadOnlySpan<byte> source, out Manifest? manifest)
        {
            manifest = null;
            if (source.Length < OverviewDbLimits.ManifestHeaderBytes + 4)
            {
                return ContractError.Truncated;
            }

            if (!source[..4].SequenceEqual(Magic))
            {
                return ContractError.InvalidMagic;
            }

            if (LittleEndian.ReadUInt16(source, 4) != OverviewDbLimits.FormatVersion)
            {
                return ContractError.UnsupportedVersion;
            }

            if (LittleEndian.ReadUInt16(source, 6) != 0)
            {
                return ContractError.InvalidField;
            }

            var fileCount = LittleEndian.ReadUInt64(source, 24);
            if (fileCount > OverviewDbLimits.MaxManifestFiles)
            {
                return ContractError.InvalidLength;
            }

            var files = new ManifestFile[fileCount];
            var offset = OverviewDbLimits.ManifestHeaderBytes;
            for (var i = 0; i < files.Length; i++)
            {
                if (source.Length - offset < 16)
                {
                    return ContractError.Truncated;
                }

                var kind = (ManifestFileKind)LittleEndian.ReadUInt16(source, offset);
                var pathLen = LittleEndian.ReadUInt16(source, offset + 2);
                if (pathLen is < 1 or > OverviewDbLimits.MaxManifestPathLength)
                {
                    return ContractError.InvalidLength;
                }

                if (source.Length - offset < 16 + pathLen + 4)
                {
                    return ContractError.Truncated;
                }

                var path = source.Slice(offset + 16, pathLen).ToArray();
                files[i] = new ManifestFile
                {
                    Kind = kind,
                    Path = path,
                    Length = LittleEndian.ReadUInt64(source, offset + 4),
                    Crc32C = LittleEndian.ReadUInt32(source, offset + 12),
                };
                offset += 16 + pathLen;
            }

            if (source.Length < offset + 4)
            {
                return ContractError.Truncated;
            }

            if (source.Length > offset + 4)
            {
                return ContractError.TrailingBytes;
            }

            if (Crc32C.Compute(source[..offset]) != LittleEndian.ReadUInt32(source, offset))
            {
                return ContractError.ChecksumMismatch;
            }

            manifest = new Manifest
            {
                PartitionId = LittleEndian.ReadUInt64(source, 8),
                Generation = LittleEndian.ReadUInt64(source, 16),
                Files = files,
            };
            var error = Validate(manifest);
            if (error != ContractError.None)
            {
                manifest = null;
            }

            return error;
        }

        private static ContractError Validate(Manifest manifest)
        {
            if (manifest.Files.Length > OverviewDbLimits.MaxManifestFiles)
            {
                return ContractError.InvalidLength;
            }

            foreach (var file in manifest.Files)
            {
                if (file.Kind is < ManifestFileKind.Log or > ManifestFileKind.GroupDirectory
                    || !ContractRules.IsAcceptableManifestPath(file.Path))
                {
                    return ContractError.InvalidField;
                }
            }

            return ContractError.None;
        }
    }
}
