using System.Diagnostics.CodeAnalysis;
using System.Text.RegularExpressions;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Permanent logical JBOD slot identifier (for example <c>jbod-0003</c>).
    /// </summary>
    /// <remarks>
    /// Independent of device enumeration and mount path. Future article references are
    /// <c>VolumeId + Generation + ArticleId</c>; this type is the VolumeId component only.
    /// </remarks>
    public readonly partial struct StorageVolumeId : IEquatable<StorageVolumeId>
    {
        /// <summary>Compiled jbod-NNNN validator.</summary>
        private static readonly Regex Pattern = CreatePattern();

        /// <summary>Normalized volume id text.</summary>
        public string Value { get; }

        /// <summary>Creates a validated volume id.</summary>
        public StorageVolumeId(string value)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            var normalized = value.Trim().ToLowerInvariant();
            if (!Pattern.IsMatch(normalized))
            {
                throw new ArgumentException(
                    "VolumeId must match 'jbod-NNNN' (four or more decimal digits).",
                    nameof(value));
            }

            Value = normalized;
        }

        /// <summary>Builds <c>jbod-{index:0000}</c> for a configured JBOD slot index.</summary>
        public static StorageVolumeId FromSlotIndex(int index)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(index);
            return new StorageVolumeId($"jbod-{index:0000}");
        }

        /// <summary>Attempts to parse a volume id.</summary>
        public static bool TryParse(string? text, [NotNullWhen(true)] out StorageVolumeId? id)
        {
            id = null;
            if (string.IsNullOrWhiteSpace(text))
            {
                return false;
            }

            try
            {
                id = new StorageVolumeId(text);
                return true;
            }
            catch (ArgumentException)
            {
                return false;
            }
        }

        /// <inheritdoc />
        public bool Equals(StorageVolumeId other) =>
            string.Equals(Value, other.Value, StringComparison.Ordinal);

        /// <inheritdoc />
        public override bool Equals(object? obj) => obj is StorageVolumeId other && Equals(other);

        /// <inheritdoc />
        public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Value);

        /// <inheritdoc />
        public override string ToString() => Value;

        /// <summary>Equality.</summary>
        public static bool operator ==(StorageVolumeId left, StorageVolumeId right) => left.Equals(right);

        /// <summary>Inequality.</summary>
        public static bool operator !=(StorageVolumeId left, StorageVolumeId right) => !left.Equals(right);

        /// <summary>Source-generated regex for volume id validation.</summary>
        /// <returns>Compiled pattern.</returns>
        [GeneratedRegex(@"^jbod-\d{4,}$", RegexOptions.CultureInvariant)]
        private static partial Regex CreatePattern();
    }
}
