using System.Text;

namespace VectorNNTPD.Common.Core
{
    /// <summary>
    /// Fixed text that replaces secret values in record <c>PrintMembers</c> overrides and other diagnostic rendering.
    /// </summary>
    internal static class SecretRedaction
    {
        /// <summary>Marker written in place of a secret value.</summary>
        internal const string Marker = "[REDACTED]";

        /// <summary>
        /// Appends <see cref="Marker"/> when <paramref name="secret"/> is not null, or nothing when it is null,
        /// which is how a generated record <c>PrintMembers</c> renders a null string.
        /// </summary>
        /// <param name="builder">Builder receiving the member text.</param>
        /// <param name="secret">Secret value. Never appended.</param>
        /// <returns><paramref name="builder"/>.</returns>
        internal static StringBuilder AppendSecret(this StringBuilder builder, string? secret) =>
            secret is null ? builder : builder.Append(Marker);
    }
}
