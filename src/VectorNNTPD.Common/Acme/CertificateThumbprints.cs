using System.Security.Cryptography.X509Certificates;

namespace VectorNNTPD.Common.Acme
{
    /// <summary>
    /// Canonical certificate thumbprint helpers for stored-versus-served publication reconciliation.
    /// </summary>
    /// <remarks>
    /// Thumbprints are compared as uppercase hex without whitespace. Private key material and PFX passwords are never logged.
    /// </remarks>
    internal static class CertificateThumbprints
    {
        /// <summary>
        /// Normalizes a certificate thumbprint for ordinal comparison.
        /// </summary>
        /// <param name="thumbprint">Raw thumbprint from <see cref="X509Certificate2.Thumbprint"/> or an equivalent hex form.</param>
        /// <returns>Uppercase hex without whitespace.</returns>
        internal static string Normalize(string thumbprint)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(thumbprint);
            return thumbprint.Replace(" ", string.Empty, StringComparison.Ordinal).ToUpperInvariant();
        }

        /// <summary>
        /// Returns whether two thumbprints identify the same certificate after normalization.
        /// </summary>
        /// <param name="left">First thumbprint.</param>
        /// <param name="right">Second thumbprint.</param>
        /// <returns><see langword="true"/> when both normalize to the same value.</returns>
        internal static bool EqualsNormalized(string left, string right) =>
            string.Equals(Normalize(left), Normalize(right), StringComparison.Ordinal);

        /// <summary>
        /// Loads the leaf from <paramref name="material"/> and returns its canonical thumbprint.
        /// </summary>
        /// <param name="material">Persisted PKCS#12 material.</param>
        /// <param name="password">PFX password matching <paramref name="material"/>. Never logged.</param>
        /// <returns>Canonical thumbprint of the leaf.</returns>
        internal static string FromMaterial(CertificateMaterial material, string password)
        {
            ArgumentNullException.ThrowIfNull(material);
            ArgumentException.ThrowIfNullOrEmpty(password);
            using X509Certificate2 certificate = PfxCrypto.LoadCertificate(material.PfxBytes, password);
            return Normalize(certificate.Thumbprint);
        }

        /// <summary>
        /// Builds a <see cref="ServedCertificateIdentity"/> from a leaf certificate.
        /// </summary>
        /// <param name="leaf">Published leaf. Not disposed.</param>
        /// <returns>Canonical served identity.</returns>
        internal static ServedCertificateIdentity FromLeaf(X509Certificate2 leaf)
        {
            ArgumentNullException.ThrowIfNull(leaf);
            return new ServedCertificateIdentity(
                Normalize(leaf.Thumbprint),
                ToUtcOffset(leaf.NotBefore),
                ToUtcOffset(leaf.NotAfter));
        }

        /// <summary>Converts an X.509 timestamp to a UTC <see cref="DateTimeOffset"/>.</summary>
        /// <param name="value">Certificate not-before or not-after.</param>
        /// <returns>UTC offset for health and expiry observations.</returns>
        private static DateTimeOffset ToUtcOffset(DateTime value) =>
            new(DateTime.SpecifyKind(value.ToUniversalTime(), DateTimeKind.Utc));
    }
}
