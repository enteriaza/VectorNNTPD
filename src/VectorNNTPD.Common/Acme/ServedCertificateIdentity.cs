namespace VectorNNTPD.Common.Acme
{
    /// <summary>
    /// Leaf identity of the certificate currently published for TLS handshakes.
    /// </summary>
    /// <param name="Thumbprint">
    /// Canonical SHA-1 thumbprint (uppercase hex, no whitespace). Never includes private key material.
    /// </param>
    /// <param name="NotBefore">Leaf not-before (UTC).</param>
    /// <param name="NotAfter">Leaf not-after (UTC).</param>
    internal readonly record struct ServedCertificateIdentity(
        string Thumbprint,
        DateTimeOffset NotBefore,
        DateTimeOffset NotAfter);
}
