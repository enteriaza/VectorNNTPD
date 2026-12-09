namespace VectorNNTPD.Common.Acme
{
    /// <summary>
    /// Receives a newly ensured or renewed PKCS#12 credential for application TLS use.
    /// </summary>
    internal interface IAcmeCertificatePublisher
    {
        /// <summary>
        /// Publishes TLS material from validated PFX bytes.
        /// </summary>
        /// <param name="pfxBytes">PKCS#12 bytes. Never log.</param>
        /// <param name="password">PKCS#12 password. Never log.</param>
        void PublishFromPfx(ReadOnlySpan<byte> pfxBytes, string password);

        /// <summary>
        /// Returns the leaf identity currently published for TLS handshakes, when one is active.
        /// </summary>
        /// <param name="identity">
        /// Served leaf thumbprint and validity window when this method returns <see langword="true"/>.
        /// </param>
        /// <returns>
        /// <see langword="true"/> when a certificate is published and its identity can be read;
        /// <see langword="false"/> when nothing is served (never treated as equal to a stored certificate).
        /// </returns>
        bool TryGetServedCertificateIdentity(out ServedCertificateIdentity identity);
    }
}
