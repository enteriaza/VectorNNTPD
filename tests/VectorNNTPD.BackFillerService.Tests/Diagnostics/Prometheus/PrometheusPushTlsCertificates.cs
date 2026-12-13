using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Ephemeral X.509 material for Pushgateway TLS validation tests.
    /// Certificates exist only in memory — never installed into the OS trust store.
    /// </summary>
    internal static class PrometheusPushTlsCertificates
    {
        /// <summary>Creates a self-signed server certificate for <paramref name="dnsName"/> (untrusted by OS trust).</summary>
        internal static X509Certificate2 CreateSelfSignedServer(
            string dnsName,
            DateTimeOffset? notBefore = null,
            DateTimeOffset? notAfter = null,
            bool includeServerAuthEku = true)
        {
            using var rsa = RSA.Create(2048);
            var request = CreateServerRequest(dnsName, rsa, includeServerAuthEku);
            var from = notBefore ?? DateTimeOffset.UtcNow.AddDays(-1);
            var to = notAfter ?? DateTimeOffset.UtcNow.AddDays(30);
            using var created = request.CreateSelfSigned(from, to);
            return ExportPfx(created);
        }

        /// <summary>Creates a test CA for test-only CustomRootTrust handlers (never installed to OS stores).</summary>
        internal static X509Certificate2 CreateCertificateAuthority(
            string commonName = "VectorNNTPD Pushgateway Test CA",
            DateTimeOffset? notBefore = null)
        {
            using var rsa = RSA.Create(2048);
            var request = new CertificateRequest(
                "CN=" + commonName,
                rsa,
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
            request.CertificateExtensions.Add(
                new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, critical: true));
            request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
            var from = notBefore ?? DateTimeOffset.UtcNow.AddDays(-1);
            using var created = request.CreateSelfSigned(from, DateTimeOffset.UtcNow.AddDays(30));
            return ExportPfx(created);
        }

        /// <summary>Creates a leaf signed by <paramref name="issuer"/> for <paramref name="dnsName"/>.</summary>
        internal static X509Certificate2 CreateIssuedServer(
            X509Certificate2 issuer,
            string dnsName,
            DateTimeOffset? notBefore = null,
            DateTimeOffset? notAfter = null,
            X509Certificate2? intermediateSigner = null,
            bool includeServerAuthEku = true)
        {
            using var rsa = RSA.Create(2048);
            var request = CreateServerRequest(dnsName, rsa, includeServerAuthEku);
            var from = notBefore ?? DateTimeOffset.UtcNow.AddDays(-1);
            if (from < issuer.NotBefore)
            {
                from = issuer.NotBefore;
            }

            var to = notAfter ?? DateTimeOffset.UtcNow.AddDays(30);
            if (to > issuer.NotAfter)
            {
                to = issuer.NotAfter;
            }

            if (to <= from)
            {
                throw new ArgumentException(
                    "notAfter must be greater than the effective notBefore (and issuer.NotBefore).",
                    nameof(notAfter));
            }

            var signer = intermediateSigner ?? issuer;
            var serial = BitConverter.GetBytes(DateTime.UtcNow.Ticks);
            if (BitConverter.IsLittleEndian)
            {
                Array.Reverse(serial);
            }

            using var created = request.Create(signer, from, to, serial);
            using var withKey = created.CopyWithPrivateKey(rsa);
            return ExportPfx(withKey);
        }

        /// <summary>Creates an intermediate CA signed by <paramref name="root"/>.</summary>
        internal static X509Certificate2 CreateIntermediateAuthority(
            X509Certificate2 root,
            string commonName = "VectorNNTPD Pushgateway Test Intermediate")
        {
            using var rsa = RSA.Create(2048);
            var request = new CertificateRequest(
                "CN=" + commonName,
                rsa,
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
            request.CertificateExtensions.Add(
                new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, critical: true));
            request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
            var serial = BitConverter.GetBytes(DateTime.UtcNow.Ticks ^ 0x5A5A);
            if (BitConverter.IsLittleEndian)
            {
                Array.Reverse(serial);
            }

            using var created = request.Create(
                root,
                DateTimeOffset.UtcNow.AddDays(-1),
                DateTimeOffset.UtcNow.AddDays(30),
                serial);
            using var withKey = created.CopyWithPrivateKey(rsa);
            return ExportPfx(withKey);
        }

        /// <summary>
        /// Test-only handler that trusts <paramref name="trustedRoots"/> via CustomRootTrust.
        /// Does not change machine trust and must not be used as the production handler model.
        /// </summary>
        internal static SocketsHttpHandler CreateTestOnlyTrustedHandler(params X509Certificate2[] trustedRoots)
        {
            ArgumentNullException.ThrowIfNull(trustedRoots);
            if (trustedRoots.Length == 0)
            {
                throw new ArgumentException("At least one trusted root is required.", nameof(trustedRoots));
            }

            var roots = new X509Certificate2Collection();
            foreach (var root in trustedRoots)
            {
                roots.Add(X509CertificateLoader.LoadCertificate(root.Export(X509ContentType.Cert)));
            }

            return new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                SslOptions = new SslClientAuthenticationOptions
                {
                    RemoteCertificateValidationCallback = (_, certificate, _, sslPolicyErrors) =>
                    {
                        if (certificate is null)
                        {
                            return false;
                        }

                        if ((sslPolicyErrors & SslPolicyErrors.RemoteCertificateNotAvailable) != 0
                            || (sslPolicyErrors & SslPolicyErrors.RemoteCertificateNameMismatch) != 0)
                        {
                            return false;
                        }

                        X509Certificate2 leaf;
                        var ownsLeaf = false;
                        if (certificate is X509Certificate2 typed)
                        {
                            leaf = typed;
                        }
                        else
                        {
                            leaf = X509CertificateLoader.LoadCertificate(certificate.Export(X509ContentType.Cert));
                            ownsLeaf = true;
                        }

                        try
                        {
                            using var chain = new X509Chain();
                            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                            chain.ChainPolicy.VerificationFlags = X509VerificationFlags.NoFlag;
                            chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.1"));
                            foreach (var root in roots)
                            {
                                chain.ChainPolicy.CustomTrustStore.Add(root);
                            }

                            return chain.Build(leaf);
                        }
                        finally
                        {
                            if (ownsLeaf)
                            {
                                leaf.Dispose();
                            }
                        }
                    },
                },
            };
        }

        private static CertificateRequest CreateServerRequest(string dnsName, RSA rsa, bool includeServerAuthEku)
        {
            var request = new CertificateRequest(
                "CN=" + dnsName,
                rsa,
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            request.CertificateExtensions.Add(
                new X509KeyUsageExtension(
                    X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment,
                    critical: true));
            if (includeServerAuthEku)
            {
                request.CertificateExtensions.Add(
                    new X509EnhancedKeyUsageExtension(
                        new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") },
                        critical: true));
            }
            else
            {
                request.CertificateExtensions.Add(
                    new X509EnhancedKeyUsageExtension(
                        new OidCollection { new Oid("1.3.6.1.5.5.7.3.2") },
                        critical: true));
            }

            var san = new SubjectAlternativeNameBuilder();
            san.AddDnsName(dnsName);
            if (string.Equals(dnsName, "localhost", StringComparison.OrdinalIgnoreCase))
            {
                san.AddIpAddress(IPAddress.Loopback);
                san.AddIpAddress(IPAddress.IPv6Loopback);
            }

            request.CertificateExtensions.Add(san.Build());
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
            request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
            return request;
        }

        private static X509Certificate2 ExportPfx(X509Certificate2 created) =>
            X509CertificateLoader.LoadPkcs12(
                created.Export(X509ContentType.Pfx, string.Empty),
                password: null as string,
                // UserKeySet keeps private keys usable by SslStream on Windows; does not install trust.
                X509KeyStorageFlags.Exportable | X509KeyStorageFlags.UserKeySet);
    }
}
