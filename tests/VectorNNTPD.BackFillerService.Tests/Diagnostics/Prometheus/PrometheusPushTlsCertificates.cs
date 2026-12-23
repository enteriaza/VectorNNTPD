using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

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
            var now = DateTimeOffset.UtcNow;
            var from = notBefore ?? now.AddDays(-1);
            var to = notAfter ?? now.AddDays(30);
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
            // Capture a single clock reading so notBefore/notAfter cannot drift relative to each other.
            var now = DateTimeOffset.UtcNow;
            var from = notBefore ?? now.AddDays(-1);
            var to = now.AddDays(30);
            using var created = request.CreateSelfSigned(from, to);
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

            // CertificateRequest.Create validates against the signing certificate; nest inside that signer.
            var signer = intermediateSigner ?? issuer;
            var (from, to) = ContainedValidity(signer, notBefore, notAfter);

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

            // Derive bounds from the issuer's stored validity. Independently recomputing UtcNow.AddDays(…)
            // can land one ASN.1 second past root.NotAfter after clock advancement between creations.
            var (from, to) = ContainedValidity(root, requestedNotBefore: null, requestedNotAfter: null);

            using var created = request.Create(root, from, to, serial);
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
                                VectorNNTPD.Common.Core.DisposalHelpers.Release(leaf);
                            }
                        }
                    },
                },
            };
        }

        /// <summary>
        /// Computes child <c>notBefore</c>/<c>notAfter</c> fully contained in <paramref name="issuer"/>'s
        /// stored validity. Uses the issuer certificate's ASN.1-rounded timestamps so a later
        /// <see cref="DateTimeOffset.UtcNow"/> reading cannot push the child past the parent.
        /// </summary>
        private static (DateTimeOffset NotBefore, DateTimeOffset NotAfter) ContainedValidity(
            X509Certificate2 issuer,
            DateTimeOffset? requestedNotBefore,
            DateTimeOffset? requestedNotAfter)
        {
            ArgumentNullException.ThrowIfNull(issuer);

            // NotBefore/NotAfter Kind differs by platform; normalize through UTC for DateTimeOffset.
            var issuerFrom = new DateTimeOffset(issuer.NotBefore.ToUniversalTime());
            var issuerTo = new DateTimeOffset(issuer.NotAfter.ToUniversalTime());

            var from = requestedNotBefore ?? issuerFrom;
            if (from < issuerFrom)
            {
                from = issuerFrom;
            }

            var to = requestedNotAfter ?? issuerTo;
            if (to > issuerTo)
            {
                to = issuerTo;
            }

            if (to <= from)
            {
                throw new ArgumentException(
                    "Effective notAfter must be greater than effective notBefore and within the issuer validity period.",
                    nameof(requestedNotAfter));
            }

            return (from, to);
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
