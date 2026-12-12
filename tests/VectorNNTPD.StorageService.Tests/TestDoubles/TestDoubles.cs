using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Cloudflare;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Networking;
using VectorNNTPD.Common.Networking.Certificates;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{

    /// <summary>
    /// Self-signed certificate helpers for Storage TLS listener tests.
    /// </summary>
    internal static class TestListenerCertificates
    {
        /// <summary>
        /// Creates an exportable self-signed certificate for TLS listener tests.
        /// </summary>
        /// <param name="test">The test argument.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        internal static X509Certificate2 CreateSelfSigned(string commonName = "cache.test")
        {
            using var rsa = RSA.Create(2048);
            var request = new CertificateRequest(
                "CN=" + commonName,
                rsa,
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            request.CertificateExtensions.Add(
                new X509KeyUsageExtension(
                    X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment,
                    critical: true));
            request.CertificateExtensions.Add(
                new X509EnhancedKeyUsageExtension(
                    new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") },
                    critical: false));
            var san = new SubjectAlternativeNameBuilder();
            san.AddDnsName("localhost");
            san.AddDnsName("cache.test");
            san.AddIpAddress(IPAddress.Loopback);
            request.CertificateExtensions.Add(san.Build());
            request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
            request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
            using var created = request.CreateSelfSigned(
                DateTimeOffset.UtcNow.AddDays(-1),
                DateTimeOffset.UtcNow.AddDays(30));
            return X509CertificateLoader.LoadPkcs12(
                created.Export(X509ContentType.Pfx, "test"),
                "test",
                X509KeyStorageFlags.Exportable | X509KeyStorageFlags.UserKeySet);
        }

        /// <summary>
        /// Creates a TLS certificate provider published from a self-signed test PFX.
        /// </summary>
        /// <param name="test">The test argument.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        internal static TlsCertificateContextProvider CreatePublishedProvider(string commonName = "cache.test")
        {
            var provider = new TlsCertificateContextProvider(NullLogger<TlsCertificateContextProvider>.Instance);
            using var certificate = CreateSelfSigned(commonName);
            provider.PublishFromPfx(certificate.Export(X509ContentType.Pfx, "test"), "test");
            return provider;
        }

        /// <summary>
        /// Creates a TLS certificate provider with no published certificate.
        /// </summary>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        internal static TlsCertificateContextProvider CreateUnavailableProvider() =>
            new(NullLogger<TlsCertificateContextProvider>.Instance);
    }

    /// <summary>
    /// Application service that publishes a test cert and marks ACME ready on start.
    /// </summary>
    internal sealed class ImmediateAcmeReadyApplicationService : IApplicationService
    {
        /// <summary>
        /// ACME readiness signal marked ready after publish.
        /// </summary>
        private readonly IAcmeCertificateReadiness _readiness;
        /// <summary>
        /// ACME certificate publisher receiving the test PFX.
        /// </summary>
        private readonly IAcmeCertificatePublisher _publisher;

        /// <summary>
        /// Creates a ImmediateAcmeReadyApplicationService instance for the surrounding test scenario.
        /// </summary>
        /// <param name="readiness">ACME readiness signal to mark ready after publish.</param>
        /// <param name="publisher">ACME certificate publisher receiving the test PFX.</param>
        public ImmediateAcmeReadyApplicationService(
            IAcmeCertificateReadiness readiness,
            IAcmeCertificatePublisher publisher)
        {
            ArgumentNullException.ThrowIfNull(readiness);
            ArgumentNullException.ThrowIfNull(publisher);
            _readiness = readiness;
            _publisher = publisher;
        }

        /// <inheritdoc />
        public string Name => "AcmeCertificate";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            using var certificate = TestListenerCertificates.CreateSelfSigned();
            _publisher.PublishFromPfx(certificate.Export(X509ContentType.Pfx, "test"), "test");
            _readiness.MarkReady();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>
    /// No-op Cloudflare DNS reconciler for hosting tests that ignore DNS side effects.
    /// </summary>
    internal sealed class NoOpCloudflareDnsReconciler : ICloudflareDnsReconciler
    {
        /// <inheritdoc />
        public Task ReconcileAsync(
            string zoneId,
            string fqdn,
            ResolvedBindAddresses desired,
            CancellationToken cancellationToken) =>
            Task.CompletedTask;

        /// <inheritdoc />
        public bool DeletedPreExistingDuringLastReconcile => false;

        /// <inheritdoc />
        public Task RemoveAllRecordsForFqdnAsync(
            string zoneId,
            string fqdn,
            CancellationToken cancellationToken,
            TimeSpan? operationTimeout = null) =>
            Task.CompletedTask;

        /// <inheritdoc />
        public Task<IReadOnlyList<string>> ListRecordIdsAsync(
            string zoneId,
            string fqdn,
            CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        /// <inheritdoc />
        public Task DeleteRecordIdsAsync(
            string zoneId,
            string fqdn,
            IReadOnlyCollection<string> recordIds,
            CancellationToken cancellationToken,
            TimeSpan? operationTimeout = null) =>
            Task.CompletedTask;
    }

    /// <summary>
    /// Counting IApplicationService for lifecycle order assertions.
    /// </summary>
    internal sealed class FakeApplicationService : IApplicationService
    {
        /// <summary>
        /// Optional start callback for the fake service.
        /// </summary>
        private readonly Func<CancellationToken, Task>? _onStart;
        /// <summary>
        /// Optional stop callback for the fake service.
        /// </summary>
        private readonly Func<CancellationToken, Task>? _onStop;

        /// <summary>
        /// Creates a FakeApplicationService instance for the surrounding test scenario.
        /// </summary>
        /// <param name="name">Application service name for lifecycle ordering assertions.</param>
        public FakeApplicationService(
            string name,
            Func<CancellationToken, Task>? onStart = null,
            Func<CancellationToken, Task>? onStop = null)
        {
            Name = name;
            _onStart = onStart;
            _onStop = onStop;
        }

        /// <inheritdoc />
        public string Name { get; }

        /// <inheritdoc />
        public Task? Execution => null;

        /// <summary>
        /// Exposes StartCount for test assertions and scripting.
        /// </summary>
        public int StartCount { get; private set; }

        /// <summary>
        /// Exposes StopCount for test assertions and scripting.
        /// </summary>
        public int StopCount { get; private set; }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            StartCount++;
            return _onStart?.Invoke(cancellationToken) ?? Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken)
        {
            StopCount++;
            return _onStop?.Invoke(cancellationToken) ?? Task.CompletedTask;
        }
    }

}
