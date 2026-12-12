using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.StorageService.Acme
{

    /// <summary>
    /// StorageServer lifecycle wrapper around the shared ACME certificate implementation.
    /// </summary>
    /// <remarks>
    /// Delegates issuance, renewal, and persistence to Common
    /// <see cref="AcmeCertificateService"/>. After inner start, fails closed when
    /// <see cref="IAcmeCertificateReadiness.IsReady"/> is still false so the NNTP listener
    /// never starts without a usable certificate.
    /// </remarks>
    public sealed class AcmeCertificateApplicationService : IApplicationService, IAsyncDisposable
    {
        /// <summary>Shared ACME certificate service that owns issuance, renewal, and disk state.</summary>
        private readonly AcmeCertificateService _inner;

        /// <summary>Readiness gate that becomes true after a usable certificate is published.</summary>
        private readonly IAcmeCertificateReadiness _readiness;

        /// <summary>
        /// Creates a Storage adapter over an already-constructed Common ACME service.
        /// </summary>
        /// <param name="inner">Shared ACME implementation registered by Common hosting.</param>
        /// <param name="readiness">Certificate readiness signal observed after <see cref="StartAsync"/>.</param>
        public AcmeCertificateApplicationService(
            AcmeCertificateService inner,
            IAcmeCertificateReadiness readiness)
        {
            ArgumentNullException.ThrowIfNull(inner);
            ArgumentNullException.ThrowIfNull(readiness);
            _inner = inner;
            _readiness = readiness;
        }

        /// <inheritdoc />
        public string Name => AcmeCertificateService.Name;

        /// <inheritdoc />
        public Task? Execution => _inner.Execution;

        /// <summary>
        /// Starts the inner ACME service, then requires a published usable certificate.
        /// </summary>
        /// <param name="cancellationToken">Cancels ACME start.</param>
        /// <returns>A task that completes when ACME start and the readiness check succeed.</returns>
        /// <exception cref="InvalidOperationException">
        /// Inner start completed but <see cref="IAcmeCertificateReadiness.IsReady"/> remained false.
        /// </exception>
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            await _inner.StartAsync(cancellationToken).ConfigureAwait(false);
            if (!_readiness.IsReady)
            {
                throw new InvalidOperationException(
                    "ACME certificate acquisition completed without publishing a usable certificate. StorageServer cannot start.");
            }
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken) => _inner.StopAsync(cancellationToken);

        /// <inheritdoc />
        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }
}
