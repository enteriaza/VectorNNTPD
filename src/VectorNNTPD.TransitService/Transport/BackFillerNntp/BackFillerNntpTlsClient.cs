using System.Net.Security;
using System.Security.Authentication;

namespace VectorNNTPD.TransitService.Transport.BackFillerNntp
{
    /// <summary>
    /// Outbound implicit-TLS handshake for BackFiller NNTP cache connections.
    /// </summary>
    /// <remarks>
    /// TLS 1.2 or 1.3, SNI equal to the Success <c>fqdn</c>, platform certificate validation unless a test callback
    /// is supplied. No client certificate: the listener does not request one.
    /// </remarks>
    internal static class BackFillerNntpTlsClient
    {
        /// <summary>Authenticates <paramref name="inner"/> as a TLS client.</summary>
        /// <param name="inner">Connected network stream. Owned by the returned <see cref="SslStream"/>, or disposed on failure.</param>
        /// <param name="host">TLS target host (SNI and certificate name).</param>
        /// <param name="timeout">Handshake budget.</param>
        /// <param name="serverCertificateValidationCallback">Test-only validation override; null uses platform trust.</param>
        /// <param name="cancellationToken">Cancels the handshake.</param>
        /// <returns>The authenticated stream.</returns>
        internal static async Task<SslStream> AuthenticateAsClientAsync(
            Stream inner,
            string host,
            TimeSpan timeout,
            RemoteCertificateValidationCallback? serverCertificateValidationCallback,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(inner);
            ArgumentException.ThrowIfNullOrWhiteSpace(host);
            var options = new SslClientAuthenticationOptions
            {
                TargetHost = host,
                EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
            };
            if (serverCertificateValidationCallback is not null)
            {
                options.RemoteCertificateValidationCallback = serverCertificateValidationCallback;
            }

            var ssl = new SslStream(inner, leaveInnerStreamOpen: false);
            try
            {
                using var tlsCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                tlsCts.CancelAfter(timeout);
                await ssl.AuthenticateAsClientAsync(options, tlsCts.Token).ConfigureAwait(false);
                return ssl;
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch
            {
                await ssl.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
    }
}
