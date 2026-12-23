using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Minimal HTTPS listener that accepts Pushgateway-style POSTs and replies 200.
    /// Exercises real <see cref="SslStream"/> server certificates against production client handlers.
    /// </summary>
    internal sealed class LoopbackHttpsPushgateway : IAsyncDisposable
    {
        private readonly TcpListener _listener;
        private readonly X509Certificate2 _certificate;
        private readonly X509Certificate2Collection? _extraChain;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _acceptLoop;
        private int _acceptedPosts;
        private int _acceptedDeletes;
        private int _tlsFailures;
        private string? _lastPostBody;
        private string? _lastRequestPath;

        private LoopbackHttpsPushgateway(
            TcpListener listener,
            X509Certificate2 certificate,
            X509Certificate2Collection? extraChain)
        {
            _listener = listener;
            _certificate = certificate;
            _extraChain = extraChain;
            var endpoint = (IPEndPoint)_listener.LocalEndpoint;
            // Use 127.0.0.1 (not localhost) so clients do not prefer IPv6 while this listener is IPv4-only.
            MetricsBaseUri = new Uri($"https://127.0.0.1:{endpoint.Port}/metrics");
            _acceptLoop = AcceptLoopAsync(_cts.Token);
        }

        /// <summary>Base URL suitable for exporter <c>prometheusurl</c> (includes <c>/metrics</c>).</summary>
        public Uri MetricsBaseUri { get; }

        /// <summary>Successful HTTP POSTs after TLS handshake.</summary>
        public int AcceptedPosts => Volatile.Read(ref _acceptedPosts);

        /// <summary>Successful HTTP DELETEs after TLS handshake.</summary>
        public int AcceptedDeletes => Volatile.Read(ref _acceptedDeletes);

        /// <summary>Body of the most recent POST (metrics text), if any.</summary>
        public string? LastPostBody => Volatile.Read(ref _lastPostBody);

        /// <summary>Request path of the most recent HTTP exchange after TLS.</summary>
        public string? LastRequestPath => Volatile.Read(ref _lastRequestPath);

        /// <summary>TLS handshake failures observed by the server.</summary>
        public int TlsFailures => Volatile.Read(ref _tlsFailures);

        /// <summary>Starts a loopback HTTPS stub presenting <paramref name="certificate"/>.</summary>
        public static LoopbackHttpsPushgateway Start(
            X509Certificate2 certificate,
            X509Certificate2Collection? extraChain = null)
        {
            ArgumentNullException.ThrowIfNull(certificate);
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return new LoopbackHttpsPushgateway(listener, certificate, extraChain);
        }

        private async Task AcceptLoopAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    TcpClient client;
                    try
                    {
                        client = await _listener.AcceptTcpClientAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (ObjectDisposedException)
                    {
                        break;
                    }

                    _ = Task.Run(() => HandleClientAsync(client), CancellationToken.None);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
        }

        private async Task HandleClientAsync(TcpClient client)
        {
            try
            {
                using (client)
                await using (var network = client.GetStream())
                await using (var ssl = new SslStream(network, leaveInnerStreamOpen: false))
                {
                    var options = new SslServerAuthenticationOptions
                    {
                        EnabledSslProtocols = SslProtocols.None,
                        CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
                        ServerCertificateContext = SslStreamCertificateContext.Create(
                            _certificate,
                            _extraChain,
                            offline: true),
                    };
                    try
                    {
                        await ssl.AuthenticateAsServerAsync(options).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        Interlocked.Increment(ref _tlsFailures);
                        return;
                    }

                    using var reader = new StreamReader(ssl, Encoding.ASCII, detectEncodingFromByteOrderMarks: false, leaveOpen: true);
                    string? line;
                    var isPost = false;
                    var isDelete = false;
                    var contentLength = 0;
                    while ((line = await reader.ReadLineAsync().ConfigureAwait(false)) is not null)
                    {
                        if (line.Length == 0)
                        {
                            break;
                        }

                        if (line.StartsWith("POST ", StringComparison.OrdinalIgnoreCase))
                        {
                            isPost = true;
                            var parts = line.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
                            if (parts.Length >= 2)
                            {
                                Volatile.Write(ref _lastRequestPath, parts[1]);
                            }
                        }
                        else if (line.StartsWith("DELETE ", StringComparison.OrdinalIgnoreCase))
                        {
                            isDelete = true;
                            var parts = line.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
                            if (parts.Length >= 2)
                            {
                                Volatile.Write(ref _lastRequestPath, parts[1]);
                            }
                        }
                        else if (line.StartsWith("Content-Length:", StringComparison.OrdinalIgnoreCase)
                            && int.TryParse(line.AsSpan("Content-Length:".Length).Trim(), out var length))
                        {
                            contentLength = length;
                        }
                    }

                    if (isPost)
                    {
                        Interlocked.Increment(ref _acceptedPosts);
                        if (contentLength > 0)
                        {
                            var buffer = new char[contentLength];
                            var read = 0;
                            while (read < contentLength)
                            {
                                var n = await reader.ReadAsync(buffer.AsMemory(read, contentLength - read)).ConfigureAwait(false);
                                if (n <= 0)
                                {
                                    break;
                                }

                                read += n;
                            }

                            Volatile.Write(ref _lastPostBody, new string(buffer, 0, read));
                        }
                    }
                    else if (isDelete)
                    {
                        Interlocked.Increment(ref _acceptedDeletes);
                    }

                    var body = "ok\n"u8.ToArray();
                    var header =
                        "HTTP/1.1 200 OK\r\n" +
                        "Content-Type: text/plain\r\n" +
                        $"Content-Length: {body.Length}\r\n" +
                        "Connection: close\r\n\r\n";
                    var headerBytes = Encoding.ASCII.GetBytes(header);
                    await ssl.WriteAsync(headerBytes).ConfigureAwait(false);
                    await ssl.WriteAsync(body).ConfigureAwait(false);
                    await ssl.FlushAsync().ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Connection reset / client abort during negative TLS tests.
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            try
            {
                _listener.Stop();
            }
            catch (ObjectDisposedException)
            {
                // The resource is already disposed; teardown continues.
            }

            try
            {
                await _acceptLoop.WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // The bounded wait expired; teardown continues.
            }
            catch (OperationCanceledException)
            {
                // Cancellation is the expected outcome of this wait.
            }

            _cts.Dispose();
            _certificate.Dispose();
            if (_extraChain is not null)
            {
                foreach (var cert in _extraChain)
                {
                    cert.Dispose();
                }
            }
        }
    }
}
