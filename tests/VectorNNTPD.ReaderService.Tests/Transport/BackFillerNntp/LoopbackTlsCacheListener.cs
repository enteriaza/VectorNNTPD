using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;

namespace VectorNNTPD.ReaderService.Tests.Transport.BackFillerNntp;

/// <summary>
/// Real TCP + TLS loopback stand-in for the BackFiller cache listener, used by the opt-in data-plane bench.
/// Accepts any number of concurrent connections; each one does the TLS 1.2/1.3 server handshake, writes the
/// <c>201</c> greeting, then answers sequential <c>ARTICLE &lt;message-id&gt;</c> commands with a pre-built
/// <c>220 0</c> response (listener wire image from <see cref="ScriptedCacheListener.ListenerWireImage"/> plus
/// <c>.CRLF</c>), <c>430</c> for unknown ids, <c>205</c> for <c>QUIT</c>, and <c>500</c> otherwise.
/// </summary>
/// <remarks>
/// This is not the BackFiller listener: there is no retention claim, no consume-on-delivery, no 60 s idle deadline,
/// and it uses <see cref="SslStream"/> rather than the Common pipeline transport. Responses are built once, so the
/// per-command server cost is one TLS write. Client and server share one process, CPU, and GC heap.
/// </remarks>
internal sealed class LoopbackTlsCacheListener : IAsyncDisposable
{
    private static readonly byte[] ArticlePrefix = "ARTICLE "u8.ToArray();
    private static readonly byte[] NotFoundResponse = "430 No Such Article Found\r\n"u8.ToArray();
    private static readonly byte[] UnknownResponse = "500 What?\r\n"u8.ToArray();
    private static readonly byte[] QuitResponse = "205 closing connection\r\n"u8.ToArray();

    private readonly TcpListener _tcp;
    private readonly SslServerAuthenticationOptions _tls;
    private readonly Dictionary<string, int> _index = new(StringComparer.Ordinal);
    private readonly List<byte[]> _responses = [];
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentBag<Task> _sessions = [];
    private readonly ConcurrentQueue<(long Started, long Completed)> _handshakes = new();
    private long[] _lastCommandTimestamp = [];
    private Task? _accept;
    private int _accepted;
    private int _handshakeFailures;
    private long _commands;
    private long _bytesSent;
    private int _negotiatedReported;

    /// <summary>Creates a listener on an ephemeral loopback port. Register articles, then call <see cref="Start"/>.</summary>
    public LoopbackTlsCacheListener(X509Certificate2 certificate)
    {
        _tcp = new TcpListener(IPAddress.Loopback, 0);
        _tls = new SslServerAuthenticationOptions
        {
            ServerCertificateContext = SslStreamCertificateContext.Create(certificate, additionalCertificates: null, offline: true),
            EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
            ClientCertificateRequired = false,
        };
    }

    public int Port => ((IPEndPoint)_tcp.LocalEndpoint).Port;

    /// <summary>Gets the TLS protocol negotiated on the first completed handshake.</summary>
    public SslProtocols NegotiatedProtocol { get; private set; }

    /// <summary>Gets the TLS cipher suite negotiated on the first completed handshake.</summary>
    public TlsCipherSuite NegotiatedCipherSuite { get; private set; }

    /// <summary>Registers one response and returns its index. Not thread-safe; call before <see cref="Start"/>.</summary>
    /// <param name="messageId">Message-ID including angle brackets.</param>
    /// <param name="response">Complete response bytes written for <c>ARTICLE &lt;messageId&gt;</c>.</param>
    public int Register(string messageId, byte[] response)
    {
        if (_accept is not null)
        {
            throw new InvalidOperationException("Register before Start.");
        }

        if (!_index.TryAdd(messageId, _responses.Count))
        {
            return -1;
        }

        _responses.Add(response);
        return _responses.Count - 1;
    }

    public void Start()
    {
        _lastCommandTimestamp = new long[_responses.Count];
        _tcp.Start(backlog: 1024);
        _accept = AcceptLoopAsync();
    }

    /// <summary>
    /// Gets the <see cref="Stopwatch.GetTimestamp"/> at which the latest <c>ARTICLE</c> for <paramref name="index"/>
    /// was parsed, before its response was written. Valid for correlation only while one client at a time uses the id.
    /// </summary>
    public long LastCommandTimestamp(int index) => Volatile.Read(ref _lastCommandTimestamp[index]);

    public ListenerCounters Snapshot() => new(
        Volatile.Read(ref _accepted),
        _handshakes.Count,
        Volatile.Read(ref _handshakeFailures),
        Interlocked.Read(ref _commands),
        Interlocked.Read(ref _bytesSent));

    /// <summary>Returns handshake (start, completed) timestamps recorded after <paramref name="skip"/> earlier ones.</summary>
    public (long Started, long Completed)[] HandshakesSince(int skip) => [.. _handshakes.Skip(skip)];

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        _tcp.Stop();
        if (_accept is not null)
        {
            await _accept;
        }

        await Task.WhenAll(_sessions);
        _stop.Dispose();
    }

    private async Task AcceptLoopAsync()
    {
        try
        {
            while (true)
            {
                var socket = await _tcp.AcceptSocketAsync(_stop.Token);
                socket.NoDelay = true;
                Interlocked.Increment(ref _accepted);
                _sessions.Add(RunSessionAsync(socket));
            }
        }
        catch (Exception ex) when (_stop.IsCancellationRequested
            && ex is OperationCanceledException or ObjectDisposedException or SocketException)
        {
            // Listener disposed.
        }
    }

    private async Task RunSessionAsync(Socket socket)
    {
        await Task.Yield();
        var handshakeDone = false;
        await using var ssl = new SslStream(new NetworkStream(socket, ownsSocket: true), leaveInnerStreamOpen: false);
        try
        {
            var started = Stopwatch.GetTimestamp();
            await ssl.AuthenticateAsServerAsync(_tls, _stop.Token);
            _handshakes.Enqueue((started, Stopwatch.GetTimestamp()));
            handshakeDone = true;
            if (Interlocked.Exchange(ref _negotiatedReported, 1) == 0)
            {
                NegotiatedProtocol = ssl.SslProtocol;
                NegotiatedCipherSuite = ssl.NegotiatedCipherSuite;
            }

            await ssl.WriteAsync(ScriptedCacheListener.ReadyGreeting, _stop.Token);
            var buffer = new byte[1024];
            var start = 0;
            var end = 0;
            while (true)
            {
                var lf = buffer.AsSpan(start, end - start).IndexOf((byte)'\n');
                if (lf < 0)
                {
                    if (start > 0)
                    {
                        buffer.AsSpan(start, end - start).CopyTo(buffer);
                        end -= start;
                        start = 0;
                    }

                    if (end == buffer.Length)
                    {
                        return;
                    }

                    var read = await ssl.ReadAsync(buffer.AsMemory(end), _stop.Token);
                    if (read == 0)
                    {
                        return;
                    }

                    end += read;
                    continue;
                }

                var response = Dispatch(buffer.AsSpan(start, lf), out var quit);
                start += lf + 1;
                await ssl.WriteAsync(response, _stop.Token);
                Interlocked.Add(ref _bytesSent, response.Length);
                if (quit)
                {
                    return;
                }
            }
        }
        catch (Exception ex) when (ex is IOException or AuthenticationException or OperationCanceledException
            or ObjectDisposedException or SocketException)
        {
            if (!handshakeDone && !_stop.IsCancellationRequested)
            {
                Interlocked.Increment(ref _handshakeFailures);
            }
        }
    }

    private byte[] Dispatch(ReadOnlySpan<byte> line, out bool quit)
    {
        quit = false;
        if (line.EndsWith("\r"u8))
        {
            line = line[..^1];
        }

        if (line.StartsWith(ArticlePrefix))
        {
            Interlocked.Increment(ref _commands);
            if (_index.TryGetValue(Encoding.ASCII.GetString(line[ArticlePrefix.Length..]), out var index))
            {
                Volatile.Write(ref _lastCommandTimestamp[index], Stopwatch.GetTimestamp());
                return _responses[index];
            }

            return NotFoundResponse;
        }

        if (line.SequenceEqual("QUIT"u8))
        {
            quit = true;
            return QuitResponse;
        }

        return UnknownResponse;
    }

    /// <summary>Cumulative server-side counters.</summary>
    internal readonly record struct ListenerCounters(
        int Accepted,
        int Handshakes,
        int HandshakeFailures,
        long Commands,
        long BytesSent);
}
