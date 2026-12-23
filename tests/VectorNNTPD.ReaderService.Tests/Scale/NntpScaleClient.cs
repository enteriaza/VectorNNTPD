using System.Buffers;
using System.Net.Sockets;
using System.Text;

namespace VectorNNTPD.ReaderService.Tests.Scale;

/// <summary>
/// Minimal real-TCP NNTP client for session-scale load: greeting, AUTHINFO, single-line and multiline reads.
/// </summary>
internal sealed class NntpScaleClient : IAsyncDisposable
{
    private readonly Socket _socket;
    private readonly NetworkStream _stream;
    private readonly byte[] _readBuffer = new byte[64 * 1024];
    private readonly ArrayBufferWriter<byte> _pending = new(4096);
    private bool _disposed;

    private NntpScaleClient(Socket socket, NetworkStream stream)
    {
        _socket = socket;
        _stream = stream;
    }

    public static async Task<NntpScaleClient> ConnectAsync(
        string host,
        int port,
        CancellationToken cancellationToken)
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            LingerState = new LingerOption(true, 0),
        };
        try
        {
            await socket.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);
            var stream = new NetworkStream(socket, ownsSocket: false);
            return new NntpScaleClient(socket, stream);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    public async Task<string> ReadLineAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            var written = _pending.WrittenSpan;
            var crlf = written.IndexOf("\r\n"u8);
            if (crlf >= 0)
            {
                var line = Encoding.ASCII.GetString(written[..crlf]);
                var remain = written[(crlf + 2)..].ToArray();
                _pending.Clear();
                if (remain.Length > 0)
                {
                    remain.CopyTo(_pending.GetSpan(remain.Length));
                    _pending.Advance(remain.Length);
                }

                return line;
            }

            var read = await _stream.ReadAsync(_readBuffer.AsMemory(), cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                throw new EndOfStreamException("NNTP peer closed while reading a line.");
            }

            _readBuffer.AsSpan(0, read).CopyTo(_pending.GetSpan(read));
            _pending.Advance(read);
        }
    }

    public async Task WriteLineAsync(string line, CancellationToken cancellationToken)
    {
        var bytes = Encoding.ASCII.GetBytes(line + "\r\n");
        await _stream.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
        await _stream.FlushAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task AuthenticateAsync(string user, string pass, CancellationToken cancellationToken)
    {
        await WriteLineAsync("AUTHINFO USER " + user, cancellationToken).ConfigureAwait(false);
        var userReply = await ReadLineAsync(cancellationToken).ConfigureAwait(false);
        if (!userReply.StartsWith("381", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("AUTHINFO USER failed: " + userReply);
        }

        await WriteLineAsync("AUTHINFO PASS " + pass, cancellationToken).ConfigureAwait(false);
        var passReply = await ReadLineAsync(cancellationToken).ConfigureAwait(false);
        if (!passReply.StartsWith("281", StringComparison.Ordinal))
        {
            throw new InvalidOperationException("AUTHINFO PASS failed: " + passReply);
        }
    }

    public async Task<(string StatusLine, byte[]? Multiline)> ReadCommandResponseAsync(
        bool multiline,
        CancellationToken cancellationToken)
    {
        var status = await ReadLineAsync(cancellationToken).ConfigureAwait(false);
        if (!multiline)
        {
            return (status, null);
        }

        if (status.Length < 3
            || status[0] is not ('2' or '3')
            || status.StartsWith("43", StringComparison.Ordinal)
            || status.StartsWith("4", StringComparison.Ordinal)
            || status.StartsWith("5", StringComparison.Ordinal))
        {
            return (status, null);
        }

        var buffer = new ArrayBufferWriter<byte>(16 * 1024);
        while (true)
        {
            var line = await ReadLineAsync(cancellationToken).ConfigureAwait(false);
            var ascii = Encoding.ASCII.GetBytes(line + "\r\n");
            ascii.CopyTo(buffer.GetSpan(ascii.Length));
            buffer.Advance(ascii.Length);
            if (line == ".")
            {
                return (status, buffer.WrittenSpan.ToArray());
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        try
        {
            await _stream.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
        {
            // Ignore dispose races during mass disconnect.
        }

        try
        {
            _socket.Dispose();
        }
        catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
        {
            // Ignore dispose races during mass disconnect.
        }
    }
}
