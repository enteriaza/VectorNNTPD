using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;
using VectorNNTPD.Common.Articles;

namespace VectorNNTPD.ReaderService.Tests.Transport.BackFillerNntp;

/// <summary>
/// In-memory BackFiller cache listener. Each <see cref="ConnectAsync"/> call is one connection over a pipe pair:
/// greeting, then one <c>ARTICLE</c> at a time answered by <see cref="OnArticle"/> (default: serve the registered
/// article in the listener wire format, else <c>430</c>).
/// </summary>
internal sealed class ScriptedCacheListener : IAsyncDisposable
{
    public static readonly byte[] ReadyGreeting = "201 NNTP Service Ready, posting prohibited\r\n"u8.ToArray();

    private readonly ConcurrentDictionary<string, ArticleRecord> _articles = new(StringComparer.Ordinal);
    private readonly List<Task> _sessions = [];
    private readonly List<(int Count, TaskCompletionSource Signal)> _commandWaiters = [];
    private readonly object _gate = new();
    private readonly CancellationTokenSource _stop = new();
    private int _connections;
    private int _articleCommands;

    /// <summary>Gets or sets the per-command script. Null serves registered articles.</summary>
    public Func<ScriptedExchange, Task>? OnArticle { get; set; }

    /// <summary>Gets or sets the greeting written on every new connection.</summary>
    public byte[] Greeting { get; set; } = ReadyGreeting;

    /// <summary>Gets or sets the maximum bytes per flushed write (1 forces byte-at-a-time delivery).</summary>
    public int WriteChunkSize { get; set; } = int.MaxValue;

    public int ConnectionCount => Volatile.Read(ref _connections);

    public int ArticleCommandCount => Volatile.Read(ref _articleCommands);

    /// <summary>Gets every command line received, with its connection index (1-based) and endpoint.</summary>
    public ConcurrentQueue<(int Connection, string Host, int Port, string Line)> Commands { get; } = new();

    public CancellationToken Stopping => _stop.Token;

    public void Register(ArticleRecord record) =>
        _articles[Encoding.ASCII.GetString(record.MessageId)] = record;

    public bool TryGetArticle(string messageId, out ArticleRecord record) =>
        _articles.TryGetValue(messageId, out record);

    /// <summary>Completes once at least <paramref name="count"/> ARTICLE commands have arrived.</summary>
    public Task WhenArticleCommandsAsync(int count)
    {
        lock (_gate)
        {
            if (_articleCommands >= count)
            {
                return Task.CompletedTask;
            }

            var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _commandWaiters.Add((count, signal));
            return signal.Task;
        }
    }

    /// <summary>Test stream factory for <c>BackFillerNntpConnectionManager.TestStreamFactory</c>.</summary>
    public ValueTask<Stream> ConnectAsync(string host, int port, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var toServer = new Pipe();
        var toClient = new Pipe();
        var index = Interlocked.Increment(ref _connections);
        var session = RunSessionAsync(index, host, port, toServer.Reader, toClient.Writer);
        lock (_gate)
        {
            _sessions.Add(session);
        }

        return ValueTask.FromResult<Stream>(new DuplexPipeStream(toClient.Reader, toServer.Writer));
    }

    /// <summary>The exact bytes the BackFiller cache listener writes after <c>220</c> for <paramref name="record"/>.</summary>
    public static byte[] ListenerWireImage(ArticleRecord record)
    {
        var artData = record.ArtData.Span;
        var framing = CanonicalArticleFraming.Analyze(artData);
        Assert.True(framing.IsFrameable);
        if (CanonicalArticleDeliveryFraming.TryCreateStuffedHeader(artData, framing.BodyStart, out var header))
        {
            return [.. header, .. artData[framing.BodyStart..]];
        }

        return artData.ToArray();
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        Task[] sessions;
        lock (_gate)
        {
            sessions = [.. _sessions];
        }

        await Task.WhenAll(sessions);
        _stop.Dispose();
    }

    private async Task RunSessionAsync(int index, string host, int port, PipeReader input, PipeWriter output)
    {
        await Task.Yield();
        var exchange = new ScriptedExchange(this, index, output);
        try
        {
            await exchange.WriteAsync(Greeting);
            while (true)
            {
                var line = await ReadLineAsync(input, _stop.Token);
                if (line is null)
                {
                    return;
                }

                Commands.Enqueue((index, host, port, line));
                if (!line.StartsWith("ARTICLE ", StringComparison.Ordinal))
                {
                    await exchange.WriteAsync("500 What?\r\n"u8.ToArray());
                    continue;
                }

                exchange.MessageId = line["ARTICLE ".Length..];
                SignalArticleCommand();
                await (OnArticle ?? (static e => e.ServeRegisteredAsync()))(exchange);
                if (exchange.Closed)
                {
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            // Listener disposed.
        }
        finally
        {
            await output.CompleteAsync();
            await input.CompleteAsync();
        }
    }

    private void SignalArticleCommand()
    {
        List<TaskCompletionSource>? ready = null;
        lock (_gate)
        {
            _articleCommands++;
            for (var i = _commandWaiters.Count - 1; i >= 0; i--)
            {
                if (_articleCommands >= _commandWaiters[i].Count)
                {
                    (ready ??= []).Add(_commandWaiters[i].Signal);
                    _commandWaiters.RemoveAt(i);
                }
            }
        }

        ready?.ForEach(static signal => signal.TrySetResult());
    }

    private static async Task<string?> ReadLineAsync(PipeReader reader, CancellationToken cancellationToken)
    {
        while (true)
        {
            var result = await reader.ReadAsync(cancellationToken);
            var buffer = result.Buffer;
            var lf = buffer.PositionOf((byte)'\n');
            if (lf is { } position)
            {
                var line = Encoding.ASCII.GetString(buffer.Slice(0, position).ToArray()).TrimEnd('\r');
                reader.AdvanceTo(buffer.GetPosition(1, position));
                return line;
            }

            if (result.IsCompleted)
            {
                reader.AdvanceTo(buffer.End);
                return null;
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
        }
    }

    /// <summary>One ARTICLE command on one scripted connection.</summary>
    internal sealed class ScriptedExchange(ScriptedCacheListener listener, int connection, PipeWriter output)
    {
        public int Connection { get; } = connection;

        public string MessageId { get; set; } = string.Empty;

        public bool Closed { get; private set; }

        public CancellationToken Stopping => listener.Stopping;

        public async Task WriteAsync(ReadOnlyMemory<byte> bytes)
        {
            var chunk = Math.Max(1, listener.WriteChunkSize);
            for (var offset = 0; offset < bytes.Length; offset += chunk)
            {
                var slice = bytes.Slice(offset, Math.Min(chunk, bytes.Length - offset));
                await output.WriteAsync(slice, listener.Stopping);
            }
        }

        public Task WriteAsync(string ascii) => WriteAsync(Encoding.ASCII.GetBytes(ascii));

        /// <summary>Writes <c>220</c>, the listener wire image, and the terminator in one logical response.</summary>
        public Task ServeAsync(ArticleRecord record, string trailing = "")
        {
            byte[] response =
            [
                .. Encoding.ASCII.GetBytes("220 0 " + MessageId + " article follows\r\n"),
                .. ListenerWireImage(record),
                .. ".\r\n"u8,
                .. Encoding.ASCII.GetBytes(trailing),
            ];
            return WriteAsync(response);
        }

        public Task ServeRegisteredAsync() =>
            listener.TryGetArticle(MessageId, out var record)
                ? ServeAsync(record)
                : WriteAsync("430 No Such Article Found\r\n");

        /// <summary>Ends the connection after the handler returns (the client then reads EOF).</summary>
        public void Close() => Closed = true;

        /// <summary>Holds the response open until the listener is disposed.</summary>
        public Task HoldAsync() => Task.Delay(Timeout.Infinite, listener.Stopping);
    }

    /// <summary>Client side of a pipe pair. Dispose completes both pipe ends (the listener then sees EOF).</summary>
    private sealed class DuplexPipeStream(PipeReader reader, PipeWriter writer) : Stream
    {
        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => true;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var result = await reader.ReadAsync(cancellationToken);
            if (result.Buffer.IsEmpty && result.IsCompleted)
            {
                reader.AdvanceTo(result.Buffer.End);
                return 0;
            }

            var length = (int)Math.Min(buffer.Length, result.Buffer.Length);
            result.Buffer.Slice(0, length).CopyTo(buffer.Span);
            reader.AdvanceTo(result.Buffer.GetPosition(length));
            return length;
        }

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var flushed = await writer.WriteAsync(buffer, cancellationToken);
            if (flushed.IsCompleted)
            {
                throw new IOException("Listener closed the connection.");
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                writer.Complete();
                reader.Complete();
            }

            base.Dispose(disposing);
        }
    }
}
