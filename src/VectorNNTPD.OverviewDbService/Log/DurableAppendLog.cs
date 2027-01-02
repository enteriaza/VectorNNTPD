using System.Threading.Channels;
using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>
    /// Single-writer durable append log for one partition.
    /// </summary>
    /// <remarks>
    /// A successful <see cref="AppendAsync"/> means the covering flush of the segment file completed.
    /// The writer assigns <see cref="LogPayload.LogSeq"/> locally.
    /// Cancellation before the record is accepted leaves the record unwritten.
    /// Cancellation after acceptance does not cancel the commit; the caller still observes the durable outcome.
    /// Open acquires an exclusive <see cref="ExclusiveWriterLock"/> before recovery so a second process
    /// cannot scan, truncate, or append the same log directory.
    /// </remarks>
    public sealed class DurableAppendLog : IAsyncDisposable
    {
        private readonly AppendLogOptions _options;
        private readonly Channel<PendingAppend> _channel;
        private readonly Task _writer;
        private readonly object _gate = new();
        private readonly List<LogFrameLocator> _locators;
        private readonly ExclusiveWriterLock _writerLock;
        private FileStream? _stream;
        private ulong _segmentId;
        private ulong _nextLogSeq;
        private long _segmentBytes;
        private Exception? _failure;
        private bool _closed;

        private DurableAppendLog(
            AppendLogOptions options,
            List<LogFrameLocator> locators,
            FileStream stream,
            ulong segmentId,
            ulong nextLogSeq,
            long segmentBytes,
            ExclusiveWriterLock writerLock)
        {
            _options = options;
            _locators = locators;
            _stream = stream;
            _segmentId = segmentId;
            _nextLogSeq = nextLogSeq;
            _segmentBytes = segmentBytes;
            _writerLock = writerLock;
            _channel = Channel.CreateUnbounded<PendingAppend>(new UnboundedChannelOptions
            {
                SingleReader = true,
                SingleWriter = false,
            });
            _writer = Task.Run(WriterLoopAsync);
        }

        /// <summary>Replays the records recovered or appended by this open log.</summary>
        /// <remarks>
        /// Payloads are loaded from disk on each access. The open log retains frame locators, not overview fields.
        /// </remarks>
        public IReadOnlyList<LogPayload> RecoveredRecords
        {
            get
            {
                LogFrameLocator[] locators;
                lock (_gate)
                {
                    locators = [.. _locators];
                }

                var records = new LogPayload[locators.Length];
                for (var i = 0; i < locators.Length; i++)
                {
                    records[i] = ReadLocator(locators[i]);
                }

                return records;
            }
        }

        /// <summary>Number of recovered or appended frames.</summary>
        public int RecordCount
        {
            get
            {
                lock (_gate)
                {
                    return _locators.Count;
                }
            }
        }

        /// <summary>Next log sequence the writer will assign.</summary>
        public ulong NextLogSequence
        {
            get
            {
                lock (_gate)
                {
                    return _nextLogSeq;
                }
            }
        }

        /// <summary>
        /// Opens or creates the partition log, recovers segments, and starts the writer.
        /// </summary>
        /// <param name="options">Log configuration.</param>
        /// <returns>The opened log.</returns>
        /// <exception cref="AppendLogException">
        /// Thrown when exclusive writer ownership cannot be established, or when recovery fails closed.
        /// </exception>
        /// <remarks>
        /// Exclusive ownership is acquired on <c>writer.ovlk</c> before any segment is recovered or created.
        /// </remarks>
        public static Task<DurableAppendLog> OpenAsync(AppendLogOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            if (options.MaxPendingRecords < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "MaxPendingRecords must be at least 1.");
            }

            if (options.MaxSegmentBytes < OverviewDbLimits.LogHeaderBytes + OverviewDbLimits.LogFramePrefixBytes + 47)
            {
                throw new ArgumentOutOfRangeException(nameof(options), "MaxSegmentBytes is smaller than one header and one minimum frame.");
            }

            Directory.CreateDirectory(options.Directory);
            ExclusiveWriterLock writerLock;
            try
            {
                writerLock = ExclusiveWriterLock.Acquire(options.Directory);
            }
            catch (IOException ex)
            {
                throw new AppendLogException("Exclusive log writer ownership could not be established. Open fails closed.", ex);
            }

            try
            {
                var segments = ListSegments(options.Directory);
                var locators = new List<LogFrameLocator>();
                ulong nextSeq = 1;
                ulong segmentId = 1;
                long segmentBytes = OverviewDbLimits.LogHeaderBytes;

                if (segments.Count == 0)
                {
                    CreateSegment(options, 1, 1);
                }
                else
                {
                    for (var i = 0; i < segments.Count; i++)
                    {
                        var expectedId = segments[0].Id + (ulong)i;
                        if (segments[i].Id != expectedId)
                        {
                            throw new AppendLogException($"Segment identity gap: expected {expectedId}, found {segments[i].Id}.");
                        }

                        var recovered = SegmentRecovery.Recover(
                            segments[i].Path,
                            options.PartitionId,
                            segments[i].Id,
                            allowTornTail: i == segments.Count - 1,
                            options.Storage);
                        if (i > 0 && recovered.Header.FirstLogSeq != nextSeq)
                        {
                            throw new AppendLogException($"Segment {segments[i].Id} first_log_seq {recovered.Header.FirstLogSeq} does not follow {nextSeq}.");
                        }

                        for (var r = 0; r < recovered.Records.Length; r++)
                        {
                            locators.Add(new LogFrameLocator(recovered.Records[r].LogSeq, segments[i].Id, recovered.FrameOffsets[r], recovered.FrameLengths[r]));
                        }

                        nextSeq = recovered.NextLogSeq;
                        segmentId = segments[i].Id;
                        segmentBytes = recovered.ValidLength;
                    }
                }

                var path = Path.Combine(options.Directory, SegmentRecovery.FileName(segmentId));
                var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                stream.Position = segmentBytes;
                var log = new DurableAppendLog(options, locators, stream, segmentId, nextSeq, segmentBytes, writerLock);
                return Task.FromResult(log);
            }
            catch
            {
                writerLock.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Appends one expanded catalogue record and completes only after durable commit.
        /// </summary>
        /// <param name="payload">Record fields. The writer assigns <see cref="LogPayload.LogSeq"/>.</param>
        /// <param name="cancellationToken">Cancels only until the writer accepts the record.</param>
        /// <returns>The assigned log sequence and segment.</returns>
        public async ValueTask<AppendReceipt> AppendAsync(LogPayload payload, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(payload);
            cancellationToken.ThrowIfCancellationRequested();
            ThrowIfUnavailable();

            var pending = new PendingAppend(payload);
            if (!_channel.Writer.TryWrite(pending))
            {
                ThrowIfUnavailable();
                throw new AppendLogException("The append log is closed.");
            }

            return await pending.Completion.Task.ConfigureAwait(false);
        }

        /// <summary>Reads every valid record from disk in log order.</summary>
        /// <returns>Deterministic replay of the partition log.</returns>
        public IReadOnlyList<LogPayload> ReplayFromDisk()
        {
            var records = new List<LogPayload>();
            foreach (var segment in ListSegments(_options.Directory))
            {
                var recovered = SegmentRecovery.Recover(segment.Path, _options.PartitionId, segment.Id, allowTornTail: false, _options.Storage);
                records.AddRange(recovered.Records);
            }

            return records;
        }

        /// <summary>
        /// Reads one durable frame by log sequence.
        /// </summary>
        /// <param name="logSeq">Assigned log sequence.</param>
        /// <param name="payload">Decoded payload on success.</param>
        /// <returns><see langword="true"/> when the frame exists.</returns>
        public bool TryRead(ulong logSeq, out LogPayload? payload)
        {
            payload = null;
            if (logSeq == 0)
            {
                return false;
            }

            LogFrameLocator locator;
            lock (_gate)
            {
                if (logSeq > (ulong)_locators.Count)
                {
                    return false;
                }

                locator = _locators[(int)logSeq - 1];
                if (locator.LogSeq != logSeq)
                {
                    return false;
                }
            }

            payload = ReadLocator(locator);
            return true;
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            lock (_gate)
            {
                if (_closed)
                {
                    return;
                }

                _closed = true;
            }

            _channel.Writer.TryComplete();
            await _writer.ConfigureAwait(false);
            if (_stream is not null)
            {
                await _stream.DisposeAsync().ConfigureAwait(false);
                _stream = null;
            }

            _writerLock.Dispose();
        }

        private async Task WriterLoopAsync()
        {
            var batch = new List<PendingAppend>();
            try
            {
                while (await _channel.Reader.WaitToReadAsync().ConfigureAwait(false))
                {
                    batch.Clear();
                    if (!_channel.Reader.TryRead(out var first))
                    {
                        continue;
                    }

                    batch.Add(first);
                    await FillBatchAsync(batch).ConfigureAwait(false);
                    Commit(batch);
                    batch.Clear();
                }
            }
            catch (Exception ex)
            {
                Fail(ex, batch);
                while (_channel.Reader.TryRead(out var leftover))
                {
                    leftover.Completion.TrySetException(Wrap(ex));
                }
            }
        }

        private async Task FillBatchAsync(List<PendingAppend> batch)
        {
            if (_options.MaxPendingRecords == 1)
            {
                return;
            }

            while (batch.Count < _options.MaxPendingRecords && _channel.Reader.TryRead(out var queued))
            {
                batch.Add(queued);
            }

            if (_options.CommitInterval <= TimeSpan.Zero || batch.Count >= _options.MaxPendingRecords)
            {
                return;
            }

            using var interval = new CancellationTokenSource();
            var delay = _options.Clock.DelayAsync(_options.CommitInterval, interval.Token);
            while (batch.Count < _options.MaxPendingRecords)
            {
                if (_channel.Reader.TryRead(out var next))
                {
                    batch.Add(next);
                    continue;
                }

                var read = _channel.Reader.WaitToReadAsync().AsTask();
                var completed = await Task.WhenAny(read, delay).ConfigureAwait(false);
                if (completed == delay)
                {
                    break;
                }

                if (!await read.ConfigureAwait(false))
                {
                    break;
                }
            }

            interval.Cancel();
            try
            {
                await delay.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        private void Commit(List<PendingAppend> batch)
        {
            if (batch.Count == 0)
            {
                return;
            }

            ThrowIfFailed();
            ThrowIfWriterLockLost();
            var receipts = new AppendReceipt[batch.Count];
            var wrote = false;
            for (var i = 0; i < batch.Count; i++)
            {
                receipts[i] = WriteOne(batch[i], out var appended);
                wrote |= appended;
            }

            if (wrote)
            {
                _options.Storage.FlushFile(_stream!);
            }

            for (var i = 0; i < batch.Count; i++)
            {
                batch[i].Completion.TrySetResult(receipts[i]);
            }
        }

        private AppendReceipt WriteOne(PendingAppend pending, out bool appended)
        {
            appended = false;
            var assigned = WithSeq(pending.Payload, _nextLogSeq);
            var sizeError = LogCodec.GetFrameSize(assigned, out var frameBytes);
            if (sizeError != ContractError.None)
            {
                throw new AppendLogException($"Append rejected before write: {sizeError}.");
            }

            if (_segmentBytes > OverviewDbLimits.LogHeaderBytes
                && _segmentBytes + frameBytes > _options.MaxSegmentBytes)
            {
                Rollover();
            }

            if (_segmentBytes + frameBytes > _options.MaxSegmentBytes)
            {
                throw new AppendLogException("A single frame exceeds MaxSegmentBytes.");
            }

            var frame = new byte[frameBytes];
            var encodeError = LogCodec.TryEncodeFrame(assigned, frame, out _);
            if (encodeError != ContractError.None)
            {
                throw new AppendLogException($"Frame encode failed: {encodeError}.");
            }

            var frameOffset = _segmentBytes;
            _stream!.Write(frame);
            _segmentBytes += frameBytes;
            var receipt = new AppendReceipt(_nextLogSeq, _segmentId);
            if (_nextLogSeq == ulong.MaxValue)
            {
                throw new AppendLogException("Log sequence overflow.");
            }

            lock (_gate)
            {
                _nextLogSeq++;
                _locators.Add(new LogFrameLocator(receipt.LogSeq, receipt.SegmentId, frameOffset, frameBytes));
            }

            appended = true;
            return receipt;
        }

        private void Rollover()
        {
            _options.Storage.FlushFile(_stream!);
            _stream!.Dispose();
            _segmentId++;
            CreateSegment(_options, _segmentId, _nextLogSeq);
            var path = Path.Combine(_options.Directory, SegmentRecovery.FileName(_segmentId));
            _stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
            _stream.Position = OverviewDbLimits.LogHeaderBytes;
            _segmentBytes = OverviewDbLimits.LogHeaderBytes;
        }

        private static void CreateSegment(AppendLogOptions options, ulong segmentId, ulong firstLogSeq)
        {
            var path = Path.Combine(options.Directory, SegmentRecovery.FileName(segmentId));
            var header = new byte[OverviewDbLimits.LogHeaderBytes];
            var error = LogCodec.TryEncodeHeader(
                new LogSegmentHeader
                {
                    PartitionId = options.PartitionId,
                    SegmentId = segmentId,
                    FirstLogSeq = firstLogSeq,
                    CreatedUnix = (ulong)DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                },
                header);
            if (error != ContractError.None)
            {
                throw new AppendLogException($"Unable to encode segment header: {error}.");
            }

            using (var stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                stream.Write(header);
                options.Storage.FlushFile(stream);
            }

            options.Storage.FlushDirectory(options.Directory);
        }

        private static List<(ulong Id, string Path)> ListSegments(string directory)
        {
            var list = new List<(ulong Id, string Path)>();
            foreach (var path in Directory.GetFiles(directory, "*.ovlg"))
            {
                var name = Path.GetFileNameWithoutExtension(path);
                if (name.Length == 16 && ulong.TryParse(name, System.Globalization.NumberStyles.HexNumber, null, out var id))
                {
                    list.Add((id, path));
                }
            }

            list.Sort((left, right) => left.Id.CompareTo(right.Id));
            return list;
        }

        private LogPayload ReadLocator(LogFrameLocator locator)
        {
            var path = Path.Combine(_options.Directory, SegmentRecovery.FileName(locator.SegmentId));
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            if (locator.Offset < OverviewDbLimits.LogHeaderBytes || locator.FrameLength < OverviewDbLimits.LogFramePrefixBytes)
            {
                throw new AppendLogException($"Log sequence {locator.LogSeq} has an invalid frame locator.");
            }

            if (locator.Offset + locator.FrameLength > stream.Length)
            {
                throw new AppendLogException($"Log sequence {locator.LogSeq} extends past the end of '{path}'.");
            }

            stream.Position = locator.Offset;
            var frame = new byte[locator.FrameLength];
            var read = 0;
            while (read < frame.Length)
            {
                var n = stream.Read(frame.AsSpan(read));
                if (n == 0)
                {
                    throw new AppendLogException($"Log sequence {locator.LogSeq} could not be read from '{path}'.");
                }

                read += n;
            }

            var error = LogCodec.TryDecodeFrame(frame, out var payload, out _);
            if (error != ContractError.None || payload is null || payload.LogSeq != locator.LogSeq)
            {
                throw new AppendLogException($"Log sequence {locator.LogSeq} failed validation: {error}.");
            }

            return payload;
        }

        private static LogPayload WithSeq(LogPayload payload, ulong logSeq) =>
            new()
            {
                SourceKind = payload.SourceKind,
                DateMode = payload.DateMode,
                LogSeq = logSeq,
                GroupId = payload.GroupId,
                CanonicalUtc = payload.CanonicalUtc,
                Bytes = payload.Bytes,
                Lines = payload.Lines,
                Subject = payload.Subject,
                From = payload.From,
                MessageId = payload.MessageId,
                References = payload.References,
                DateRaw = payload.DateRaw,
            };

        private void Fail(Exception error, List<PendingAppend> batch)
        {
            _failure = Wrap(error);
            foreach (var pending in batch)
            {
                pending.Completion.TrySetException(_failure);
            }
        }

        private void ThrowIfUnavailable()
        {
            ThrowIfFailed();
            ThrowIfWriterLockLost();
            lock (_gate)
            {
                if (_closed)
                {
                    throw new AppendLogException("The append log is closed.");
                }
            }
        }

        private void ThrowIfWriterLockLost()
        {
            try
            {
                _writerLock.ThrowIfNotHeld();
            }
            catch (IOException ex)
            {
                throw new AppendLogException("Exclusive log writer ownership has been lost. Writes fail closed.", ex);
            }
        }

        private void ThrowIfFailed()
        {
            if (_failure is not null)
            {
                throw new AppendLogException("The append log writer has failed and must be reopened.", _failure);
            }
        }

        private static Exception Wrap(Exception error) =>
            error as AppendLogException ?? new AppendLogException("The append log writer failed.", error);

        private sealed class PendingAppend
        {
            public PendingAppend(LogPayload payload)
            {
                Payload = payload;
                Completion = new TaskCompletionSource<AppendReceipt>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            public LogPayload Payload { get; }

            public TaskCompletionSource<AppendReceipt> Completion { get; }
        }

        /// <summary>Disk locator for one durable log frame.</summary>
        /// <param name="LogSeq">Assigned log sequence.</param>
        /// <param name="SegmentId">Segment that holds the frame.</param>
        /// <param name="Offset">Byte offset of the frame.</param>
        /// <param name="FrameLength">Frame length in bytes.</param>
        private readonly record struct LogFrameLocator(ulong LogSeq, ulong SegmentId, long Offset, int FrameLength);
    }
}
