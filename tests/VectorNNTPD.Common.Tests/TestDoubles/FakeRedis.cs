using System.Collections.Concurrent;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Redis;

namespace VectorNNTPD.Common.Tests.TestDoubles
{
    /// <summary>In-memory Redis connection factory for offline Common tests.</summary>
    internal sealed class FakeRedisConnectionFactory : IRedisConnectionFactory
    {
        /// <summary>Gets the number of connect attempts.</summary>
        public int ConnectCount { get; private set; }

        /// <summary>Gets or sets an exception thrown by connect.</summary>
        public Exception? ConnectException { get; set; }

        /// <summary>Gets the last created connection.</summary>
        public FakeRedisConnection? LastConnection { get; private set; }

        /// <inheritdoc />
        public Task<IRedisConnection> ConnectAsync(RedisOptions options, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(options);
            cancellationToken.ThrowIfCancellationRequested();
            if (ConnectException is not null)
            {
                throw ConnectException;
            }

            ConnectCount++;
            LastConnection = new FakeRedisConnection();
            return Task.FromResult<IRedisConnection>(LastConnection);
        }
    }

    /// <summary>In-memory Redis connection wrapping one database.</summary>
    internal sealed class FakeRedisConnection : IRedisConnection
    {
        /// <summary>Gets the in-memory database.</summary>
        public FakeRedisDatabase Database { get; } = new();

        /// <summary>Gets the number of dispose calls.</summary>
        public int DisposeCount { get; private set; }

        /// <inheritdoc />
        public IRedisDatabase GetDatabase() => Database;

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>In-memory Redis database with optional failure and block injection.</summary>
    internal sealed class FakeRedisDatabase : IRedisDatabase
    {
        private readonly ConcurrentDictionary<string, (byte[] Value, DateTimeOffset Expiry)> _keys =
            new(StringComparer.Ordinal);

        /// <summary>Gets the number of PING calls.</summary>
        public int PingCount { get; private set; }

        /// <summary>Gets the number of GET calls.</summary>
        public int GetCount { get; private set; }

        /// <summary>Gets the number of SET calls, including failed attempts.</summary>
        public int SetCount { get; private set; }

        /// <summary>Gets the last SET expiry. <see cref="TimeSpan.MaxValue"/> means no expiry.</summary>
        public TimeSpan LastSetExpiry { get; private set; }

        /// <summary>Gets or sets an exception thrown by GET.</summary>
        public Exception? GetException { get; set; }

        /// <summary>Gets or sets an exception thrown by SET.</summary>
        public Exception? SetException { get; set; }

        /// <summary>Gets or sets a gate that SET waits on.</summary>
        public TaskCompletionSource? BlockSet { get; set; }

        /// <summary>Gets a signal completed when SET starts waiting on <see cref="BlockSet"/>.</summary>
        public TaskCompletionSource? SetStarted { get; set; }

        /// <inheritdoc />
        public Task<TimeSpan> PingAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            PingCount++;
            return Task.FromResult(TimeSpan.FromMilliseconds(1));
        }

        /// <inheritdoc />
        public ValueTask<bool> KeyExistsAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(TryGet(key, out _));
        }

        /// <inheritdoc />
        public ValueTask<byte[]?> GetAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            GetCount++;
            if (GetException is not null)
            {
                return ValueTask.FromException<byte[]?>(GetException);
            }

            return ValueTask.FromResult(TryGet(key, out var value) ? value : null);
        }

        /// <inheritdoc />
        public ValueTask SetAsync(
            ReadOnlyMemory<byte> key,
            ReadOnlyMemory<byte> value,
            CancellationToken cancellationToken = default) =>
            SetAsync(key, value, TimeSpan.MaxValue, cancellationToken);

        /// <inheritdoc />
        public async ValueTask SetAsync(
            ReadOnlyMemory<byte> key,
            ReadOnlyMemory<byte> value,
            TimeSpan expiry,
            CancellationToken cancellationToken = default)
        {
            SetStarted?.TrySetResult();
            if (BlockSet is not null)
            {
                await BlockSet.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
            SetCount++;
            if (SetException is not null)
            {
                throw SetException;
            }

            LastSetExpiry = expiry;
            var expiresAt = expiry == TimeSpan.MaxValue
                ? DateTimeOffset.MaxValue
                : DateTimeOffset.UtcNow.Add(expiry);
            _keys[ToKey(key)] = (value.ToArray(), expiresAt);
        }

        /// <inheritdoc />
        public ValueTask<bool> KeyDeleteAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(_keys.TryRemove(ToKey(key), out _));
        }

        /// <inheritdoc />
        public ValueTask<long> ScriptEvaluateAsync(
            string script,
            ReadOnlyMemory<byte>[] keys,
            ReadOnlyMemory<byte>[] values,
            CancellationToken cancellationToken = default)
        {
            ArgumentException.ThrowIfNullOrEmpty(script);
            return ValueTask.FromResult(0L);
        }

        /// <summary>Removes a key immediately, simulating expiry.</summary>
        public void Expire(ReadOnlyMemory<byte> key) => _keys.TryRemove(ToKey(key), out _);

        private bool TryGet(ReadOnlyMemory<byte> key, out byte[]? value)
        {
            value = null;
            var name = ToKey(key);
            if (!_keys.TryGetValue(name, out var entry))
            {
                return false;
            }

            if (entry.Expiry <= DateTimeOffset.UtcNow)
            {
                _keys.TryRemove(name, out _);
                return false;
            }

            value = entry.Value;
            return true;
        }

        private static string ToKey(ReadOnlyMemory<byte> key) => Convert.ToHexString(key.Span);
    }

    /// <summary>Direct <see cref="IRedisService"/> double that always grants operations.</summary>
    internal sealed class FakeRedisService : IRedisService
    {
        /// <summary>Gets the in-memory database.</summary>
        public FakeRedisDatabase Database { get; } = new();

        /// <inheritdoc />
        IRedisDatabase IRedisService.Database => Database;

        /// <inheritdoc />
        public bool IsUnavailable { get; set; }

        /// <inheritdoc />
        public bool TryBeginOperation(out bool isRecoveryProbe)
        {
            isRecoveryProbe = false;
            return !IsUnavailable;
        }

        /// <inheritdoc />
        public void CompleteOperation(bool isRecoveryProbe, bool succeeded, Exception? exception = null)
        {
            if (!succeeded)
            {
                IsUnavailable = true;
            }
        }

        /// <inheritdoc />
        public void AbandonOperation(bool isRecoveryProbe)
        {
        }

        /// <inheritdoc />
        public ValueTask<bool> KeyExistsAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default) =>
            Database.KeyExistsAsync(key, cancellationToken);

        /// <inheritdoc />
        public ValueTask<byte[]?> GetAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default) =>
            Database.GetAsync(key, cancellationToken);

        /// <inheritdoc />
        public ValueTask SetAsync(
            ReadOnlyMemory<byte> key,
            ReadOnlyMemory<byte> value,
            CancellationToken cancellationToken = default) =>
            Database.SetAsync(key, value, cancellationToken);

        /// <inheritdoc />
        public ValueTask SetAsync(
            ReadOnlyMemory<byte> key,
            ReadOnlyMemory<byte> value,
            TimeSpan expiry,
            CancellationToken cancellationToken = default) =>
            Database.SetAsync(key, value, expiry, cancellationToken);

        /// <inheritdoc />
        public ValueTask<bool> KeyDeleteAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default) =>
            Database.KeyDeleteAsync(key, cancellationToken);
    }
}
