using VectorNNTPD.Common.Redis;

namespace VectorNNTPD.NumberingService.Tests.TestDoubles
{
    /// <summary>In-memory Redis service used by NumberingService heartbeat tests.</summary>
    internal sealed class FakeRedisService : IRedisService
    {
        /// <summary>Stored values and expiries keyed by uppercase hex of the Redis key bytes.</summary>
        private readonly Dictionary<string, (byte[] Value, TimeSpan Expiry)> _keys = new(StringComparer.Ordinal);

        /// <summary>Gets the number of SET calls, including failed attempts.</summary>
        public int SetCount { get; private set; }

        /// <summary>Gets the last SET expiry.</summary>
        public TimeSpan LastSetExpiry { get; private set; }

        /// <summary>Gets or sets whether the next SET fails.</summary>
        public Exception? SetException { get; set; }

        /// <summary>Gets or sets whether cooldown rejects new operations.</summary>
        public bool IsUnavailable { get; set; }

        /// <summary>Gets a gate that SET waits on.</summary>
        public TaskCompletionSource? BlockSet { get; set; }

        /// <summary>Gets a signal completed when SET starts waiting on <see cref="BlockSet"/>.</summary>
        public TaskCompletionSource? SetStarted { get; set; }

        /// <inheritdoc />
        public IRedisDatabase Database => throw new NotSupportedException("Heartbeat tests use IRedisService operations.");

        /// <inheritdoc />
        public bool TryBeginOperation(out bool isRecoveryProbe)
        {
            isRecoveryProbe = false;
            return !IsUnavailable;
        }

        /// <inheritdoc />
        /// <remarks>A failed completion marks the fake unavailable so later operations enter cooldown.</remarks>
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
        public ValueTask<bool> KeyExistsAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(_keys.ContainsKey(ToKey(key)));
        }

        /// <inheritdoc />
        public ValueTask<byte[]?> GetAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(_keys.TryGetValue(ToKey(key), out var entry) ? entry.Value : null);
        }

        /// <inheritdoc />
        public ValueTask SetAsync(
            ReadOnlyMemory<byte> key,
            ReadOnlyMemory<byte> value,
            CancellationToken cancellationToken = default) =>
            SetAsync(key, value, TimeSpan.MaxValue, cancellationToken);

        /// <inheritdoc />
        /// <remarks>
        /// Completes <see cref="SetStarted"/>, waits on <see cref="BlockSet"/> when set, then either
        /// throws <see cref="SetException"/> or stores the value. Failed SETs increment <see cref="SetCount"/>.
        /// </remarks>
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
            _keys[ToKey(key)] = (value.ToArray(), expiry);
        }

        /// <inheritdoc />
        public ValueTask<bool> KeyDeleteAsync(ReadOnlyMemory<byte> key, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(_keys.Remove(ToKey(key)));
        }

        /// <summary>Returns the stored value for <paramref name="key"/>, or <see langword="null"/>.</summary>
        /// <param name="key">Redis key bytes.</param>
        /// <returns>The stored value, or <see langword="null"/> when the key is absent.</returns>
        public byte[]? GetStored(ReadOnlyMemory<byte> key) =>
            _keys.TryGetValue(ToKey(key), out var entry) ? entry.Value : null;

        /// <summary>Encodes Redis key bytes as uppercase hex for dictionary lookup.</summary>
        /// <param name="key">Redis key bytes.</param>
        /// <returns>Hex string key.</returns>
        private static string ToKey(ReadOnlyMemory<byte> key) => Convert.ToHexString(key.Span);
    }
}
