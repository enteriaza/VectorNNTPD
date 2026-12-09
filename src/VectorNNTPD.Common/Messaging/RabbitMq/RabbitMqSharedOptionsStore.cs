using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Options;

namespace VectorNNTPD.Common.Messaging.RabbitMq
{
    /// <summary>
    /// Process-wide MySQL-exclusive RabbitMQ options with atomic publication of complete snapshots.
    /// </summary>
    /// <remarks>
    /// Published <see cref="RabbitMqOptions"/> instances must not be mutated after
    /// <see cref="Publish"/>. Writers build a new candidate, validate it, then exchange the
    /// reference. Readers capture <see cref="IOptions{TOptions}.Value"/> once per operation and
    /// use that reference for the whole operation so they never observe a hybrid generation.
    /// Bootstrap Placeholder is not <see cref="IsMysqlPublished"/>.
    /// </remarks>
    internal sealed class RabbitMqSharedOptionsStore : IOptions<RabbitMqOptions>
    {
        /// <summary>Current published state. Replaced only via <see cref="Publish"/>.</summary>
        private PublishedState _state;

        /// <summary>Creates a store seeded with the exclusive Placeholder options (not MySQL-published).</summary>
        /// <param name="bootstrap">Fully populated Placeholder candidate. Becomes the first published reference.</param>
        /// <exception cref="ArgumentNullException"><paramref name="bootstrap"/> is null.</exception>
        internal RabbitMqSharedOptionsStore(RabbitMqOptions bootstrap)
        {
            ArgumentNullException.ThrowIfNull(bootstrap);
            _state = new PublishedState(bootstrap, IsMysqlPublished: false);
        }

        /// <inheritdoc />
        public RabbitMqOptions Value => Volatile.Read(ref _state).Options;

        /// <summary>
        /// Whether the current reference came from a successful MySQL shared-config publish with connectivity.
        /// </summary>
        /// <remarks>Bootstrap Placeholder is <see langword="false"/> until the first full MySQL publish.</remarks>
        internal bool IsMysqlPublished => Volatile.Read(ref _state).IsMysqlPublished;

        /// <summary>
        /// Atomically replaces the published options with a validated candidate.
        /// </summary>
        /// <param name="candidate">
        /// Complete options instance that will not be mutated after this call. Callers must not retain
        /// a mutable alias used for further field writes.
        /// </param>
        /// <param name="mysqlPublished">
        /// <see langword="true"/> when <paramref name="candidate"/> was built from MySQL connectivity columns.
        /// </param>
        /// <returns>The previously published options reference.</returns>
        /// <exception cref="ArgumentNullException"><paramref name="candidate"/> is null.</exception>
        internal RabbitMqOptions Publish(RabbitMqOptions candidate, bool mysqlPublished)
        {
            ArgumentNullException.ThrowIfNull(candidate);
            var previous = Interlocked.Exchange(ref _state, new PublishedState(candidate, mysqlPublished));
            return previous.Options;
        }

        /// <summary>
        /// Captures the current options and MySQL-published flag as one atomic state read.
        /// </summary>
        /// <param name="options">Current options reference.</param>
        /// <param name="mysqlPublished">Whether that reference is MySQL-published.</param>
        internal void Capture([NotNull] out RabbitMqOptions options, out bool mysqlPublished)
        {
            var state = Volatile.Read(ref _state);
            options = state.Options;
            mysqlPublished = state.IsMysqlPublished;
        }

        /// <summary>One published generation of RabbitMQ options.</summary>
        /// <param name="Options">Immutable-after-publish options reference.</param>
        /// <param name="IsMysqlPublished">Whether Options came from MySQL connectivity publish.</param>
        private sealed record PublishedState(RabbitMqOptions Options, bool IsMysqlPublished);
    }
}
