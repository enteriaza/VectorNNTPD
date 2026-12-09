using Microsoft.Extensions.Options;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Messaging.RabbitMq
{
    /// <summary>
    /// Publishes MySQL shared RabbitMQ settings onto the process-wide options accessor.
    /// </summary>
    internal static class RabbitMqSharedOptionsPublication
    {
        /// <summary>
        /// Builds a complete candidate from <paramref name="shared"/> and publishes it atomically when possible.
        /// </summary>
        /// <param name="accessor">Live options accessor (store in production; <see cref="Options.Create{TOptions}"/> in some tests).</param>
        /// <param name="shared">Validated MySQL shared-configuration snapshot.</param>
        /// <returns>The options reference now visible through <paramref name="accessor"/>.</returns>
        /// <exception cref="ArgumentNullException">An argument is null.</exception>
        /// <exception cref="InvalidOperationException">A full MySQL candidate fails validation.</exception>
        /// <remarks>
        /// When <paramref name="accessor"/> is <see cref="RabbitMqSharedOptionsStore"/>, never mutates a
        /// previously published instance: a new candidate is exchanged. Credential-only snapshots
        /// (HostsCsv null) clone the previous reference and replace username/password only.
        /// Test doubles that are not the store keep in-place <see cref="NntpSharedConfiguration.CopyRabbitMqCredentialsTo"/> semantics.
        /// </remarks>
        internal static RabbitMqOptions PublishFromShared(
            IOptions<RabbitMqOptions> accessor,
            NntpSharedConfiguration shared)
        {
            ArgumentNullException.ThrowIfNull(accessor);
            // shared is a readonly struct — do not ThrowIfNull.

            if (accessor is RabbitMqSharedOptionsStore store)
            {
                if (shared.RabbitMqConnectivity.HostsCsv is not null)
                {
                    var candidate = shared.CreateRabbitMqOptions();
                    EnsureCandidateValid(candidate);
                    store.Publish(candidate, mysqlPublished: true);
                    return candidate;
                }

                var credentialsOnly = shared.CreateCredentialUpdatedRabbitMqOptions(store.Value);
                store.Publish(credentialsOnly, mysqlPublished: store.IsMysqlPublished);
                return credentialsOnly;
            }

            var rabbit = accessor.Value;
            shared.CopyRabbitMqCredentialsTo(rabbit);
            return rabbit;
        }

        /// <summary>Validates a publication candidate before atomic exchange.</summary>
        /// <param name="candidate">Complete options graph.</param>
        /// <exception cref="InvalidOperationException">Validation failed.</exception>
        private static void EnsureCandidateValid(RabbitMqOptions candidate)
        {
            var failures = new List<string>();
            RabbitMqOptionsValidator.ValidateConnection(candidate, failures);
            RabbitMqOptionsValidator.ValidateOptionalManagement(candidate, failures);
            if (failures.Count > 0)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig RabbitMQ settings failed validation: " + string.Join(' ', failures));
            }
        }
    }
}
