using System.Globalization;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.NumberingService.Configuration
{
    /// <summary>
    /// Optional NumberingService RabbitMQ endpoint override for a dedicated development broker.
    /// Production continues to publish MySQL <c>nntpsharedconfig</c> when these variables are unset.
    /// </summary>
    internal static class NumberingRabbitMqEnvironment
    {
        /// <summary>Broker host. When unset, MySQL shared RabbitMQ settings remain authoritative.</summary>
        internal const string HostVariable = "VECTORNNTP_NUMBERING_RABBITMQ_HOST";

        /// <summary>Broker AMQP port. Required when <see cref="HostVariable"/> is set.</summary>
        internal const string PortVariable = "VECTORNNTP_NUMBERING_RABBITMQ_PORT";

        /// <summary>AMQP virtual host. Required when <see cref="HostVariable"/> is set.</summary>
        internal const string VirtualHostVariable = "VECTORNNTP_NUMBERING_RABBITMQ_VHOST";

        /// <summary>Broker username. Required when <see cref="HostVariable"/> is set.</summary>
        internal const string UsernameVariable = "VECTORNNTP_NUMBERING_RABBITMQ_USER";

        /// <summary>Broker password. Required when <see cref="HostVariable"/> is set. Never log.</summary>
        internal const string PasswordVariable = "VECTORNNTP_NUMBERING_RABBITMQ_PASSWORD";

        /// <summary>Optional Management HTTP base URL used by live tests and diagnostics.</summary>
        internal const string ManagementVariable = "VECTORNNTP_NUMBERING_RABBITMQ_MANAGEMENT";

        /// <summary>
        /// Applies the dedicated-broker override onto a MySQL-derived options snapshot when the host variable is set.
        /// </summary>
        /// <param name="mysqlOptions">Complete options published from <c>nntpsharedconfig</c>. Not mutated.</param>
        /// <returns>
        /// <paramref name="mysqlOptions"/> when the override is absent; otherwise a new options graph with
        /// dedicated host, port, virtual host, credentials, TLS disabled, and optional Management URL.
        /// </returns>
        /// <exception cref="ArgumentNullException"><paramref name="mysqlOptions"/> is null.</exception>
        /// <exception cref="InvalidOperationException">The host variable is set and a required companion variable is missing or invalid.</exception>
        internal static RabbitMqOptions ApplyOverride(RabbitMqOptions mysqlOptions)
        {
            ArgumentNullException.ThrowIfNull(mysqlOptions);
            if (!TryRead(out var overrideSettings))
            {
                return mysqlOptions;
            }

            var next = mysqlOptions.DeepClone();
            next.Hosts = [overrideSettings.Host];
            next.Port = overrideSettings.Port;
            next.EnableSsl = false;
            next.VirtualHost = overrideSettings.VirtualHost;
            next.Username = overrideSettings.Username;
            next.Password = overrideSettings.Password;
            if (!string.IsNullOrWhiteSpace(overrideSettings.ManagementBaseUrl))
            {
                next.Management.BaseUrl = overrideSettings.ManagementBaseUrl;
            }

            return next;
        }

        /// <summary>Reads a complete dedicated-broker override from the process environment.</summary>
        /// <param name="settings">Populated override when this method returns <see langword="true"/>.</param>
        /// <returns><see langword="true"/> when <see cref="HostVariable"/> is set.</returns>
        /// <exception cref="InvalidOperationException">The host variable is set and a required companion variable is missing or invalid.</exception>
        /// <remarks>
        /// Companion variables without a host fail closed. An unset host with no companions returns
        /// <see langword="false"/> so MySQL shared settings remain authoritative.
        /// </remarks>
        internal static bool TryRead(out NumberingRabbitMqOverride settings)
        {
            var host = Environment.GetEnvironmentVariable(HostVariable);
            if (string.IsNullOrWhiteSpace(host))
            {
                if (HasAnyCompanionVariable())
                {
                    throw new InvalidOperationException(
                        HostVariable + " is required when any other VECTORNNTP_NUMBERING_RABBITMQ_* variable is set.");
                }

                settings = default;
                return false;
            }

            var portText = Require(PortVariable);
            if (!int.TryParse(portText, NumberStyles.None, CultureInfo.InvariantCulture, out var port) || port is < 1 or > 65535)
            {
                throw new InvalidOperationException(PortVariable + " must be an integer from 1 through 65535.");
            }

            settings = new NumberingRabbitMqOverride(
                host.Trim(),
                port,
                Require(VirtualHostVariable),
                Require(UsernameVariable),
                Require(PasswordVariable),
                NullIfWhiteSpace(Environment.GetEnvironmentVariable(ManagementVariable)));
            return true;
        }

        /// <summary>
        /// Returns true when any dedicated-broker variable other than <see cref="HostVariable"/> is set.
        /// </summary>
        private static bool HasAnyCompanionVariable() =>
            !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(PortVariable))
            || !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(VirtualHostVariable))
            || !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(UsernameVariable))
            || !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(PasswordVariable))
            || !string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(ManagementVariable));

        /// <summary>Reads a required companion variable and trims it.</summary>
        /// <param name="variable">Environment variable name.</param>
        /// <returns>The non-empty trimmed value.</returns>
        /// <exception cref="InvalidOperationException"><paramref name="variable"/> is unset or white space.</exception>
        private static string Require(string variable)
        {
            var value = Environment.GetEnvironmentVariable(variable);
            if (string.IsNullOrWhiteSpace(value))
            {
                throw new InvalidOperationException(variable + " is required when " + HostVariable + " is set.");
            }

            return value.Trim();
        }

        /// <summary>Returns a trimmed value, or <see langword="null"/> when the input is unset or white space.</summary>
        /// <param name="value">Raw environment value.</param>
        /// <returns>Trimmed text, or <see langword="null"/>.</returns>
        private static string? NullIfWhiteSpace(string? value) =>
            string.IsNullOrWhiteSpace(value) ? null : value.Trim();
    }

    /// <summary>Dedicated NumberingService RabbitMQ endpoints read from the environment. Password is never logged.</summary>
    /// <param name="Host">Broker hostname or IP address.</param>
    /// <param name="Port">AMQP port.</param>
    /// <param name="VirtualHost">AMQP virtual host.</param>
    /// <param name="Username">Broker username.</param>
    /// <param name="Password">Broker password.</param>
    /// <param name="ManagementBaseUrl">Optional Management HTTP base URL.</param>
    internal readonly record struct NumberingRabbitMqOverride(
        string Host,
        int Port,
        string VirtualHost,
        string Username,
        string Password,
        string? ManagementBaseUrl);
}
