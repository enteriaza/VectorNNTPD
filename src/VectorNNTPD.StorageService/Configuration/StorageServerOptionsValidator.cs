using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;

using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.StorageService.Configuration
{

    /// <summary>
    /// Validates <see cref="StorageServerOptions"/> at bind / startup time.
    /// </summary>
    /// <remarks>
    /// Does not bind sockets, create directories, or connect to Cloudflare.
    /// Failure messages never include secret values.
    /// </remarks>
    public sealed class StorageServerOptionsValidator : IValidateOptions<StorageServerOptions>
    {
        /// <summary>
        /// Optional application base used to resolve relative paths; <see langword="null"/> means
        /// <see cref="AppContext.BaseDirectory"/>.
        /// </summary>
        private readonly string? _applicationBaseDirectory;

        /// <summary>
        /// Creates a validator that resolves relative directories against <see cref="AppContext.BaseDirectory"/>.
        /// </summary>
        public StorageServerOptionsValidator()
            : this(applicationBaseDirectory: null)
        {
        }

        /// <summary>
        /// Creates a validator that resolves relative directories against
        /// <paramref name="applicationBaseDirectory"/>, or <see cref="AppContext.BaseDirectory"/> when
        /// that argument is null or whitespace. Matches
        /// <see cref="ApplicationLocalPath.ResolveApplicationLocalPath"/>.
        /// </summary>
        /// <param name="applicationBaseDirectory">Application binary directory. Not the process working directory.</param>
        internal StorageServerOptionsValidator(string? applicationBaseDirectory)
        {
            _applicationBaseDirectory = applicationBaseDirectory;
        }

        /// <summary>
        /// Validates logging, identity, ports, ACME state path, directories, lifecycle, listener, and systemd bounds.
        /// </summary>
        /// <param name="name">Options instance name; unused.</param>
        /// <param name="options">Bound StorageServer options.</param>
        /// <returns>Success, or a failure listing each violated constraint (never includes secrets).</returns>
        public ValidateOptionsResult Validate(string? name, StorageServerOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);

            var failures = new List<string>();

            HostLoggingValidation.AppendFailures(
                options.Logging ?? new HostLoggingOptions(),
                "StorageServer:Logging",
                failures);
            ValidateIdentity(options, failures);
            ValidateBindPorts(options, failures);
            ValidateAcme(options, failures);
            ValidateDirectories(options, failures, _applicationBaseDirectory);
            ValidateLifecycle(options, failures);
            ValidateListener(options, failures);
            ValidateSystemd(options, failures);

            return failures.Count > 0
                ? ValidateOptionsResult.Fail(failures)
                : ValidateOptionsResult.Success;
        }

        /// <summary>Appends failures when systemd options are missing or the watchdog fraction is out of range.</summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        private static void ValidateSystemd(StorageServerOptions options, List<string> failures)
        {
            if (options.Systemd is null)
            {
                failures.Add($"{nameof(StorageServerOptions.Systemd)} must be provided.");
                return;
            }

            var fraction = options.Systemd.WatchdogIntervalFraction;
            if (double.IsNaN(fraction) || fraction is <= 0 or >= 1)
            {
                failures.Add(
                    $"{nameof(StorageServerOptions.Systemd)}.{nameof(StorageServerSystemdOptions.WatchdogIntervalFraction)} must be in the open interval (0, 1).");
            }
            else if (fraction is < 0.05 or > 0.9)
            {
                failures.Add(
                    $"{nameof(StorageServerOptions.Systemd)}.{nameof(StorageServerSystemdOptions.WatchdogIntervalFraction)} must be between 0.05 and 0.9 inclusive.");
            }
        }

        /// <summary>Appends failures when <see cref="StorageServerOptions.ServerId"/> is missing or the generated host label is invalid.</summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        private static void ValidateIdentity(StorageServerOptions options, List<string> failures)
        {
            if (options.ServerId is not { } serverId)
            {
                failures.Add(ServerIdRules.Validate(null, "StorageServer:ServerId")!);
                return;
            }

            var serverIdFailure = ServerIdRules.Validate(serverId, "StorageServer:ServerId");
            if (serverIdFailure is not null)
            {
                failures.Add(serverIdFailure);
                return;
            }

            var hostLabel = ApplicationFqdn.FormatHostLabel(StorageServerOptions.ApplicationPrefix, serverId);
            if (!StorageServerIdentity.IsValidDnsLabel(hostLabel))
            {
                failures.Add("StorageServer generated host label is not a valid DNS label.");
            }
        }

        /// <summary>
        /// Appends failures when cleartext <see cref="StorageServerOptions.BindPort"/> is out of range
        /// or required TLS <see cref="StorageServerOptions.BindPortTls"/> is missing or invalid.
        /// </summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        private static void ValidateBindPorts(StorageServerOptions options, List<string> failures)
        {
            if (options.BindPort is < 0 or > 65535)
            {
                failures.Add("StorageServer:BindPort must be an integer in the range 0–65535 (0 = unused; cleartext is never listened on).");
            }

            if (options.BindPortTls is null or < 1 or > 65535)
            {
                failures.Add(
                    "StorageServer:BindPortTls is required and must be an integer in the range 1–65535 because StorageServer is TLS-only. There is no cleartext listener fallback.");
            }
        }

        /// <summary>
        /// Appends a failure when both ACME state and certificate directories are blank.
        /// Shared ACME directory URL and credentials come from <c>nntpsharedconfig</c> and are not validated here.
        /// </summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        private static void ValidateAcme(StorageServerOptions options, List<string> failures)
        {
            // Directory URL, renewal days, zone id, and DNS suffix come from nntpsharedconfig.
            if (string.IsNullOrWhiteSpace(options.AcmeStateDir) && string.IsNullOrWhiteSpace(options.CertificateDirectory))
            {
                failures.Add("StorageServer:AcmeStateDir must be a non-empty filesystem path.");
            }
        }

        /// <summary>Validates the resolved file-log directory path shape without creating it.</summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        /// <param name="applicationBaseDirectory">Optional base for relative path resolution.</param>
        private static void ValidateDirectories(
            StorageServerOptions options,
            List<string> failures,
            string? applicationBaseDirectory)
        {
            ValidateFilesystemPath(
                options.LogDir,
                "StorageServer:LogDir",
                failures,
                applicationBaseDirectory);
            ValidateDbDir(options, failures);
        }

        /// <summary>Validates <see cref="StorageServerOptions.DbDir"/> is present and writable.</summary>
        private static void ValidateDbDir(StorageServerOptions options, List<string> failures)
        {
            if (string.IsNullOrWhiteSpace(options.DbDir))
            {
                failures.Add("StorageServer:DbDir is required.");
                return;
            }

            try
            {
                var resolved = StorageDatabasePaths.ResolveDbDir(options.DbDir);
                StorageDatabasePaths.EnsureDbDirWritable(resolved);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failures.Add(
                    "StorageServer:DbDir '" + options.DbDir.Trim() + "' is not usable: " + ex.Message);
            }
        }

        /// <summary>
        /// Appends failures when <paramref name="path"/> is empty, contains invalid characters,
        /// or cannot be resolved as an application-local path.
        /// </summary>
        /// <param name="path">Candidate filesystem path.</param>
        /// <param name="configurationKey">Configuration key used in failure messages.</param>
        /// <param name="failures">Failure message accumulator.</param>
        /// <param name="applicationBaseDirectory">Optional base for relative path resolution.</param>
        private static void ValidateFilesystemPath(
            string? path,
            string configurationKey,
            List<string> failures,
            string? applicationBaseDirectory)
        {
            if (string.IsNullOrWhiteSpace(path))
            {
                failures.Add($"{configurationKey} is required and cannot be empty.");
                return;
            }

            var trimmed = path.Trim();
            if (trimmed.IndexOfAny(Path.GetInvalidPathChars()) >= 0)
            {
                failures.Add($"{configurationKey} contains invalid path characters.");
                return;
            }

            try
            {
                _ = ApplicationLocalPath.ResolveApplicationLocalPath(trimmed, applicationBaseDirectory);
            }
            catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
            {
                failures.Add($"{configurationKey} is not a valid filesystem path.");
            }
        }

        /// <summary>
        /// Appends failures for application name, shutdown/startup timeouts, and cache-request worker count.
        /// </summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        private static void ValidateLifecycle(StorageServerOptions options, List<string> failures)
        {
            if (string.IsNullOrWhiteSpace(options.ApplicationName))
            {
                failures.Add($"{nameof(StorageServerOptions.ApplicationName)} must be a non-empty string.");
            }
            else if (options.ApplicationName.Length > 128)
            {
                failures.Add($"{nameof(StorageServerOptions.ApplicationName)} must be 128 characters or fewer.");
            }

            if (options.GracefulShutdownTimeout < TimeSpan.FromSeconds(1))
            {
                failures.Add($"{nameof(StorageServerOptions.GracefulShutdownTimeout)} must be at least 1 second.");
            }

            if (options.GracefulShutdownTimeout > TimeSpan.FromHours(1))
            {
                failures.Add($"{nameof(StorageServerOptions.GracefulShutdownTimeout)} must not exceed 1 hour.");
            }

            if (options.StartupTimeout is { } startup)
            {
                if (startup < TimeSpan.FromSeconds(1))
                {
                    failures.Add($"{nameof(StorageServerOptions.StartupTimeout)} must be at least 1 second when set.");
                }

                if (startup > TimeSpan.FromHours(1))
                {
                    failures.Add($"{nameof(StorageServerOptions.StartupTimeout)} must not exceed 1 hour when set.");
                }
            }

            if (options.CacheRequestsWorkerCount is < StorageServerOptions.MinimumCacheRequestsWorkerCount
                or > StorageServerOptions.MaximumCacheRequestsWorkerCount)
            {
                failures.Add(
                    $"{nameof(StorageServerOptions.CacheRequestsWorkerCount)} must be between {StorageServerOptions.MinimumCacheRequestsWorkerCount} and {StorageServerOptions.MaximumCacheRequestsWorkerCount}.");
            }
        }

        /// <summary>Appends failures when listener byte/timeout/connection bounds are out of range.</summary>
        /// <param name="options">Bound options.</param>
        /// <param name="failures">Failure message accumulator.</param>
        private static void ValidateListener(StorageServerOptions options, List<string> failures)
        {
            var listener = options.Listener ?? new StorageServerListenerOptions();
            if (listener.ParserAccumulationMaxBytes < 32768)
            {
                failures.Add("StorageServer:Listener:ParserAccumulationMaxBytes must be between 32768 and 2147483647.");
            }

            if (listener.TlsHandshakeTimeoutSeconds is < 1 or > 300)
            {
                failures.Add("StorageServer:Listener:TlsHandshakeTimeoutSeconds must be between 1 and 300.");
            }

            if (listener.IoProgressTimeoutSeconds is < 1 or > 600)
            {
                failures.Add("StorageServer:Listener:IoProgressTimeoutSeconds must be between 1 and 600.");
            }

            if (listener.ArticleReceiveTimeoutSeconds is < 30 or > 3600)
            {
                failures.Add("StorageServer:Listener:ArticleReceiveTimeoutSeconds must be between 30 and 3600.");
            }

            if (listener.MaxActiveConnections < 1)
            {
                failures.Add("StorageServer:Listener:MaxActiveConnections must be between 1 and 2147483647.");
            }
        }
    }
}
