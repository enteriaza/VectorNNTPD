using Microsoft.Extensions.Logging;
using Serilog;
using Serilog.Debugging;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.StorageService.Logging;

/// <summary>Process entry point. Builds the Generic Host from the entry-assembly directory and runs it.</summary>
internal static class Program
{
    /// <summary>
    /// Starts the host, or runs startup smoke when that environment variable is set, and returns the process exit code.
    /// </summary>
    /// <param name="args">Command-line arguments passed to the Generic Host builder.</param>
    /// <returns>
    /// Zero when the host stops cleanly or startup smoke completes.
    /// <see cref="StorageServerProcessBoundary.FailureExitCode"/> when the host throws or a supervised
    /// application service terminates unexpectedly. Logger shutdown failures do not change the result.
    /// </returns>
    /// <remarks>
    /// Content root is <see cref="AppContext.BaseDirectory"/>. Startup smoke builds and disposes the host
    /// without calling <c>RunAsync</c>.
    /// </remarks>
    private static async Task<int> Main(string[] args)
    {
        // Startup smoke captures stdout for logging-initialized and host-starting events. Enable the
        // Serilog console sink (and auto-flush) the same way production does with --console under systemd,
        // before the bootstrap logger is created.
        var startupSmoke = StorageServerStartupSmoke.IsRequested(
            Environment.GetEnvironmentVariable(StorageServerStartupSmoke.EnvironmentVariable));
        var loggingCommandLine = HostLoggingCommandLine.FromArguments(args);
        if (startupSmoke)
        {
            loggingCommandLine = new HostLoggingCommandLine(
                Console: true,
                EnrichFromLogContext: loggingCommandLine.EnrichFromLogContext);
        }

        if (loggingCommandLine.Console)
        {
            StorageServerLoggingExtensions.UseAutoFlushConsoleOutput();
        }

        Log.Logger = StorageServerLoggingExtensions.CreateBootstrapLogger(loggingCommandLine);

        var exitCode = 0;
        try
        {
            Log.Information("{Application} host starting", ApplicationJsonConfiguration.EntryAssemblyName);

            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                Args = args,
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Environment.ContentRootPath = AppContext.BaseDirectory;
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(
                builder.Configuration,
                builder.Environment.EnvironmentName);

            if (startupSmoke)
            {
                StorageServerStartupSmoke.UseIsolatedConfiguration(builder.Configuration);
            }

            builder.ConfigureStorageServerLogging(commandLine: loggingCommandLine);
            builder.ConfigureStorageServerPlatformHosting();
            builder.AddStorageServerHosting();
            if (LoggingLiveLabEmitter.IsRequested())
            {
                builder.Services.AddHostedService<LoggingLiveLabEmitter>();
            }

            var host = builder.Build();
            StorageServerLoggingExtensions.WriteLoggingInitialized(
                host.Services,
                builder.Environment.EnvironmentName,
                builder.Environment.ContentRootPath);
            StorageServerConfigurationBootstrap.LogEffectiveConfiguration(
                host.Services.GetRequiredService<ILoggerFactory>()
                    .CreateLogger("VectorNNTPD.StorageService.Configuration"),
                builder.Environment,
                builder.Configuration);
            if (startupSmoke)
            {
                exitCode = StorageServerStartupSmoke.Complete(host, Console.Out);
            }
            else
            {
                exitCode = await StorageServerProcessBoundary.RunHostAsync(host).ConfigureAwait(false);
            }
        }
        // codeql[cs/catch-of-all-exceptions] The process boundary must report every non-fatal host failure.
        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
        {
            exitCode = StorageServerProcessBoundary.ObserveHostFailure(ex);
        }
        finally
        {
            exitCode = await StorageServerProcessBoundary.FinishAsync(exitCode).ConfigureAwait(false);
            StorageServerLoggingExtensions.RestoreConsoleOutput();
        }

        return exitCode;
    }
}

/// <summary>
/// Converts host failures and recorded unexpected application-service terminations into process exit codes.
/// </summary>
internal static class StorageServerProcessBoundary
{
    /// <summary>Exit code returned after a host failure or unexpected supervised-service termination.</summary>
    internal const int FailureExitCode = 1;

    /// <summary>Runs a built Storage host and returns the exit code for its final lifecycle outcome.</summary>
    /// <param name="host">Host that registers <see cref="ApplicationLifecycle"/>.</param>
    /// <returns>
    /// Zero after an operator-requested clean stop; <see cref="FailureExitCode"/> after a host failure or
    /// unexpected application-service termination.
    /// </returns>
    internal static async Task<int> RunHostAsync(IHost host)
    {
        ArgumentNullException.ThrowIfNull(host);
        var lifecycle = host.Services.GetRequiredService<ApplicationLifecycle>();
        try
        {
            await host.RunAsync().ConfigureAwait(false);
        }
        // codeql[cs/catch-of-all-exceptions] The process boundary must report every non-fatal host failure.
        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
        {
            ObserveUnexpectedTermination(GetUnexpectedTermination(lifecycle));
            return ObserveHostFailure(ex);
        }

        if (GetUnexpectedTermination(lifecycle) is { } termination)
        {
            ObserveUnexpectedTermination(termination);
            return FailureExitCode;
        }

        Log.Information("{Application} host stopped cleanly", ApplicationJsonConfiguration.EntryAssemblyName);
        return 0;
    }

    /// <summary>Logs a host failure at Fatal and returns <see cref="FailureExitCode"/>.</summary>
    /// <param name="exception">Failure that escaped the host run.</param>
    /// <returns><see cref="FailureExitCode"/>.</returns>
    internal static int ObserveHostFailure(Exception exception) =>
        ObserveHostFailure(
            exception,
            static failure => Log.Fatal(
                failure,
                "{Application} host terminated unexpectedly",
                ApplicationJsonConfiguration.EntryAssemblyName));

    /// <summary>Invokes a testable fatal-log callback without allowing logger failure to alter the exit code.</summary>
    /// <param name="exception">Failure that escaped the host run.</param>
    /// <param name="logFatal">Fatal log callback.</param>
    /// <returns><see cref="FailureExitCode"/>.</returns>
    internal static int ObserveHostFailure(Exception exception, Action<Exception> logFatal)
    {
        ArgumentNullException.ThrowIfNull(exception);
        ArgumentNullException.ThrowIfNull(logFatal);
        try
        {
            logFatal(exception);
        }
        // codeql[cs/catch-of-all-exceptions] A logging failure must not replace the process result.
        catch (Exception logFailure) when (!ExceptionHelpers.IsFatal(logFailure))
        {
            TryWriteSelfLog("StorageServer host failure log failed: {0}", logFailure);
        }

        return FailureExitCode;
    }

    /// <summary>Closes and flushes Serilog without allowing logger shutdown to alter the chosen exit code.</summary>
    /// <param name="exitCode">Result already chosen for the host run.</param>
    /// <returns><paramref name="exitCode"/> unchanged.</returns>
    internal static Task<int> FinishAsync(int exitCode) =>
        FinishAsync(exitCode, static () => Log.CloseAndFlushAsync().AsTask());

    /// <summary>Runs a testable logger-shutdown callback and preserves the chosen exit code.</summary>
    /// <param name="exitCode">Result already chosen for the host run.</param>
    /// <param name="closeAndFlush">Logger shutdown callback.</param>
    /// <returns><paramref name="exitCode"/> unchanged.</returns>
    internal static async Task<int> FinishAsync(int exitCode, Func<Task> closeAndFlush)
    {
        ArgumentNullException.ThrowIfNull(closeAndFlush);
        try
        {
            await closeAndFlush().ConfigureAwait(false);
        }
        // codeql[cs/catch-of-all-exceptions] Logger shutdown must not replace the process result.
        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
        {
            var message = exitCode == 0
                ? "StorageServer logger shutdown failed after a clean host run: {0}"
                : "StorageServer logger shutdown failed after a host failure: {0}";
            TryWriteSelfLog(message, ex);
        }

        return exitCode;
    }

    /// <summary>Returns the first recorded termination after its task completed successfully.</summary>
    /// <param name="lifecycle">Application lifecycle that may have recorded a termination.</param>
    /// <returns>Termination args, or <see langword="null"/> when none completed successfully.</returns>
    private static UnexpectedServiceTerminationEventArgs? GetUnexpectedTermination(ApplicationLifecycle lifecycle) =>
        lifecycle.UnexpectedTermination.IsCompletedSuccessfully
            ? lifecycle.UnexpectedTermination.Result
            : null;

    /// <summary>Logs a recorded unexpected termination at Fatal when one is available.</summary>
    /// <param name="termination">Termination to log; ignored when <see langword="null"/>.</param>
    private static void ObserveUnexpectedTermination(UnexpectedServiceTerminationEventArgs? termination)
    {
        if (termination is null)
        {
            return;
        }

        try
        {
            Log.Fatal(
                termination.Exception,
                "{Application} host stopped after unexpected termination of application service {ServiceName}",
                ApplicationJsonConfiguration.EntryAssemblyName,
                termination.ServiceName);
        }
        // codeql[cs/catch-of-all-exceptions] The process must still return its failure exit code.
        catch (Exception logFailure) when (!ExceptionHelpers.IsFatal(logFailure))
        {
            TryWriteSelfLog("StorageServer unexpected termination log failed: {0}", logFailure);
        }
    }

    /// <summary>Writes a best-effort Serilog self-diagnostic without allowing a secondary failure to escape.</summary>
    /// <param name="message">SelfLog format string with a single <c>{0}</c> for the exception.</param>
    /// <param name="exception">Exception included in the self-diagnostic.</param>
    private static void TryWriteSelfLog(string message, Exception exception)
    {
        try
        {
            SelfLog.WriteLine(message, exception);
        }
        // codeql[cs/catch-of-all-exceptions] A secondary diagnostic must not replace the process result.
        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
        {
            // The chosen process exit code remains authoritative.
        }
    }
}
