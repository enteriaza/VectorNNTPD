using Serilog;
using Serilog.Debugging;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Converts host failures and recorded unexpected application-service terminations into process exit codes.
    /// </summary>
    internal static class OverviewDbProcessBoundary
    {
        /// <summary>Exit code returned after a host failure or unexpected supervised-service termination.</summary>
        internal const int FailureExitCode = 1;

        /// <summary>Runs a built OverviewDB host and returns the exit code for its final lifecycle outcome.</summary>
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

            Serilog.Log.Information("{Application} host stopped cleanly", ApplicationJsonConfiguration.EntryAssemblyName);
            return 0;
        }

        /// <summary>Logs a host failure at Fatal and returns <see cref="FailureExitCode"/>.</summary>
        /// <param name="exception">Failure that escaped the host run.</param>
        /// <returns><see cref="FailureExitCode"/>.</returns>
        internal static int ObserveHostFailure(Exception exception) =>
            ObserveHostFailure(
                exception,
                static failure => Serilog.Log.Fatal(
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
                TryWriteSelfLog("OverviewDB host failure log failed: {0}", logFailure);
            }

            return FailureExitCode;
        }

        /// <summary>Closes and flushes Serilog without allowing logger shutdown to alter the chosen exit code.</summary>
        /// <param name="exitCode">Result already chosen for the host run.</param>
        /// <returns><paramref name="exitCode"/> unchanged.</returns>
        internal static Task<int> FinishAsync(int exitCode) =>
            FinishAsync(exitCode, static () => Serilog.Log.CloseAndFlushAsync().AsTask());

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
                    ? "OverviewDB logger shutdown failed after a clean host run: {0}"
                    : "OverviewDB logger shutdown failed after a host failure: {0}";
                TryWriteSelfLog(message, ex);
            }

            return exitCode;
        }

        private static UnexpectedServiceTerminationEventArgs? GetUnexpectedTermination(ApplicationLifecycle lifecycle) =>
            lifecycle.UnexpectedTermination.IsCompletedSuccessfully
                ? lifecycle.UnexpectedTermination.Result
                : null;

        private static void ObserveUnexpectedTermination(UnexpectedServiceTerminationEventArgs? termination)
        {
            if (termination is null)
            {
                return;
            }

            try
            {
                Serilog.Log.Fatal(
                    termination.Exception,
                    "{Application} host stopped after unexpected termination of application service {ServiceName}",
                    ApplicationJsonConfiguration.EntryAssemblyName,
                    termination.ServiceName);
            }
            // codeql[cs/catch-of-all-exceptions] The process must still return its failure exit code.
            catch (Exception logFailure) when (!ExceptionHelpers.IsFatal(logFailure))
            {
                TryWriteSelfLog("OverviewDB unexpected termination log failed: {0}", logFailure);
            }
        }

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
}
