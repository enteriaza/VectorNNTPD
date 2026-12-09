namespace VectorNNTPD.BackFillerService.Diagnostics
{
    /// <summary>Source-generated lab Article Work stage-profiling hosted-service logs (5700+).</summary>
    internal static partial class ArticleWorkStageProfilingLogMessages
    {
        /// <summary>Event 5700: lab stage profiling remains off for this process.</summary>
        /// <param name="logger">Logger that receives the information event.</param>
        [LoggerMessage(
            EventId = 5700,
            Level = LogLevel.Information,
            Message = "Lab Article Work stage profiling is disabled.")]
        internal static partial void ProfilingDisabled(ILogger logger);

        /// <summary>Event 5701: lab stage profiling is installed; optional JSON export settings are recorded.</summary>
        /// <param name="logger">Logger that receives the information event.</param>
        /// <param name="ExportDirectory">Configured export directory, or <c>(none)</c> when unset.</param>
        /// <param name="IntervalSeconds">Export interval in seconds.</param>
        [LoggerMessage(
            EventId = 5701,
            Level = LogLevel.Information,
            Message = "Lab Article Work stage profiling enabled. ExportDirectory={ExportDirectory} IntervalSeconds={IntervalSeconds}")]
        internal static partial void ProfilingEnabled(ILogger logger, string ExportDirectory, int IntervalSeconds);

        /// <summary>Event 5702: stop waited on the export loop and observed cooperative cancellation.</summary>
        /// <param name="logger">Logger that receives the trace event.</param>
        [LoggerMessage(
            EventId = 5702,
            Level = LogLevel.Trace,
            Message = "Stage profiling export loop wait cancelled during stop.")]
        internal static partial void ExportLoopWaitCancelledDuringStop(ILogger logger);

        /// <summary>Event 5703: export loop ended with an expected I/O failure while stopping.</summary>
        /// <param name="logger">Logger that receives the debug event.</param>
        /// <param name="exception">I/O or access failure from the export loop.</param>
        [LoggerMessage(
            EventId = 5703,
            Level = LogLevel.Debug,
            Message = "Stage profiling export loop ended with I/O error.")]
        internal static partial void ExportLoopEndedWithIoError(ILogger logger, Exception exception);

        /// <summary>Event 5704: final snapshot write failed during stop.</summary>
        /// <param name="logger">Logger that receives the warning.</param>
        /// <param name="exception">I/O or access failure from the final write.</param>
        [LoggerMessage(
            EventId = 5704,
            Level = LogLevel.Warning,
            Message = "Failed to write final stage profiling snapshot.")]
        internal static partial void FinalSnapshotWriteFailed(ILogger logger, Exception exception);

        /// <summary>Event 5705: periodic export loop exited because its token was cancelled.</summary>
        /// <param name="logger">Logger that receives the trace event.</param>
        [LoggerMessage(
            EventId = 5705,
            Level = LogLevel.Trace,
            Message = "Stage profiling export loop cancelled.")]
        internal static partial void ExportLoopCancelled(ILogger logger);
    }
}
