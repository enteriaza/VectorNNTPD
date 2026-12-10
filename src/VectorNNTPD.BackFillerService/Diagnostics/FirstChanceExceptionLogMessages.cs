namespace VectorNNTPD.BackFillerService.Diagnostics
{
    /// <summary>Source-generated logs for <see cref="FirstChanceExceptionMetrics"/>.</summary>
    internal static partial class FirstChanceExceptionLogMessages
    {
        /// <summary>First-chance subscription is inactive (default production posture).</summary>
        [LoggerMessage(
            EventId = 5601,
            Level = LogLevel.Information,
            Message = "First-chance exception metrics are disabled.")]
        internal static partial void Disabled(ILogger logger);

        /// <summary>First-chance subscription is active for overload diagnosis.</summary>
        [LoggerMessage(
            EventId = 5602,
            Level = LogLevel.Warning,
            Message = "First-chance exception metrics are ENABLED; counts include expected timeout cancellations.")]
        internal static partial void Enabled(ILogger logger);

        /// <summary>Export file written on stop or explicit flush.</summary>
        [LoggerMessage(
            EventId = 5603,
            Level = LogLevel.Information,
            Message = "First-chance exception export written to {Path} total={Total} fingerprints={FingerprintCount}")]
        internal static partial void Exported(ILogger logger, string path, long total, int fingerprintCount);
    }
}
