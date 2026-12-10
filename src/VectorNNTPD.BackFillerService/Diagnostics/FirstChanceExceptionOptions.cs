namespace VectorNNTPD.BackFillerService.Diagnostics
{
    /// <summary>
    /// Opt-in first-chance exception accounting under <c>BackFiller:Diagnostics:FirstChanceExceptions</c>.
    /// Default disabled — does not change production behaviour until explicitly enabled.
    /// </summary>
    internal sealed class FirstChanceExceptionOptions
    {
        /// <summary>Relative section name under <c>BackFiller:Diagnostics</c>.</summary>
        internal const string SectionRelativeName = "FirstChanceExceptions";

        /// <summary>
        /// When true, subscribes to <see cref="AppDomain.FirstChanceException"/> and records provenance.
        /// Does not catch, swallow, or change exception propagation.
        /// </summary>
        public bool Enabled { get; set; }

        /// <summary>
        /// Directory for JSON export on stop (and optional periodic flush). Empty disables file export.
        /// </summary>
        public string? ExportDirectory { get; set; }

        /// <summary>
        /// When greater than zero and <see cref="ExportDirectory"/> is set, write a snapshot on this interval
        /// in addition to the stop export. Default 0 (stop-only). Lab overload runs typically use 10–30.
        /// </summary>
        public int ExportIntervalSeconds { get; set; }

        /// <summary>
        /// Capture a full stack for one in every N occurrences of a fingerprint (after the first sample).
        /// Minimum 1 (sample every occurrence). Default 100.
        /// </summary>
        public int StackSamplePeriod { get; set; } = 100;

        /// <summary>Maximum distinct stack fingerprints retained. Default 256.</summary>
        public int MaxFingerprints { get; set; } = 256;

        /// <summary>Maximum representative stack samples retained per fingerprint. Default 3.</summary>
        public int MaxSamplesPerFingerprint { get; set; } = 3;

        /// <summary>Maximum characters retained from an exception message fingerprint. Default 160.</summary>
        public int MaxMessageFingerprintChars { get; set; } = 160;
    }
}
