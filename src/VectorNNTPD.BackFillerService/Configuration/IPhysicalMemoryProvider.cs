namespace VectorNNTPD.BackFillerService.Configuration
{
    /// <summary>
    /// Supplies host physical RAM and GC-visible total available memory for retention startup validation.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="GetTotalPhysicalMemoryBytes"/> must return total physical system memory, not currently
    /// available free memory or process working set.
    /// </para>
    /// <para>
    /// <see cref="TryGetGcTotalAvailableMemoryBytes"/> exposes the runtime-visible memory ceiling
    /// (<see cref="GCMemoryInfo.TotalAvailableMemoryBytes"/>), which may be lower than host RAM when a
    /// process or container limit applies. It is an upper constraint for the retention ceiling, not a
    /// replacement for the physical-memory probe and not a measure of currently free RAM.
    /// </para>
    /// <para>
    /// <see cref="BackFillerOptionsValidator"/> requires at least
    /// <see cref="BackFillerArticleRetentionOptions.MinimumPhysicalMemoryBytes"/> of host physical RAM
    /// and applies the 80% retention ceiling to the effective limit
    /// <c>min(physical, GC)</c> when a positive GC value is available.
    /// </para>
    /// </remarks>
    internal interface IPhysicalMemoryProvider
    {
        /// <summary>
        /// Returns total physical memory in bytes.
        /// </summary>
        /// <returns>Total physical memory in bytes.</returns>
        /// <exception cref="InvalidOperationException">Thrown when physical memory cannot be determined.</exception>
        /// <exception cref="PlatformNotSupportedException">Thrown when the current OS has no supported physical-memory source.</exception>
        long GetTotalPhysicalMemoryBytes();

        /// <summary>
        /// Returns the GC-visible total available memory in bytes when a positive value is available.
        /// </summary>
        /// <returns>
        /// A positive byte count, or <see langword="null"/> when the value is unavailable, non-positive,
        /// or otherwise unsuitable as a retention ceiling constraint.
        /// </returns>
        /// <remarks>
        /// Returning <see langword="null"/> causes retention validation to use host physical memory alone
        /// for the effective ceiling. Implementations must not return zero or a negative value.
        /// </remarks>
        long? TryGetGcTotalAvailableMemoryBytes();
    }
}
