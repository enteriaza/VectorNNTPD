namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Physical disk identity used to enforce one JBOD configuration entry per independent device
    /// and to associate migration destinations with SMART observations.
    /// </summary>
    /// <param name="Key">
    /// Platform uniqueness key (Windows <c>win-disk:type:number</c>, Linux
    /// <c>linux-wwid:</c>/<c>linux-serial:</c>/<c>linux-disk:</c>). Not a mount path.
    /// </param>
    /// <param name="ConfiguredPath">Configured JBOD path that resolved to this identity.</param>
    /// <param name="Detail">Human-readable detail for diagnostics.</param>
    /// <param name="ComparableDurableKey">
    /// Key in the same namespace as <see cref="Volumes.PhysicalDeviceIdentity.DurableKey"/> and
    /// SMART observation durable keys (WWN text or <c>serial:…</c>). Null when the platform could
    /// not establish a durable association (enumeration-only / ambiguous) — migration must fail closed.
    /// </param>
    public readonly record struct JbodPhysicalDiskIdentity(
        string Key,
        string ConfiguredPath,
        string Detail,
        string? ComparableDurableKey = null)
    {
        /// <summary>True when this identity can be matched to volume/SMART durable keys.</summary>
        public bool HasComparableDurableKey => !string.IsNullOrWhiteSpace(ComparableDurableKey);
    }
}
