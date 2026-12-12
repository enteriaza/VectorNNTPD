namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Discovers physical disks for SMART collection.</summary>
    public interface ISmartDeviceDiscovery
    {
        /// <summary>Platform name (<c>linux</c>, <c>windows</c>, <c>test</c>).</summary>
        string PlatformName { get; }

        /// <summary>Enumerates candidate physical devices (not partitions).</summary>
        IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken);
    }

    /// <summary>Collects SMART / health information for one device.</summary>
    public interface ISmartDeviceCollector
    {
        /// <summary>Collects using platform-native transport.</summary>
        Task<SmartCollectionResult> CollectAsync(
            SmartDevice device,
            SmartHealthSnapshot? previousSnapshot,
            TimeSpan timeout,
            CancellationToken cancellationToken);
    }

    /// <summary>
    /// Low-level command transport for tests and platform collectors.
    /// </summary>
    public interface ISmartCommandTransport
    {
        /// <summary>Issues an ATA SMART READ DATA (512 bytes) or fails with classified status.</summary>
        Task<SmartTransportResponse> AtaSmartReadDataAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken);

        /// <summary>Issues ATA SMART READ THRESHOLDS.</summary>
        Task<SmartTransportResponse> AtaSmartReadThresholdsAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken);

        /// <summary>Issues ATA SMART RETURN STATUS (cylinder registers).</summary>
        Task<SmartAtaReturnStatusResponse> AtaSmartReturnStatusAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken);

        /// <summary>Reads NVMe SMART / Health Information Log Page.</summary>
        Task<SmartTransportResponse> NvmeSmartHealthLogAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken);
    }

    /// <summary>Raw transport response.</summary>
    /// <param name="Status">Collection status.</param>
    /// <param name="Payload">Response bytes when successful.</param>
    /// <param name="Detail">Non-secret detail.</param>
    public readonly record struct SmartTransportResponse(
        SmartCollectionStatus Status,
        byte[] Payload,
        string? Detail);

    /// <summary>ATA RETURN STATUS registers.</summary>
    /// <param name="Status">Collection status.</param>
    /// <param name="CylinderLow">Cylinder low register.</param>
    /// <param name="CylinderHigh">Cylinder high register.</param>
    /// <param name="Detail">Non-secret detail.</param>
    public readonly record struct SmartAtaReturnStatusResponse(
        SmartCollectionStatus Status,
        byte CylinderLow,
        byte CylinderHigh,
        string? Detail);
}
