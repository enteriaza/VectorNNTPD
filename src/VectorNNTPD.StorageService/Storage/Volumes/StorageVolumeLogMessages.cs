namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Source-generated structured logs for the JBOD volume subsystem.</summary>
    internal static partial class StorageVolumeLogMessages
    {
        /// <summary>Information: volume inventory initialized at startup.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="InventoryPath">Inventory directory path.</param>
        /// <param name="VolumeCount">Configured volume count.</param>
        /// <param name="Platform">Discovery platform name.</param>
        /// <param name="PhysicalIdentitySupported">Whether durable physical identity is supported.</param>
        [LoggerMessage(
            EventId = 7200,
            Level = LogLevel.Information,
            Message = "Volume inventory initialized (path={InventoryPath} volumeCount={VolumeCount} platform={Platform} physicalIdentitySupported={PhysicalIdentitySupported})")]
        internal static partial void InventoryInitialized(
            ILogger logger,
            string InventoryPath,
            int VolumeCount,
            string Platform,
            bool PhysicalIdentitySupported);

        /// <summary>Information: volume operational state transition.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Volume generation.</param>
        /// <param name="FromState">Previous state name.</param>
        /// <param name="ToState">New state name.</param>
        /// <param name="Wwn">Observed WWN when known.</param>
        /// <param name="ControllerId">Controller id when known.</param>
        /// <param name="Detail">Non-secret transition detail.</param>
        [LoggerMessage(
            EventId = 7201,
            Level = LogLevel.Information,
            Message = "Volume state transition (volumeId={VolumeId} generation={Generation} from={FromState} to={ToState} wwn={Wwn} controllerId={ControllerId} detail={Detail})")]
        internal static partial void StateTransition(
            ILogger logger,
            string VolumeId,
            int Generation,
            string FromState,
            string ToState,
            string? Wwn,
            string? ControllerId,
            string? Detail);

        /// <summary>Warning: inventory/physical/filesystem identity mismatch.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Volume generation.</param>
        /// <param name="FailureKind">Failure kind name.</param>
        /// <param name="Detail">Non-secret detail.</param>
        [LoggerMessage(
            EventId = 7202,
            Level = LogLevel.Warning,
            Message = "Volume identity mismatch (volumeId={VolumeId} generation={Generation} kind={FailureKind} detail={Detail})")]
        internal static partial void IdentityMismatch(
            ILogger logger,
            string VolumeId,
            int Generation,
            string FailureKind,
            string Detail);

        /// <summary>Warning: expected volume device is missing.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Volume generation.</param>
        /// <param name="Path">Configured path.</param>
        [LoggerMessage(
            EventId = 7203,
            Level = LogLevel.Warning,
            Message = "Volume missing (volumeId={VolumeId} generation={Generation} path={Path})")]
        internal static partial void VolumeMissing(
            ILogger logger,
            string VolumeId,
            int Generation,
            string Path);

        /// <summary>Information: volume validated healthy with capacity.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Volume generation.</param>
        /// <param name="FilesystemUuid">Filesystem UUID when known.</param>
        /// <param name="TotalBytes">Filesystem total bytes.</param>
        /// <param name="AvailableBytes">Filesystem available bytes.</param>
        [LoggerMessage(
            EventId = 7204,
            Level = LogLevel.Information,
            Message = "Volume healthy (volumeId={VolumeId} generation={Generation} fsUuid={FilesystemUuid} totalBytes={TotalBytes} availableBytes={AvailableBytes})")]
        internal static partial void VolumeHealthy(
            ILogger logger,
            string VolumeId,
            int Generation,
            string? FilesystemUuid,
            long TotalBytes,
            long AvailableBytes);

        /// <summary>Warning: controller/failure-domain state event.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="ControllerId">Controller identity.</param>
        /// <param name="ControllerState">Controller state name.</param>
        /// <param name="MemberCount">Member volume count.</param>
        [LoggerMessage(
            EventId = 7205,
            Level = LogLevel.Warning,
            Message = "Controller failure-domain event (controllerId={ControllerId} state={ControllerState} memberCount={MemberCount})")]
        internal static partial void ControllerEvent(
            ILogger logger,
            string ControllerId,
            string ControllerState,
            int MemberCount);

        /// <summary>Information: staged recovery attempt result.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Volume generation.</param>
        /// <param name="Result">Recovery result name.</param>
        [LoggerMessage(
            EventId = 7206,
            Level = LogLevel.Information,
            Message = "Volume recovery (volumeId={VolumeId} generation={Generation} result={Result})")]
        internal static partial void Recovery(
            ILogger logger,
            string VolumeId,
            int Generation,
            string Result);

        /// <summary>Information: explicit provisioning outcome.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Volume generation.</param>
        /// <param name="Result">Provisioning result name.</param>
        [LoggerMessage(
            EventId = 7207,
            Level = LogLevel.Information,
            Message = "Volume provisioning (volumeId={VolumeId} generation={Generation} result={Result})")]
        internal static partial void Provisioning(
            ILogger logger,
            string VolumeId,
            int Generation,
            string Result);

        /// <summary>Information: aggregate volume health counters (includes IoGate outstanding/rejected).</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="Configured">Configured volume count.</param>
        /// <param name="Healthy">Healthy count.</param>
        /// <param name="Degraded">Degraded count.</param>
        /// <param name="Missing">Missing count.</param>
        /// <param name="Failed">Failed/replacement-pending count.</param>
        /// <param name="Recovering">Recovering count.</param>
        /// <param name="OutstandingIo">Sum of outstanding IoGate leases.</param>
        /// <param name="RejectedIo">Sum of rejected IoGate admissions.</param>
        [LoggerMessage(
            EventId = 7208,
            Level = LogLevel.Information,
            Message = "Volume health metrics (configured={Configured} healthy={Healthy} degraded={Degraded} missing={Missing} failed={Failed} recovering={Recovering} outstandingIo={OutstandingIo} rejectedIo={RejectedIo})")]
        internal static partial void HealthMetrics(
            ILogger logger,
            int Configured,
            int Healthy,
            int Degraded,
            int Missing,
            int Failed,
            int Recovering,
            int OutstandingIo,
            int RejectedIo);

        /// <summary>Information: volume health monitor stopped.</summary>
        /// <param name="logger">Logger.</param>
        [LoggerMessage(
            EventId = 7209,
            Level = LogLevel.Information,
            Message = "Volume monitor stopped")]
        internal static partial void MonitorStopped(ILogger logger);

        /// <summary>Warning: Windows physical WWN/serial unavailable for binding.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        [LoggerMessage(
            EventId = 7210,
            Level = LogLevel.Warning,
            Message = "Windows physical disk WWN/serial discovery is unavailable; binding uses filesystem volume serial only (volumeId={VolumeId})")]
        internal static partial void WindowsPhysicalIdentityUnavailable(ILogger logger, string VolumeId);
    }
}
