namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Source-generated structured logs for the JBOD volume subsystem.</summary>
    internal static partial class StorageVolumeLogMessages
    {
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

        [LoggerMessage(
            EventId = 7203,
            Level = LogLevel.Warning,
            Message = "Volume missing (volumeId={VolumeId} generation={Generation} path={Path})")]
        internal static partial void VolumeMissing(
            ILogger logger,
            string VolumeId,
            int Generation,
            string Path);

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

        [LoggerMessage(
            EventId = 7205,
            Level = LogLevel.Warning,
            Message = "Controller failure-domain event (controllerId={ControllerId} state={ControllerState} memberCount={MemberCount})")]
        internal static partial void ControllerEvent(
            ILogger logger,
            string ControllerId,
            string ControllerState,
            int MemberCount);

        [LoggerMessage(
            EventId = 7206,
            Level = LogLevel.Information,
            Message = "Volume recovery (volumeId={VolumeId} generation={Generation} result={Result})")]
        internal static partial void Recovery(
            ILogger logger,
            string VolumeId,
            int Generation,
            string Result);

        [LoggerMessage(
            EventId = 7207,
            Level = LogLevel.Information,
            Message = "Volume provisioning (volumeId={VolumeId} generation={Generation} result={Result})")]
        internal static partial void Provisioning(
            ILogger logger,
            string VolumeId,
            int Generation,
            string Result);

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

        [LoggerMessage(
            EventId = 7209,
            Level = LogLevel.Information,
            Message = "Volume monitor stopped")]
        internal static partial void MonitorStopped(ILogger logger);

        [LoggerMessage(
            EventId = 7210,
            Level = LogLevel.Warning,
            Message = "Windows physical disk WWN/serial discovery is unavailable; binding uses filesystem volume serial only (volumeId={VolumeId})")]
        internal static partial void WindowsPhysicalIdentityUnavailable(ILogger logger, string VolumeId);
    }
}
