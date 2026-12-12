namespace VectorNNTPD.StorageService.Storage
{

    /// <summary>
    /// Source-generated StorageServer advertisement publisher log messages.
    /// Never logs credentials or article payloads. Emission is subject to logger filtering.
    /// </summary>
    internal static partial class StorageServerAdvertisementLogMessages
    {
        /// <summary>Logs event 2900 (information): the advertisement publisher started.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Exchange">Declared <c>cache.broadcast</c> exchange name.</param>
        [LoggerMessage(
            EventId = 2900,
            Level = LogLevel.Information,
            Message = "StorageServer advertisement publisher started (exchange={Exchange})")]
        public static partial void Started(ILogger logger, string Exchange);

        /// <summary>Logs event 2901 (information): the advertisement publisher stopped.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        [LoggerMessage(
            EventId = 2901,
            Level = LogLevel.Information,
            Message = "StorageServer advertisement publisher stopped")]
        public static partial void Stopped(ILogger logger);

        /// <summary>Logs event 2902 (warning): a periodic capacity advertisement publish failed.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Publish failure exception.</param>
        [LoggerMessage(
            EventId = 2902,
            Level = LogLevel.Warning,
            Message = "StorageServer advertisement publish failed")]
        public static partial void PublishFailed(ILogger logger, Exception exception);

        /// <summary>Logs event 2904 (information): a Draining lifecycle announcement was published.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Fqdn">This StorageService FQDN.</param>
        /// <param name="ServerId">This StorageService numeric server id.</param>
        [LoggerMessage(
            EventId = 2904,
            Level = LogLevel.Information,
            Message = "StorageServer lifecycle Draining published (fqdn={Fqdn}, serverId={ServerId})")]
        public static partial void LifecycleDrainingPublished(ILogger logger, string Fqdn, int ServerId);

        /// <summary>Logs event 2905 (warning): a lifecycle announcement publish failed (shutdown continues).</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Announcement failure exception.</param>
        /// <param name="State">Lifecycle state that failed to publish.</param>
        [LoggerMessage(
            EventId = 2905,
            Level = LogLevel.Warning,
            Message = "StorageServer lifecycle announcement failed (state={State})")]
        public static partial void LifecycleAnnouncementFailed(ILogger logger, Exception exception, string State);
    }
}
