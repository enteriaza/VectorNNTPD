namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Resolves a configured JBOD path to an underlying physical disk identity.
    /// Failures must be explicit — callers fail migration startup rather than guessing.
    /// </summary>
    public interface IJbodPhysicalDiskIdentityResolver
    {
        /// <summary>
        /// Resolves <paramref name="configuredPath"/> to a physical disk identity.
        /// Throws <see cref="InvalidOperationException"/> when identity cannot be established.
        /// </summary>
        JbodPhysicalDiskIdentity ResolveRequired(string configuredPath);
    }
}
