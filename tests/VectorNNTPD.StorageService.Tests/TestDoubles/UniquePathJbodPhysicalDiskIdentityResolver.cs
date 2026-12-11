using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.TestDoubles
{
    /// <summary>
    /// Test disk identity that assigns a unique synthetic physical key per configured path.
    /// Used by host composition/lifecycle tests so mandatory migration startup does not depend
    /// on live IOCTL/sysfs resolution of temporary directories.
    /// </summary>
    internal sealed class UniquePathJbodPhysicalDiskIdentityResolver : IJbodPhysicalDiskIdentityResolver
    {
        /// <inheritdoc />
        public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
            var full = Path.GetFullPath(configuredPath);
            return new JbodPhysicalDiskIdentity(
                "test-disk:" + full.ToUpperInvariant(),
                full,
                "test-unique-path");
        }
    }
}
