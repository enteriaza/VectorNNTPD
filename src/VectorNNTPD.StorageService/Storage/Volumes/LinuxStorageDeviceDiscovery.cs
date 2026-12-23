using System.Runtime.Versioning;
using System.Text.RegularExpressions;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Linux discovery using <c>/proc/self/mountinfo</c>, <c>/dev/disk/by-uuid</c>, and
    /// <c>/dev/disk/by-id</c> (stable machine-readable paths; not <c>lsblk</c> text).
    /// </summary>
    [SupportedOSPlatform("linux")]
    public sealed class LinuxStorageDeviceDiscovery : IStorageDeviceDiscovery
    {
        /// <summary>Filesystem capacity probe for the mount path.</summary>
        private readonly IFileSystemCapacityProbe _capacityProbe;

        /// <summary>Path to mountinfo (default /proc/self/mountinfo).</summary>
        private readonly string _mountInfoPath;

        /// <summary>Directory of filesystem UUID symlinks.</summary>
        private readonly string _byUuidDir;
        /// <summary>Directory of stable disk-by-id symlinks.</summary>
        private readonly string _byIdDir;
        /// <summary>Sysfs block device root (default /sys/block).</summary>
        private readonly string _sysBlockDir;

        /// <summary>Creates Linux discovery with default sysfs/dev paths.</summary>
        public LinuxStorageDeviceDiscovery(IFileSystemCapacityProbe capacityProbe)
            : this(capacityProbe, "/proc/self/mountinfo", "/dev/disk/by-uuid", "/dev/disk/by-id", "/sys/block")
        {
        }

        /// <summary>Testable constructor with injectable paths.</summary>
        internal LinuxStorageDeviceDiscovery(
            IFileSystemCapacityProbe capacityProbe,
            string mountInfoPath,
            string byUuidDir,
            string byIdDir,
            string sysBlockDir)
        {
            ArgumentNullException.ThrowIfNull(capacityProbe);
            _capacityProbe = capacityProbe;
            _mountInfoPath = mountInfoPath;
            _byUuidDir = byUuidDir;
            _byIdDir = byIdDir;
            _sysBlockDir = sysBlockDir;
        }

        /// <inheritdoc />
        public string PlatformName => "linux";

        /// <inheritdoc />
        public bool SupportsPhysicalIdentity => true;

        /// <inheritdoc />
        public StorageDeviceObservation Observe(
            string configuredPath,
            string? expectedWwn,
            string? expectedSerial,
            string? expectedFilesystemUuid)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
            var path = configuredPath.Trim();
            var mount = LinuxStorageMountInspector.InspectPath(
                path,
                expectedFilesystemUuid,
                _mountInfoPath,
                _byUuidDir);
            if (!mount.IsMountPoint)
            {
                return new StorageDeviceObservation(
                    path,
                    Present: Directory.Exists(path),
                    PhysicalDeviceIdentity.Unknown,
                    Filesystem: null,
                    UnexpectedDevice: false,
                    Detail: mount.Error ?? "Configured path is not a mount point.");
            }

            var capacity = _capacityProbe.Probe(path);
            var physical = ResolvePhysical(mount.SourceDevice);
            var fs = new FilesystemIdentity(
                mount.FilesystemUuid,
                mount.FilesystemType,
                path,
                IsMountPoint: true,
                capacity.Available ? capacity.TotalBytes : 0,
                capacity.Available ? capacity.UsedBytes : 0,
                capacity.Available ? capacity.AvailableBytes : 0,
                capacity.Available,
                capacity.Error);

            var unexpected = false;
            var detail = capacity.Error;
            if (!string.IsNullOrWhiteSpace(expectedFilesystemUuid)
                && !string.Equals(
                    fs.NormalizedUuid,
                    expectedFilesystemUuid.Trim().ToLowerInvariant(),
                    StringComparison.Ordinal))
            {
                unexpected = true;
                detail = "Filesystem UUID does not match inventory.";
            }

            if (physical.HasDurableKey
                && (expectedWwn is not null || expectedSerial is not null)
                && !physical.MatchesExpected(expectedWwn, expectedSerial))
            {
                unexpected = true;
                detail = "Physical identity does not match inventory.";
            }

            return new StorageDeviceObservation(
                path,
                Present: capacity.Available || mount.IsMountPoint,
                physical,
                fs,
                unexpected,
                detail);
        }

        /// <summary>Resolves WWN/serial/model/controller from by-id and sysfs for a block device.</summary>
        /// <param name="sourceDevice">Kernel source device from mountinfo.</param>
        /// <returns>Available, Unavailable, or Unknown physical identity.</returns>
        private PhysicalDeviceIdentity ResolvePhysical(string? sourceDevice)
        {
            if (string.IsNullOrWhiteSpace(sourceDevice))
            {
                return PhysicalDeviceIdentity.Unknown;
            }

            string? wwn = null;
            string? serial = null;
            string? model = null;
            string? controllerId = null;
            try
            {
                if (Directory.Exists(_byIdDir))
                {
                    foreach (var link in Directory.EnumerateFileSystemEntries(_byIdDir))
                    {
                        string target;
                        try
                        {
                            target = Path.GetFullPath(StorageRelativePath.CombineUnderCheckedSegment(_byIdDir, Path.GetFileName(link)));
                            if (File.Exists(link) || Directory.Exists(link))
                            {
                                // by-id links may name an absolute device node or a relative ../ target.
                                var linkTarget = NativeReadLink(link) ?? Path.GetFileName(link);
                                target = Path.IsPathRooted(linkTarget)
                                    ? Path.GetFullPath(linkTarget)
                                    : Path.GetFullPath(Path.Join(_byIdDir, linkTarget));
                            }
                        }
                        catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                        {
                            continue;
                        }

                        var name = Path.GetFileName(link);
                        if (!IsSameDevice(sourceDevice, link, target))
                        {
                            continue;
                        }

                        if (name.StartsWith("wwn-", StringComparison.OrdinalIgnoreCase))
                        {
                            wwn = name["wwn-".Length..];
                        }
                        else if (name.StartsWith("nvme-eui.", StringComparison.OrdinalIgnoreCase))
                        {
                            wwn = name;
                        }
                        else if (name.Contains("-", StringComparison.Ordinal)
                                 && !name.StartsWith("lvm-", StringComparison.OrdinalIgnoreCase)
                                 && !name.StartsWith("dm-", StringComparison.OrdinalIgnoreCase)
                                 && !name.Contains("part", StringComparison.OrdinalIgnoreCase))
                        {
                            // ata-MODEL_SERIAL form — use trailing serial segment when present.
                            var idx = name.LastIndexOf('_');
                            if (idx > 0 && idx < name.Length - 1 && serial is null)
                            {
                                serial = name[(idx + 1)..];
                            }
                        }
                    }
                }

                var block = ResolveBlockName(sourceDevice);
                if (!string.IsNullOrWhiteSpace(block))
                {
                    model = ReadSysfs(StorageRelativePath.CombineUnderCheckedSegment(_sysBlockDir, block, "device", "model"));
                    serial ??= ReadSysfs(StorageRelativePath.CombineUnderCheckedSegment(_sysBlockDir, block, "device", "serial"));
                    controllerId = ResolveControllerId(block);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Conservative: leave fields null rather than inventing identity.
            }

            if (string.IsNullOrWhiteSpace(wwn) && string.IsNullOrWhiteSpace(serial))
            {
                return PhysicalDeviceIdentity.PlatformUnavailable(sourceDevice, controllerId);
            }

            return new PhysicalDeviceIdentity(
                PhysicalIdentityAvailability.Available,
                wwn,
                serial,
                model,
                sourceDevice,
                controllerId);
        }

        /// <summary>Walks sysfs parents for a host/pci adapter name.</summary>
        /// <param name="blockName">Block device basename (for example sda).</param>
        /// <returns>Controller id when found; otherwise null.</returns>
        private string? ResolveControllerId(string blockName)
        {
            try
            {
                var deviceLink = StorageRelativePath.CombineUnderCheckedSegment(_sysBlockDir, blockName, "device");
                if (!Directory.Exists(deviceLink) && !File.Exists(deviceLink))
                {
                    return null;
                }

                // Walk to a host adapter directory name when present.
                var current = new DirectoryInfo(StorageRelativePath.CombineUnderCheckedSegment(_sysBlockDir, blockName));
                for (var i = 0; i < 8 && current.Parent is not null; i++)
                {
                    current = current.Parent;
                    if (current.Name.StartsWith("host", StringComparison.Ordinal)
                        || current.Name.StartsWith("pci", StringComparison.OrdinalIgnoreCase))
                    {
                        return current.Name.ToLowerInvariant();
                    }
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }

            return null;
        }

        /// <summary>Reads and trims a sysfs attribute file.</summary>
        /// <param name="path">Absolute sysfs path.</param>
        /// <returns>Trimmed text, or null on absence/error.</returns>
        private static string? ReadSysfs(string path)
        {
            try
            {
                if (!File.Exists(path))
                {
                    return null;
                }

                return File.ReadAllText(path).Trim();
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                return null;
            }
        }

        /// <summary>Maps a partition device path to its parent block name.</summary>
        /// <param name="sourceDevice">Device path (for example /dev/sda1).</param>
        /// <returns>Parent block name when recognized.</returns>
        private static string? ResolveBlockName(string sourceDevice)
        {
            try
            {
                var full = Path.GetFullPath(sourceDevice);
                var name = Path.GetFileName(full);
                // nvme0n1p1 → nvme0n1; sda1 → sda
                var match = Regex.Match(name, @"^(nvme\d+n\d+)p\d+$", RegexOptions.CultureInvariant);
                if (match.Success)
                {
                    return match.Groups[1].Value;
                }

                match = Regex.Match(name, @"^([a-z]+)\d+$", RegexOptions.CultureInvariant);
                if (match.Success)
                {
                    return match.Groups[1].Value;
                }

                return name;
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                return null;
            }
        }

        /// <summary>Whether a by-id symlink target refers to the same device as sourceDevice.</summary>
        /// <param name="sourceDevice">Mountinfo source device.</param>
        /// <param name="byIdLink">by-id entry path.</param>
        /// <param name="resolvedTarget">Resolved symlink target.</param>
        /// <returns><see langword="true"/> when they match.</returns>
        private static bool IsSameDevice(string sourceDevice, string byIdLink, string resolvedTarget)
        {
            try
            {
                var sourceFull = Path.GetFullPath(sourceDevice);
                if (string.Equals(sourceFull, Path.GetFullPath(resolvedTarget), StringComparison.Ordinal))
                {
                    return true;
                }

                // Compare by basename when symlink resolution differs.
                return string.Equals(
                    Path.GetFileName(sourceFull),
                    Path.GetFileName(resolvedTarget),
                    StringComparison.Ordinal);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                return string.Equals(Path.GetFileName(sourceDevice), Path.GetFileName(byIdLink), StringComparison.Ordinal);
            }
        }

        /// <summary>Resolves a symlink to its final target path.</summary>
        /// <param name="path">Symlink path.</param>
        /// <returns>Final target full name, or null on failure.</returns>
        private static string? NativeReadLink(string path)
        {
            try
            {
                return File.ResolveLinkTarget(path, returnFinalTarget: true)?.FullName;
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                return null;
            }
        }
    }

    /// <summary>Linux mountinfo-based mount inspector.</summary>
    [SupportedOSPlatform("linux")]
    public sealed class LinuxStorageMountInspector : IStorageMountInspector
    {
        /// <summary>Path to mountinfo (default /proc/self/mountinfo).</summary>
        private readonly string _mountInfoPath;

        /// <summary>Directory of filesystem UUID symlinks.</summary>
        private readonly string _byUuidDir;

        /// <summary>Creates an inspector with default paths.</summary>
        public LinuxStorageMountInspector()
            : this("/proc/self/mountinfo", "/dev/disk/by-uuid")
        {
        }

        /// <summary>Testable constructor.</summary>
        internal LinuxStorageMountInspector(string mountInfoPath, string byUuidDir)
        {
            _mountInfoPath = mountInfoPath;
            _byUuidDir = byUuidDir;
        }

        /// <inheritdoc />
        public StorageMountInspectionResult Inspect(string configuredPath, string? expectedFilesystemUuid) =>
            InspectPath(configuredPath, expectedFilesystemUuid, _mountInfoPath, _byUuidDir) switch
            {
                var r => new StorageMountInspectionResult(r.IsMountPoint, r.FilesystemUuid, r.FilesystemType, r.Error),
            };

        /// <summary>Inspects mountinfo for an exact mount-point match and optional UUID check.</summary>
        /// <param name="configuredPath">Configured mount path.</param>
        /// <param name="expectedFilesystemUuid">Expected UUID when inventory-bound.</param>
        /// <param name="mountInfoPath">Path to mountinfo.</param>
        /// <param name="byUuidDir">by-uuid directory.</param>
        /// <returns>Mount inspection result including source device.</returns>
        internal static LinuxMountInfo InspectPath(
            string configuredPath,
            string? expectedFilesystemUuid,
            string mountInfoPath,
            string byUuidDir)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
            var path = configuredPath.Trim().TrimEnd('/');
            if (path.Length == 0)
            {
                path = "/";
            }

            if (!File.Exists(mountInfoPath))
            {
                return new LinuxMountInfo(false, null, null, null, "mountinfo unavailable.");
            }

            string? bestMount = null;
            string? source = null;
            string? fsType = null;
            foreach (var line in File.ReadLines(mountInfoPath))
            {
                // mountinfo: … mountpoint options - fstype source superopts
                var sep = line.IndexOf(" - ", StringComparison.Ordinal);
                if (sep < 0)
                {
                    continue;
                }

                var left = line.AsSpan(0, sep).Trim();
                var right = line.AsSpan(sep + 3).Trim();
                var leftParts = left.ToString().Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (leftParts.Length < 5)
                {
                    continue;
                }

                var mountPoint = UnescapeMount(leftParts[4]);
                var normalizedMount = mountPoint.TrimEnd('/');
                if (normalizedMount.Length == 0)
                {
                    normalizedMount = "/";
                }

                if (!string.Equals(normalizedMount, path, StringComparison.Ordinal))
                {
                    continue;
                }

                var rightParts = right.ToString().Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (rightParts.Length < 2)
                {
                    continue;
                }

                bestMount = normalizedMount;
                fsType = rightParts[0];
                source = rightParts[1];
                break;
            }

            if (bestMount is null)
            {
                return new LinuxMountInfo(
                    false,
                    null,
                    null,
                    null,
                    "Configured path is not listed as a mount point in mountinfo (fallthrough risk).");
            }

            var uuid = ResolveUuid(source, byUuidDir);
            if (!string.IsNullOrWhiteSpace(expectedFilesystemUuid)
                && !string.Equals(uuid, expectedFilesystemUuid.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                return new LinuxMountInfo(
                    false,
                    uuid,
                    fsType,
                    source,
                    "Mounted filesystem UUID does not match inventory.");
            }

            return new LinuxMountInfo(true, uuid, fsType, source, null);
        }

        /// <summary>Finds the filesystem UUID symlink that resolves to sourceDevice.</summary>
        /// <param name="sourceDevice">Block device path.</param>
        /// <param name="byUuidDir">by-uuid directory.</param>
        /// <returns>Lowercase UUID, or null when unknown.</returns>
        private static string? ResolveUuid(string? sourceDevice, string byUuidDir)
        {
            if (string.IsNullOrWhiteSpace(sourceDevice) || !Directory.Exists(byUuidDir))
            {
                return null;
            }

            try
            {
                foreach (var entry in Directory.EnumerateFileSystemEntries(byUuidDir))
                {
                    var target = File.ResolveLinkTarget(entry, returnFinalTarget: true)?.FullName;
                    if (target is null)
                    {
                        continue;
                    }

                    if (string.Equals(Path.GetFullPath(target), Path.GetFullPath(sourceDevice), StringComparison.Ordinal)
                        || string.Equals(Path.GetFileName(target), Path.GetFileName(sourceDevice), StringComparison.Ordinal))
                    {
                        return Path.GetFileName(entry).ToLowerInvariant();
                    }
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }

            return null;
        }

        /// <summary>Unescapes mountinfo octal escapes in a mount-point field.</summary>
        /// <param name="value">Escaped mount path.</param>
        /// <returns>Unescaped path.</returns>
        private static string UnescapeMount(string value) =>
            value.Replace(@"\040", " ", StringComparison.Ordinal)
                .Replace(@"\011", "\t", StringComparison.Ordinal)
                .Replace(@"\012", "\n", StringComparison.Ordinal)
                .Replace(@"\134", "\\", StringComparison.Ordinal);

        /// <summary>Linux mountinfo observation for one configured path.</summary>
        /// <param name="IsMountPoint">Path is listed as a distinct mount point.</param>
        /// <param name="FilesystemUuid">Observed filesystem UUID when known.</param>
        /// <param name="FilesystemType">Observed filesystem type when known.</param>
        /// <param name="SourceDevice">Kernel source device from mountinfo.</param>
        /// <param name="Error">Failure reason when not a valid mount.</param>
        internal readonly record struct LinuxMountInfo(
            bool IsMountPoint,
            string? FilesystemUuid,
            string? FilesystemType,
            string? SourceDevice,
            string? Error);
    }
}
