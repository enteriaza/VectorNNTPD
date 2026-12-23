using System.Runtime.Versioning;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Smart.Linux
{
    /// <summary>
    /// Discovers physical block devices via sysfs / by-id (not partitions).
    /// </summary>
    [SupportedOSPlatform("linux")]
    public sealed class LinuxSmartDeviceDiscovery : ISmartDeviceDiscovery
    {
        /// <summary>Volume registry for correlation.</summary>
        private readonly IStorageVolumeRegistry _volumes;
        /// <summary>Sysfs block root.</summary>
        private readonly string _sysBlock;
        /// <summary>disk/by-id directory.</summary>
        private readonly string _byId;

        /// <summary>Creates discovery with default sysfs paths.</summary>
        public LinuxSmartDeviceDiscovery(IStorageVolumeRegistry volumes)
            : this(volumes, "/sys/block", "/dev/disk/by-id")
        {
        }

        /// <summary>Testable constructor.</summary>
        internal LinuxSmartDeviceDiscovery(IStorageVolumeRegistry volumes, string sysBlock, string byId)
        {
            ArgumentNullException.ThrowIfNull(volumes);
            _volumes = volumes;
            _sysBlock = sysBlock;
            _byId = byId;
        }

        /// <inheritdoc />
        public string PlatformName => "linux";

        /// <inheritdoc />
        public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken)
        {
            var results = new List<SmartDevice>();
            if (!Directory.Exists(_sysBlock))
            {
                return results;
            }

            foreach (var entry in Directory.EnumerateDirectories(_sysBlock))
            {
                cancellationToken.ThrowIfCancellationRequested();
                var name = Path.GetFileName(entry);
                if (IsPartitionOrVirtual(name))
                {
                    continue;
                }

                var devicePath = "/dev/" + name;
                var protocol = name.StartsWith("nvme", StringComparison.OrdinalIgnoreCase)
                    ? SmartDeviceProtocol.Nvme
                    : SmartDeviceProtocol.Ata;

                string? wwn = null;
                string? serial = null;
                string? model = ReadTrim(StorageRelativePath.CombineUnder(entry, "device", "model"));
                serial = ReadTrim(StorageRelativePath.CombineUnder(entry, "device", "serial"));
                ResolveById(name, ref wwn, ref serial);

                var physical = (wwn is not null || serial is not null)
                    ? new PhysicalDeviceIdentity(
                        PhysicalIdentityAvailability.Available,
                        wwn,
                        serial,
                        model,
                        devicePath,
                        ControllerId: null)
                    : PhysicalDeviceIdentity.PlatformUnavailable(devicePath);

                var identity = SmartDeviceIdentity.FromPhysical(physical, protocol);
                Correlate(identity, out var volumeId, out var generation);
                results.Add(new SmartDevice(identity, SupportsSmart: true, volumeId, generation));
            }

            return Deduplicate(results);
        }

        /// <summary>Matches durable key to a registered volume.</summary>
        /// <param name="identity">Discovered identity.</param>
        /// <param name="volumeId">Correlated volume id.</param>
        /// <param name="generation">Correlated generation.</param>
        private void Correlate(SmartDeviceIdentity identity, out string? volumeId, out int? generation)
        {
            volumeId = null;
            generation = null;
            if (identity.DurableKey is null)
            {
                return;
            }

            foreach (var volume in _volumes.Snapshot())
            {
                var physical = volume.Physical;
                if (physical.DurableKey is not null
                    && string.Equals(physical.DurableKey, identity.DurableKey, StringComparison.Ordinal))
                {
                    volumeId = volume.VolumeId.Value;
                    generation = volume.Generation;
                    return;
                }
            }
        }

        /// <summary>Fills WWN/serial from by-id links for a block name.</summary>
        /// <param name="blockName">Block device basename.</param>
        /// <param name="wwn">WWN when found.</param>
        /// <param name="serial">Serial when found.</param>
        private void ResolveById(string blockName, ref string? wwn, ref string? serial)
        {
            if (!Directory.Exists(_byId))
            {
                return;
            }

            try
            {
                foreach (var link in Directory.EnumerateFileSystemEntries(_byId))
                {
                    var target = File.ResolveLinkTarget(link, returnFinalTarget: true)?.Name;
                    if (!string.Equals(target, blockName, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    var name = Path.GetFileName(link);
                    if (name.StartsWith("wwn-", StringComparison.OrdinalIgnoreCase))
                    {
                        wwn = name["wwn-".Length..];
                    }
                    else if (name.Contains('_', StringComparison.Ordinal)
                             && !name.Contains("part", StringComparison.OrdinalIgnoreCase))
                    {
                        var idx = name.LastIndexOf('_');
                        if (idx > 0 && idx < name.Length - 1)
                        {
                            serial ??= name[(idx + 1)..];
                        }
                    }
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>Whether a sysfs block name is a partition or virtual device to skip.</summary>
        /// <param name="name">Block name.</param>
        /// <returns><see langword="true"/> when not a physical whole disk.</returns>
        private static bool IsPartitionOrVirtual(string name)
        {
            if (name.StartsWith("loop", StringComparison.Ordinal)
                || name.StartsWith("ram", StringComparison.Ordinal)
                || name.StartsWith("dm-", StringComparison.Ordinal)
                || name.StartsWith("md", StringComparison.Ordinal))
            {
                return true;
            }

            // sda1, nvme0n1p1
            if (System.Text.RegularExpressions.Regex.IsMatch(name, @"^(sd[a-z]+|vd[a-z]+|xvd[a-z]+)\d+$"))
            {
                return true;
            }

            if (System.Text.RegularExpressions.Regex.IsMatch(name, @"^nvme\d+n\d+p\d+$"))
            {
                return true;
            }

            return false;
        }

        /// <summary>Reads and trims a sysfs file.</summary>
        /// <param name="path">File path.</param>
        /// <returns>Trimmed text, or null.</returns>
        private static string? ReadTrim(string path)
        {
            try
            {
                return File.Exists(path) ? File.ReadAllText(path).Trim() : null;
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                return null;
            }
        }

        /// <summary>Deduplicates devices that share a durable key.</summary>
        /// <param name="devices">Discovered devices.</param>
        /// <returns>Deduplicated list.</returns>
        private static IReadOnlyList<SmartDevice> Deduplicate(List<SmartDevice> devices)
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            var list = new List<SmartDevice>();
            foreach (var device in devices)
            {
                var key = device.Identity.DurableKey ?? device.Identity.DevicePath ?? Guid.NewGuid().ToString("N");
                if (seen.Add(key))
                {
                    list.Add(device);
                }
            }

            return list;
        }
    }
}
