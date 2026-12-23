using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Cross-platform JBOD physical-disk identity resolver for migration uniqueness checks
    /// and SMART/volume durable-key association.
    /// </summary>
    public sealed class JbodPhysicalDiskIdentityResolver : IJbodPhysicalDiskIdentityResolver
    {
        /// <inheritdoc />
        public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
            var path = Path.GetFullPath(configuredPath.Trim());
            if (OperatingSystem.IsWindows())
            {
                return WindowsResolve(path);
            }

            if (OperatingSystem.IsLinux())
            {
                return LinuxResolve(path);
            }

            throw new InvalidOperationException(
                "Hot segment migration physical-disk identity is unsupported on this OS ("
                + RuntimeInformation.OSDescription
                + ").");
        }

        /// <summary>
        /// Validates that every JBOD path maps to a distinct physical disk.
        /// Throws when duplicates are found or identity cannot be resolved.
        /// </summary>
        public static IReadOnlyList<JbodPhysicalDiskIdentity> ValidateUniquePhysicalDisks(
            IJbodPhysicalDiskIdentityResolver resolver,
            IReadOnlyList<(string Path, string Label)> entries)
        {
            ArgumentNullException.ThrowIfNull(resolver);
            ArgumentNullException.ThrowIfNull(entries);
            var byKey = new Dictionary<string, JbodPhysicalDiskIdentity>(StringComparer.Ordinal);
            var resolved = new List<JbodPhysicalDiskIdentity>(entries.Count);
            foreach (var (path, label) in entries)
            {
                JbodPhysicalDiskIdentity identity;
                try
                {
                    identity = resolver.ResolveRequired(path);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    throw new InvalidOperationException(
                        "Cannot establish physical disk identity for JBOD entry '"
                        + label
                        + "' path '"
                        + path
                        + "': "
                        + ex.Message,
                        ex);
                }

                if (byKey.TryGetValue(identity.Key, out var prior))
                {
                    throw new InvalidOperationException(
                        "JBOD entries '"
                        + label
                        + "' ("
                        + path
                        + ") and a prior entry ("
                        + prior.ConfiguredPath
                        + ") resolve to the same physical disk '"
                        + identity.Key
                        + "' ("
                        + identity.Detail
                        + "). Migration requires one configured JBOD entry per independent physical device.");
                }

                byKey.Add(identity.Key, identity);
                resolved.Add(identity);
            }

            return resolved;
        }

        /// <summary>Resolves physical disk identity for a path on Windows (volume → disk).</summary>
        /// <param name="fullPath">Absolute path under a JBOD mount.</param>
        /// <returns>Resolved identity or an ambiguous/unresolved result.</returns>
        [SupportedOSPlatform("windows")]
        private static JbodPhysicalDiskIdentity WindowsResolve(string fullPath)
        {
            if (!WindowsPhysicalDiskIdentityProbe.TryResolveFromVolumePath(fullPath, out var probe, out var error))
            {
                throw new InvalidOperationException(error ?? "Windows physical disk probe failed.");
            }

            var key = "win-disk:"
                + probe.DeviceType
                + ":"
                + probe.DeviceNumber;
            var physical = WindowsPhysicalDiskIdentityProbe.ToPhysicalIdentity(in probe);
            var comparable = physical.HasDurableKey ? physical.DurableKey : null;
            var detail = "DeviceType="
                + probe.DeviceType
                + " DeviceNumber="
                + probe.DeviceNumber
                + " PartitionNumber="
                + probe.PartitionNumber
                + " physical="
                + probe.PhysicalDrivePath
                + (comparable is null ? " (no hardware serial)" : " durable=" + comparable);
            return new JbodPhysicalDiskIdentity(key, fullPath, detail, comparable);
        }

        /// <summary>Resolves physical disk identity for a path on Linux via mounts/sysfs.</summary>
        /// <param name="fullPath">Absolute path under a JBOD mount.</param>
        /// <returns>Resolved identity or an ambiguous/unresolved result.</returns>
        private static JbodPhysicalDiskIdentity LinuxResolve(string fullPath)
        {
            if (!File.Exists("/proc/self/mountinfo"))
            {
                throw new InvalidOperationException("/proc/self/mountinfo is unavailable.");
            }

            string? bestMountPoint = null;
            string? bestSource = null;
            foreach (var line in File.ReadLines("/proc/self/mountinfo"))
            {
                var sep = line.IndexOf(" - ", StringComparison.Ordinal);
                if (sep < 0)
                {
                    continue;
                }

                var fields = line.AsSpan(0, sep).ToString().Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (fields.Length < 5)
                {
                    continue;
                }

                var mountPoint = UnescapeMountField(fields[4]);
                if (!IsPathUnderMount(fullPath, mountPoint))
                {
                    continue;
                }

                if (bestMountPoint is null || mountPoint.Length > bestMountPoint.Length)
                {
                    var after = line[(sep + 3)..].Split(' ', StringSplitOptions.RemoveEmptyEntries);
                    if (after.Length < 2)
                    {
                        continue;
                    }

                    bestMountPoint = mountPoint;
                    bestSource = UnescapeMountField(after[1]);
                }
            }

            if (string.IsNullOrWhiteSpace(bestSource) || bestSource == "none")
            {
                throw new InvalidOperationException(
                    "Unable to resolve block device for JBOD path '" + fullPath + "'.");
            }

            string whole;
            try
            {
                var resolved = new FileInfo(bestSource).ResolveLinkTarget(returnFinalTarget: true)?.FullName
                    ?? bestSource;
                whole = ResolveWholeDiskSysfs(resolved)
                    ?? throw new InvalidOperationException(
                        "Unable to determine whole-disk sysfs node for '" + bestSource + "'.");
            }
            catch (Exception ex) when (ex is not InvalidOperationException)
            {
                throw new InvalidOperationException(
                    "Unable to resolve whole-disk identity for '" + bestSource + "': " + ex.Message,
                    ex);
            }

            var serialPath = StorageRelativePath.CombineUnder(whole, "device", "serial");
            var wwidPath = StorageRelativePath.CombineUnder(whole, "device", "wwid");
            if (File.Exists(wwidPath))
            {
                var wwid = File.ReadAllText(wwidPath).Trim();
                if (string.IsNullOrWhiteSpace(wwid))
                {
                    throw new InvalidOperationException("Empty wwid for " + whole);
                }

                var wwidKey = "linux-wwid:" + wwid.ToLowerInvariant();
                return new JbodPhysicalDiskIdentity(
                    wwidKey,
                    fullPath,
                    "wwid=" + wwid + " source=" + bestSource,
                    JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey(wwidKey));
            }

            if (File.Exists(serialPath))
            {
                var serial = File.ReadAllText(serialPath).Trim();
                if (string.IsNullOrWhiteSpace(serial))
                {
                    throw new InvalidOperationException("Empty serial for " + whole);
                }

                var serialKey = "linux-serial:" + serial.ToLowerInvariant();
                return new JbodPhysicalDiskIdentity(
                    serialKey,
                    fullPath,
                    "serial=" + serial + " source=" + bestSource,
                    JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey(serialKey));
            }

            var name = new DirectoryInfo(whole).Name;
            // Enumeration name only — not associable with SMART durable keys.
            return new JbodPhysicalDiskIdentity(
                "linux-disk:" + name,
                fullPath,
                "sysfs=" + whole + " source=" + bestSource + " (no wwid/serial)",
                ComparableDurableKey: null);
        }

        /// <summary>True when <paramref name="fullPath"/> is at or under <paramref name="mountPoint"/>.</summary>
        private static bool IsPathUnderMount(string fullPath, string mountPoint)
        {
            if (mountPoint == "/")
            {
                return fullPath.StartsWith('/');
            }

            var prefix = mountPoint.TrimEnd('/');
            return fullPath.Equals(prefix, StringComparison.Ordinal)
                || fullPath.StartsWith(prefix + "/", StringComparison.Ordinal);
        }

        /// <summary>Walks sysfs from a partition device to the whole-disk node when possible.</summary>
        private static string? ResolveWholeDiskSysfs(string devicePath)
        {
            var name = Path.GetFileName(devicePath);
            if (string.IsNullOrWhiteSpace(name))
            {
                return null;
            }

            var block = StorageRelativePath.CombineUnderCheckedSegment("/sys/class/block", name);
            if (!Directory.Exists(block))
            {
                return null;
            }

            var real = Directory.ResolveLinkTarget(block, returnFinalTarget: true)?.FullName ?? block;
            var dir = new DirectoryInfo(real);
            if (dir.Parent is { Name: var parentName }
                && (parentName.StartsWith("sd", StringComparison.Ordinal)
                    || parentName.StartsWith("nvme", StringComparison.Ordinal)
                    || parentName.StartsWith("vd", StringComparison.Ordinal)
                    || parentName.StartsWith("xvd", StringComparison.Ordinal)
                    || parentName.StartsWith("dm-", StringComparison.Ordinal)))
            {
                var parentBlock = StorageRelativePath.CombineUnderCheckedSegment("/sys/class/block", parentName);
                if (Directory.Exists(parentBlock))
                {
                    return Directory.ResolveLinkTarget(parentBlock, returnFinalTarget: true)?.FullName
                        ?? parentBlock;
                }
            }

            return real;
        }

        /// <summary>Unescapes octal escapes used in <c>/proc/self/mountinfo</c> fields.</summary>
        private static string UnescapeMountField(string value)
        {
            var sb = new StringBuilder(value.Length);
            for (var i = 0; i < value.Length; i++)
            {
                if (value[i] == '\\' && i + 3 < value.Length
                    && IsOctal(value[i + 1]) && IsOctal(value[i + 2]) && IsOctal(value[i + 3]))
                {
                    var code = ((value[i + 1] - '0') * 64) + ((value[i + 2] - '0') * 8) + (value[i + 3] - '0');
                    sb.Append((char)code);
                    i += 3;
                }
                else
                {
                    sb.Append(value[i]);
                }
            }

            return sb.ToString();
        }

        /// <summary>True when <paramref name="c"/> is an octal digit.</summary>
        private static bool IsOctal(char c) => c >= '0' && c <= '7';
    }
}
