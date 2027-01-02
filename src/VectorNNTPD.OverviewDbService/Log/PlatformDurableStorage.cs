using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>
    /// Durable flush using <see cref="FileStream.Flush(bool)"/> and a directory flush where the platform supports it.
    /// </summary>
    public sealed class PlatformDurableStorage : IDurableStorage
    {
        private const uint GenericWrite = 0x40000000;
        private const uint FileShareReadWriteDelete = 0x00000001 | 0x00000002 | 0x00000004;
        private const uint OpenExisting = 3;
        private const uint FileFlagBackupSemantics = 0x02000000;

        /// <summary>Shared platform implementation.</summary>
        public static PlatformDurableStorage Instance { get; } = new();

        /// <inheritdoc />
        public void FlushFile(FileStream stream)
        {
            stream.Flush(flushToDisk: true);
        }

        /// <inheritdoc />
        public void FlushDirectory(string directory)
        {
            if (OperatingSystem.IsWindows())
            {
                FlushWindowsDirectory(directory);
                return;
            }

            FlushUnixDirectory(directory);
        }

        private static void FlushWindowsDirectory(string directory)
        {
            using var handle = CreateFile(
                directory,
                GenericWrite,
                FileShareReadWriteDelete,
                IntPtr.Zero,
                OpenExisting,
                FileFlagBackupSemantics,
                IntPtr.Zero);
            if (handle.IsInvalid)
            {
                throw new IOException($"Unable to open directory '{directory}' for durable flush. Win32 error {Marshal.GetLastPInvokeError()}.");
            }

            if (!FlushFileBuffers(handle))
            {
                throw new IOException($"Unable to flush directory '{directory}'. Win32 error {Marshal.GetLastPInvokeError()}.");
            }
        }

        private static void FlushUnixDirectory(string directory)
        {
            var fd = Open(directory, 0);
            if (fd < 0)
            {
                throw new IOException($"Unable to open directory '{directory}' for durable flush.");
            }

            try
            {
                if (Fsync(fd) != 0)
                {
                    throw new IOException($"Unable to fsync directory '{directory}'.");
                }
            }
            finally
            {
                _ = Close(fd);
            }
        }

        [DllImport("kernel32.dll", EntryPoint = "CreateFileW", CharSet = CharSet.Unicode, SetLastError = true)]
        private static extern SafeFileHandle CreateFile(
            string lpFileName,
            uint dwDesiredAccess,
            uint dwShareMode,
            IntPtr lpSecurityAttributes,
            uint dwCreationDisposition,
            uint dwFlagsAndAttributes,
            IntPtr hTemplateFile);

        [DllImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static extern bool FlushFileBuffers(SafeFileHandle hFile);

        [DllImport("libc", EntryPoint = "open", SetLastError = true)]
        private static extern int Open(string pathname, int flags);

        [DllImport("libc", EntryPoint = "fsync", SetLastError = true)]
        private static extern int Fsync(int fd);

        [DllImport("libc", EntryPoint = "close", SetLastError = true)]
        private static extern int Close(int fd);
    }
}
