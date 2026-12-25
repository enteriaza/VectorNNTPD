using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace VectorNNTPD.NumberingService.Checkpoint
{
    /// <summary>
    /// Flush/fsync helpers for checkpoint files and directory metadata.
    /// File-content flush alone is not treated as crash-safe for create or rename.
    /// </summary>
    /// <remarks>
    /// Directory metadata flush is platform-specific. On Windows the directory is opened with
    /// <c>FILE_FLAG_BACKUP_SEMANTICS</c> and flushed with <c>FlushFileBuffers</c>. On Linux the directory is opened
    /// with <c>open(O_RDONLY|O_DIRECTORY)</c> and flushed with <c>fsync</c>. <see cref="File.OpenHandle"/> cannot
    /// open a directory on Linux and is not used for that path.
    /// </remarks>
    internal static partial class DurableFile
    {
        /// <summary>Win32 <c>GENERIC_READ</c>.</summary>
        private const uint GenericRead = 0x80000000;

        /// <summary>Win32 <c>GENERIC_WRITE</c>.</summary>
        private const uint GenericWrite = 0x40000000;

        /// <summary>Win32 <c>FILE_SHARE_READ</c>.</summary>
        private const uint FileShareRead = 0x00000001;

        /// <summary>Win32 <c>FILE_SHARE_WRITE</c>.</summary>
        private const uint FileShareWrite = 0x00000002;

        /// <summary>Win32 <c>FILE_SHARE_DELETE</c>.</summary>
        private const uint FileShareDelete = 0x00000004;

        /// <summary>Win32 <c>OPEN_EXISTING</c>.</summary>
        private const uint OpenExisting = 3;

        /// <summary>
        /// Win32 <c>FILE_FLAG_BACKUP_SEMANTICS</c>. Required so <c>CreateFile</c> can open a directory handle for
        /// metadata flush.
        /// </summary>
        private const uint FileFlagBackupSemantics = 0x02000000;

        /// <summary>Linux <c>O_RDONLY</c>.</summary>
        private const int LinuxOpenReadOnly = 0;

        /// <summary>Linux x86_64 <c>O_DIRECTORY</c>. Rejects a non-directory path.</summary>
        private const int LinuxOpenDirectory = 0x10000;

        /// <summary>Linux x86_64 <c>O_CLOEXEC</c>. Prevents the directory descriptor from leaking across exec.</summary>
        private const int LinuxOpenCloseOnExec = 0x80000;

        /// <summary>Creates or truncates a file, writes bytes, and flushes to stable storage.</summary>
        /// <param name="path">Destination file path.</param>
        /// <param name="bytes">Bytes written before the stable-storage flush.</param>
        internal static void WriteAllBytesAndFlush(string path, ReadOnlySpan<byte> bytes)
        {
            using var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough);
            stream.Write(bytes);
            stream.Flush(flushToDisk: true);
        }

        /// <summary>Opens an append stream that shares the file with concurrent readers.</summary>
        /// <param name="path">File to open or create for append.</param>
        /// <returns>
        /// A write-through stream positioned at end of file. The caller owns disposal. Sharing is
        /// <see cref="FileShare.Read"/>.
        /// </returns>
        internal static FileStream OpenAppendStream(string path)
        {
            var stream = new FileStream(path, FileMode.OpenOrCreate, FileAccess.Write, FileShare.Read, 64 * 1024, FileOptions.WriteThrough);
            stream.Seek(0, SeekOrigin.End);
            return stream;
        }

        /// <summary>Appends bytes without claiming stable-storage durability.</summary>
        /// <param name="stream">Open append stream.</param>
        /// <param name="bytes">Bytes written to the stream. The caller must flush before claiming durability.</param>
        internal static void Append(FileStream stream, ReadOnlySpan<byte> bytes) => stream.Write(bytes);

        /// <summary>Flushes an open stream to stable storage.</summary>
        /// <param name="stream">Open stream whose contents must reach stable storage.</param>
        internal static void FlushToDisk(FileStream stream) => stream.Flush(flushToDisk: true);

        /// <summary>Appends bytes and flushes the file contents to stable storage.</summary>
        /// <param name="path">File to open or create for append.</param>
        /// <param name="bytes">Bytes appended and then flushed.</param>
        /// <remarks>
        /// A newly created directory entry still requires <see cref="FlushDirectory"/> on the containing directory
        /// before the create is treated as crash-safe.
        /// </remarks>
        internal static void AppendAndFlush(string path, ReadOnlySpan<byte> bytes)
        {
            using var stream = OpenAppendStream(path);
            Append(stream, bytes);
            FlushToDisk(stream);
        }

        /// <summary>
        /// Replaces <paramref name="destination"/> with <paramref name="temporary"/> after both
        /// the temporary file and the containing directory metadata have been flushed.
        /// </summary>
        /// <param name="temporary">Flushed temporary file that becomes the destination.</param>
        /// <param name="destination">Existing or new destination path.</param>
        /// <remarks>
        /// An existing destination is replaced with <see cref="File.Replace(string, string, string, bool)"/> and no
        /// backup file. A missing destination is moved. Directory metadata is then flushed so the rename survives a crash.
        /// </remarks>
        internal static void ReplaceAtomically(string temporary, string destination)
        {
            FlushExistingFile(temporary);
            if (File.Exists(destination))
            {
                File.Replace(temporary, destination, destinationBackupFileName: null, ignoreMetadataErrors: true);
            }
            else
            {
                File.Move(temporary, destination);
            }

            var directory = Path.GetDirectoryName(destination);
            if (!string.IsNullOrEmpty(directory))
            {
                FlushDirectory(directory);
            }
        }

        /// <summary>Flushes an existing file to stable storage.</summary>
        /// <param name="path">Existing file opened read-write for the flush.</param>
        internal static void FlushExistingFile(string path)
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read, 4096, FileOptions.WriteThrough);
            stream.Flush(flushToDisk: true);
        }

        /// <summary>Flushes directory metadata so a create or rename is crash-safe.</summary>
        /// <param name="directory">Directory whose metadata must reach stable storage.</param>
        /// <exception cref="IOException">
        /// Thrown when the directory cannot be opened or the metadata flush fails.
        /// </exception>
        internal static void FlushDirectory(string directory)
        {
            if (OperatingSystem.IsWindows())
            {
                FlushWindowsDirectory(directory);
                return;
            }

            FlushLinuxDirectory(directory);
        }

        /// <summary>
        /// Opens the Linux directory with <c>O_RDONLY|O_DIRECTORY</c> and flushes metadata with <c>fsync</c>.
        /// </summary>
        /// <param name="directory">Directory path.</param>
        /// <exception cref="IOException">Thrown when the directory cannot be opened or the flush fails.</exception>
        private static void FlushLinuxDirectory(string directory)
        {
            var fd = LinuxOpen(directory, LinuxOpenReadOnly | LinuxOpenDirectory | LinuxOpenCloseOnExec);
            if (fd < 0)
            {
                throw new IOException($"Unable to open checkpoint directory '{directory}' for metadata flush.");
            }

            try
            {
                if (LinuxFsync(fd) != 0)
                {
                    throw new IOException($"Unable to flush checkpoint directory metadata for '{directory}'.");
                }
            }
            finally
            {
                _ = LinuxClose(fd);
            }
        }

        /// <summary>
        /// Opens the Windows directory with <c>FILE_FLAG_BACKUP_SEMANTICS</c> and flushes metadata with
        /// <c>FlushFileBuffers</c>.
        /// </summary>
        /// <param name="directory">Directory path.</param>
        /// <exception cref="IOException">Thrown when the directory cannot be opened or the flush fails.</exception>
        private static void FlushWindowsDirectory(string directory)
        {
            using var handle = CreateFile(
                directory,
                GenericRead | GenericWrite,
                FileShareRead | FileShareWrite | FileShareDelete,
                IntPtr.Zero,
                OpenExisting,
                FileFlagBackupSemantics,
                IntPtr.Zero);
            if (handle.IsInvalid)
            {
                throw new IOException($"Unable to open checkpoint directory '{directory}' for metadata flush.");
            }

            if (!FlushFileBuffers(handle))
            {
                throw new IOException($"Unable to flush checkpoint directory metadata for '{directory}'.");
            }
        }

        /// <summary>Opens a Windows file or directory handle. Directory opens require <c>FILE_FLAG_BACKUP_SEMANTICS</c>.</summary>
        /// <param name="lpFileName">Path to open.</param>
        /// <param name="dwDesiredAccess">Win32 desired-access mask.</param>
        /// <param name="dwShareMode">Win32 share mode.</param>
        /// <param name="lpSecurityAttributes">Security attributes, or <see cref="IntPtr.Zero"/>.</param>
        /// <param name="dwCreationDisposition">Win32 creation disposition.</param>
        /// <param name="dwFlagsAndAttributes">Win32 flags. Directory metadata flush uses <c>FILE_FLAG_BACKUP_SEMANTICS</c>.</param>
        /// <param name="hTemplateFile">Template handle, or <see cref="IntPtr.Zero"/>.</param>
        /// <returns>A handle that the caller must dispose. An invalid handle is reported through <see cref="SafeHandle.IsInvalid"/>.</returns>
        [LibraryImport("kernel32.dll", EntryPoint = "CreateFileW", SetLastError = true, StringMarshalling = StringMarshalling.Utf16)]
        private static partial SafeFileHandle CreateFile(
            string lpFileName,
            uint dwDesiredAccess,
            uint dwShareMode,
            IntPtr lpSecurityAttributes,
            uint dwCreationDisposition,
            uint dwFlagsAndAttributes,
            IntPtr hTemplateFile);

        /// <summary>Flushes buffered Windows file or directory data to stable storage.</summary>
        /// <param name="hFile">Open handle, including a directory handle opened with backup semantics.</param>
        /// <returns><see langword="true"/> when the flush succeeds.</returns>
        [LibraryImport("kernel32.dll", SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static partial bool FlushFileBuffers(SafeFileHandle hFile);

        /// <summary>Opens a Linux path. Directory metadata flush uses <c>O_RDONLY|O_DIRECTORY</c>.</summary>
        /// <param name="pathname">Path to open.</param>
        /// <param name="flags">Linux open flags.</param>
        /// <returns>A non-negative file descriptor, or a negative value on failure.</returns>
        [LibraryImport("libc", EntryPoint = "open", SetLastError = true, StringMarshalling = StringMarshalling.Utf8)]
        private static partial int LinuxOpen(string pathname, int flags);

        /// <summary>Flushes a Linux file or directory descriptor to stable storage.</summary>
        /// <param name="fd">Open descriptor, including a directory descriptor.</param>
        /// <returns>0 on success; a negative value on failure.</returns>
        [LibraryImport("libc", EntryPoint = "fsync", SetLastError = true)]
        private static partial int LinuxFsync(int fd);

        /// <summary>Closes a Linux file descriptor.</summary>
        /// <param name="fd">Descriptor returned by <see cref="LinuxOpen"/>.</param>
        /// <returns>0 on success; a negative value on failure.</returns>
        [LibraryImport("libc", EntryPoint = "close", SetLastError = true)]
        private static partial int LinuxClose(int fd);
    }
}
