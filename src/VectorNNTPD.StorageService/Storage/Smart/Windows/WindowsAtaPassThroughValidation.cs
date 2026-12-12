namespace VectorNNTPD.StorageService.Storage.Smart.Windows
{
    /// <summary>
    /// Fail-closed validation for Windows <c>IOCTL_ATA_PASS_THROUGH</c> responses
    /// (ATA status bits and data-in buffer provenance), matching smartmontools semantics.
    /// </summary>
    /// <remarks>
    /// DeviceIoControl success alone is insufficient: drivers may leave the data buffer
    /// untouched or return an unexpected DRQ status. RETURN STATUS (no data-in) skips
    /// magic-buffer checks; READ DATA / READ THRESHOLDS require them.
    /// Platform-neutral so unit tests can exercise synthetic buffers without Windows APIs.
    /// </remarks>
    internal static class WindowsAtaPassThroughValidation
    {
        /// <summary>ATA status register ERR bit.</summary>
        internal const byte AtaStatusErr = 0x01;

        /// <summary>ATA status register DRQ bit (unexpected after completed pass-through).</summary>
        internal const byte AtaStatusDrq = 0x08;

        /// <summary>
        /// Sentinel painted into the first data-in byte before the ioctl (smartmontools <c>0xCF</c>).
        /// </summary>
        internal const byte DataInMagic = 0xCF;

        /// <summary>
        /// Rejects ATA status with ERR and/or DRQ set after a successful DeviceIoControl.
        /// </summary>
        /// <param name="ataStatus">Returned ATA status register (<c>Curr6</c>).</param>
        /// <param name="ataError">Returned ATA error register (<c>Curr0</c>).</param>
        /// <param name="status">Collection status when rejected.</param>
        /// <param name="detail">Diagnostic distinguishing device ERR from unexpected DRQ.</param>
        /// <returns><see langword="true"/> when the status is acceptable.</returns>
        internal static bool TryAcceptAtaStatus(
            byte ataStatus,
            byte ataError,
            out SmartCollectionStatus status,
            out string? detail)
        {
            var err = (ataStatus & AtaStatusErr) != 0;
            var drq = (ataStatus & AtaStatusDrq) != 0;
            if (!err && !drq)
            {
                status = SmartCollectionStatus.Succeeded;
                detail = null;
                return true;
            }

            if (err && drq)
            {
                status = SmartCollectionStatus.UnsupportedCommand;
                detail =
                    $"ATA device error with unexpected DRQ (status=0x{ataStatus:X2} error=0x{ataError:X2}).";
                return false;
            }

            if (err)
            {
                status = SmartCollectionStatus.UnsupportedCommand;
                detail = $"ATA device error (status=0x{ataStatus:X2} error=0x{ataError:X2}).";
                return false;
            }

            status = SmartCollectionStatus.TransportError;
            detail = $"ATA unexpected DRQ after pass-through (status=0x{ataStatus:X2} error=0x{ataError:X2}).";
            return false;
        }

        /// <summary>Paints the smartmontools data-in magic into the first payload byte.</summary>
        /// <param name="dataBuffer">Data-in region following the ATA_PASS_THROUGH_EX header.</param>
        internal static void PaintDataInMagic(Span<byte> dataBuffer)
        {
            if (dataBuffer.Length > 0)
            {
                dataBuffer[0] = DataInMagic;
            }
        }

        /// <summary>
        /// Detects an untouched/sentinel data-in buffer: first byte still magic and remaining bytes zero.
        /// </summary>
        /// <param name="dataBuffer">Returned data-in region.</param>
        /// <returns><see langword="true"/> when the buffer was not filled with device data.</returns>
        internal static bool IsUntouchedOrMagicDataBuffer(ReadOnlySpan<byte> dataBuffer)
        {
            if (dataBuffer.IsEmpty)
            {
                return true;
            }

            if (dataBuffer[0] != DataInMagic)
            {
                return false;
            }

            for (var i = 1; i < dataBuffer.Length; i++)
            {
                if (dataBuffer[i] != 0)
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>
        /// Validates bytes-returned and data-in buffer provenance after a successful ioctl with payload.
        /// </summary>
        /// <param name="bytesReturned">DeviceIoControl <c>lpBytesReturned</c>.</param>
        /// <param name="expectedTotal">Header size plus data length.</param>
        /// <param name="dataBuffer">Returned data-in region.</param>
        /// <param name="detail">Failure detail when invalid.</param>
        /// <returns><see langword="true"/> when the payload is acceptable for further SMART parsing.</returns>
        internal static bool TryAcceptDataInBuffer(
            uint bytesReturned,
            int expectedTotal,
            ReadOnlySpan<byte> dataBuffer,
            out string? detail)
        {
            if (expectedTotal > 0 && bytesReturned != (uint)expectedTotal)
            {
                detail =
                    $"ATA_PASS_THROUGH output length mismatch (returned={bytesReturned} expected={expectedTotal}).";
                return false;
            }

            if (IsUntouchedOrMagicDataBuffer(dataBuffer))
            {
                detail = "ATA_PASS_THROUGH data-in buffer untouched or magic sentinel retained.";
                return false;
            }

            detail = null;
            return true;
        }
    }
}
