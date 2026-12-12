using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Smart.Windows;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses Windows ATA PASS THROUGH request framing used by the native SMART path.
    /// </summary>
    public sealed class WindowsAtaPassThroughValidationTests
    {
        /// <summary>
        /// Verifies ata status err is rejected.
        /// </summary>
        /// <param name="status">The status argument.</param>
        /// <param name="error">Optional probe error text.</param>
        [Theory]
        [InlineData(0x51, 0x04)] // ERR set, DRQ clear (typical device error)
        [InlineData(0x01, 0x10)]
        public void AtaStatus_Err_IsRejected(byte status, byte error)
        {
            Assert.False(WindowsAtaPassThroughValidation.TryAcceptAtaStatus(
                status,
                error,
                out var collectionStatus,
                out var detail));
            Assert.Equal(SmartCollectionStatus.UnsupportedCommand, collectionStatus);
            Assert.Contains("device error", detail, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("unexpected DRQ", detail, StringComparison.Ordinal);
        }
        /// <summary>
        /// Verifies ata status drq is rejected.
        /// </summary>
        /// <param name="status">The status argument.</param>
        /// <param name="error">Optional probe error text.</param>
        [Theory]
        [InlineData(0x58, 0x00)] // BSY/DRDY/DRQ as reported in smartmontools ticket scenarios
        [InlineData(0x08, 0x00)]
        public void AtaStatus_Drq_IsRejected(byte status, byte error)
        {
            Assert.False(WindowsAtaPassThroughValidation.TryAcceptAtaStatus(
                status,
                error,
                out var collectionStatus,
                out var detail));
            Assert.Equal(SmartCollectionStatus.TransportError, collectionStatus);
            Assert.Contains("unexpected DRQ", detail, StringComparison.Ordinal);
        }
        /// <summary>
        /// Verifies ata status err and drq is rejected with combined detail.
        /// </summary>
        [Fact]
        public void AtaStatus_ErrAndDrq_IsRejectedWithCombinedDetail()
        {
            Assert.False(WindowsAtaPassThroughValidation.TryAcceptAtaStatus(
                0x09,
                0x04,
                out var collectionStatus,
                out var detail));
            Assert.Equal(SmartCollectionStatus.UnsupportedCommand, collectionStatus);
            Assert.Contains("device error", detail, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("DRQ", detail, StringComparison.Ordinal);
        }
        /// <summary>
        /// Verifies ata status valid is accepted.
        /// </summary>
        /// <param name="status">The status argument.</param>
        [Theory]
        [InlineData(0x50)] // DRDY
        [InlineData(0x40)]
        [InlineData(0x00)]
        public void AtaStatus_Valid_IsAccepted(byte status)
        {
            Assert.True(WindowsAtaPassThroughValidation.TryAcceptAtaStatus(
                status,
                0x00,
                out var collectionStatus,
                out var detail));
            Assert.Equal(SmartCollectionStatus.Succeeded, collectionStatus);
            Assert.Null(detail);
        }
        /// <summary>
        /// Verifies data in untouched magic buffer is rejected.
        /// </summary>
        [Fact]
        public void DataIn_UntouchedMagicBuffer_IsRejected()
        {
            var payload = new byte[512];
            WindowsAtaPassThroughValidation.PaintDataInMagic(payload);
            Assert.True(WindowsAtaPassThroughValidation.IsUntouchedOrMagicDataBuffer(payload));
            Assert.False(WindowsAtaPassThroughValidation.TryAcceptDataInBuffer(
                bytesReturned: 48 + 512,
                expectedTotal: 48 + 512,
                dataBuffer: payload,
                out var detail));
            Assert.Contains("magic", detail, StringComparison.OrdinalIgnoreCase);
        }
        /// <summary>
        /// Verifies data in valid smart page is accepted.
        /// </summary>
        [Fact]
        public void DataIn_ValidSmartPage_IsAccepted()
        {
            var payload = new byte[512];
            payload[0] = WindowsAtaPassThroughValidation.DataInMagic;
            payload[2] = 5; // attribute id — non-zero beyond magic
            payload[3] = 100;
            Assert.False(WindowsAtaPassThroughValidation.IsUntouchedOrMagicDataBuffer(payload));
            Assert.True(WindowsAtaPassThroughValidation.TryAcceptDataInBuffer(
                48 + 512,
                48 + 512,
                payload,
                out var detail));
            Assert.Null(detail);
        }
        /// <summary>
        /// Verifies data in length mismatch is rejected.
        /// </summary>
        [Fact]
        public void DataIn_LengthMismatch_IsRejected()
        {
            var payload = new byte[512];
            payload[10] = 1;
            Assert.False(WindowsAtaPassThroughValidation.TryAcceptDataInBuffer(
                bytesReturned: 48,
                expectedTotal: 48 + 512,
                dataBuffer: payload,
                out var detail));
            Assert.Contains("length mismatch", detail, StringComparison.OrdinalIgnoreCase);
        }
        /// <summary>
        /// Verifies return status has no data buffer contract.
        /// </summary>
        [Fact]
        public void ReturnStatus_HasNoDataBufferContract()
        {
            // RETURN STATUS is non-data: empty buffer acceptance is not required; magic checks apply
            // only to data-in commands. Status-only acceptance is covered by AtaStatus_* cases.
            Assert.True(WindowsAtaPassThroughValidation.TryAcceptAtaStatus(
                0x50,
                0x00,
                out _,
                out _));
            Assert.True(WindowsAtaPassThroughValidation.IsUntouchedOrMagicDataBuffer([]));
        }
    }
}
