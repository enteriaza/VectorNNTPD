using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    public sealed class AtaSmartParserTests
    {
        [Fact]
        public void ParseAttributes_ValidPage_PreservesRawAndThreshold()
        {
            var data = new byte[512];
            var thr = new byte[512];
            WriteAttribute(data, index: 0, id: AtaSmartParser.AttributeIds.ReallocatedSectorCount, current: 100, worst: 100, raw: 3);
            WriteAttribute(data, index: 1, id: AtaSmartParser.AttributeIds.CurrentPendingSector, current: 100, worst: 100, raw: 0);
            WriteThreshold(thr, index: 0, id: AtaSmartParser.AttributeIds.ReallocatedSectorCount, threshold: 10);
            AtaSmartParser.SealChecksum(data);
            AtaSmartParser.SealChecksum(thr);

            var attrs = AtaSmartParser.ParseAttributes(data, thr);
            var realloc = Assert.Single(attrs, static a => a.Id == AtaSmartParser.AttributeIds.ReallocatedSectorCount);
            Assert.Equal(3UL, realloc.Raw);
            Assert.Equal((byte)10, realloc.Threshold);
            Assert.Equal("ReallocatedSectorCount", realloc.Name);
            Assert.Contains(attrs, static a => a.Id == AtaSmartParser.AttributeIds.CurrentPendingSector);
        }

        [Fact]
        public void ParseAttributes_InvalidChecksum_Throws()
        {
            var data = new byte[512];
            WriteAttribute(data, 0, 5, 100, 100, 1);
            data[511] = 0x42;
            Assert.Throws<InvalidDataException>(() => AtaSmartParser.ParseAttributes(data, []));
        }

        [Fact]
        public void ParseAttributes_Truncated_Throws()
        {
            Assert.Throws<InvalidDataException>(() => AtaSmartParser.ParseAttributes(new byte[100], []));
        }

        [Fact]
        public void ParseAttributes_DuplicateIds_KeepsFirst()
        {
            var data = new byte[512];
            WriteAttribute(data, 0, 5, 100, 100, 1);
            WriteAttribute(data, 1, 5, 90, 90, 9);
            AtaSmartParser.SealChecksum(data);
            var attrs = AtaSmartParser.ParseAttributes(data, [], requireChecksum: true);
            Assert.Single(attrs);
            Assert.Equal(1UL, attrs[0].Raw);
        }

        [Fact]
        public void InterpretReturnStatus_PassAndFail()
        {
            Assert.True(AtaSmartParser.InterpretReturnStatus(0x4F, 0xC2));
            Assert.False(AtaSmartParser.InterpretReturnStatus(0xF4, 0x2C));
            Assert.Null(AtaSmartParser.InterpretReturnStatus(0, 0));
        }

        [Fact]
        public void Sense_EmptyOrUnavailable_FailsClosed()
        {
            Assert.False(AtaSmartParser.TryExtractAtaCylindersFromSense([], out _, out _));
            Assert.False(AtaSmartParser.TryExtractAtaCylindersFromSense(new byte[8], out _, out _));
        }

        [Fact]
        public void Sense_ValidDescriptorWithinFirst32Bytes()
        {
            var sense = new byte[32];
            sense[0] = 0x72;
            sense[7] = 14;
            sense[8] = 0x09;
            sense[9] = 0x0C;
            sense[8 + 9] = 0x4F;
            sense[8 + 11] = 0xC2;
            Assert.True(AtaSmartParser.TryExtractAtaCylindersFromSense(sense, out var low, out var high));
            Assert.Equal(0x4F, low);
            Assert.Equal(0xC2, high);
        }

        [Fact]
        public void Sense_DescriptorBeyondByte32_RequiresLargerReturnedLength()
        {
            var sense = new byte[64];
            sense[0] = 0x72;
            // First descriptor: type + len 22 → ends at offset 32; ATA return begins at 32.
            sense[7] = 40; // declared additional length covers through the ATA descriptor
            sense[8] = 0x00;
            sense[9] = 22;
            sense[32] = 0x09;
            sense[33] = 0x0C;
            sense[32 + 9] = 0xF4;
            sense[32 + 11] = 0x2C;

            Assert.False(AtaSmartParser.TryExtractAtaCylindersFromSense(sense.AsSpan(0, 32), out _, out _));
            Assert.True(AtaSmartParser.TryExtractAtaCylindersFromSense(sense.AsSpan(0, 46), out var low, out var high));
            Assert.Equal(0xF4, low);
            Assert.Equal(0x2C, high);
        }

        [Fact]
        public void Sense_TruncatedDescriptor_FailsClosed()
        {
            var sense = new byte[20];
            sense[0] = 0x72;
            sense[7] = 20;
            sense[8] = 0x09;
            sense[9] = 0x0C; // claims 12 payload bytes but buffer ends early
            Assert.False(AtaSmartParser.TryExtractAtaCylindersFromSense(sense, out _, out _));
        }

        [Fact]
        public void Sense_InvalidDescriptorLength_FailsClosed()
        {
            var sense = new byte[32];
            sense[0] = 0x72;
            sense[7] = 14;
            sense[8] = 0x09;
            sense[9] = 0; // invalid zero length
            Assert.False(AtaSmartParser.TryExtractAtaCylindersFromSense(sense, out _, out _));
        }

        private static void WriteAttribute(byte[] page, int index, byte id, byte current, byte worst, ulong raw)
        {
            var offset = 2 + (index * 12);
            page[offset] = id;
            page[offset + 3] = current;
            page[offset + 4] = worst;
            for (var i = 0; i < 6; i++)
            {
                page[offset + 5 + i] = (byte)((raw >> (8 * i)) & 0xFF);
            }
        }

        private static void WriteThreshold(byte[] page, int index, byte id, byte threshold)
        {
            var offset = 2 + (index * 12);
            page[offset] = id;
            page[offset + 1] = threshold;
        }
    }
}
