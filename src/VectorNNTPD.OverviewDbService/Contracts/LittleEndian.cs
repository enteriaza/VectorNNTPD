using System.Buffers.Binary;

namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Little-endian readers and writers used by the version 1 codecs.
    /// </summary>
    internal static class LittleEndian
    {
        internal static ushort ReadUInt16(ReadOnlySpan<byte> source, int offset) =>
            BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(offset, 2));

        internal static uint ReadUInt32(ReadOnlySpan<byte> source, int offset) =>
            BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(offset, 4));

        internal static ulong ReadUInt64(ReadOnlySpan<byte> source, int offset) =>
            BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(offset, 8));

        internal static long ReadInt64(ReadOnlySpan<byte> source, int offset) =>
            BinaryPrimitives.ReadInt64LittleEndian(source.Slice(offset, 8));

        internal static void WriteUInt16(Span<byte> destination, int offset, ushort value) =>
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(offset, 2), value);

        internal static void WriteUInt32(Span<byte> destination, int offset, uint value) =>
            BinaryPrimitives.WriteUInt32LittleEndian(destination.Slice(offset, 4), value);

        internal static void WriteUInt64(Span<byte> destination, int offset, ulong value) =>
            BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(offset, 8), value);

        internal static void WriteInt64(Span<byte> destination, int offset, long value) =>
            BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(offset, 8), value);
    }
}
