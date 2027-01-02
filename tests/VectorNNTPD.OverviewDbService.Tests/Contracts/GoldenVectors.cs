using System.Text.Json;

namespace VectorNNTPD.OverviewDbService.Tests.Contracts
{
    internal static class GoldenVectors
    {
        private static readonly JsonDocument Document = JsonDocument.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "vectors.json")));

        internal static byte[] Bytes(string name) => Convert.FromHexString(Document.RootElement.GetProperty(name).GetString()!);

        internal static string Text(string name) => Document.RootElement.GetProperty(name).GetString()!;

        internal static long Int64(string name) => Document.RootElement.GetProperty(name).GetInt64();
    }
}
