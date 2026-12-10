using System.Text.Json.Serialization;

namespace VectorNNTPD.BackFillerService.Diagnostics
{
    /// <summary>
    /// Source-generated JSON metadata for first-chance exception export documents.
    /// </summary>
    /// <remarks>
    /// Required for Native AOT publish (<c>IL2026</c>/<c>IL3050</c>). Options match the
    /// historical reflection-based serializer: indented output and omit nulls.
    /// </remarks>
    [JsonSourceGenerationOptions(
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
    [JsonSerializable(typeof(FirstChanceExportDocument))]
    [JsonSerializable(typeof(FirstChanceFingerprintSnapshot))]
    [JsonSerializable(typeof(FirstChanceStackSample))]
    [JsonSerializable(typeof(Dictionary<string, long>))]
    [JsonSerializable(typeof(List<FirstChanceFingerprintSnapshot>))]
    [JsonSerializable(typeof(FirstChanceStackSample[]))]
    internal sealed partial class FirstChanceExceptionJsonContext : JsonSerializerContext;
}
