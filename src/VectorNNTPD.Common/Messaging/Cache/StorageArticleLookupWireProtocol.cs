using System.Buffers;
using System.Text.Encodings.Web;
using System.Text.Json;
using VectorNNTPD.Common.Articles;

namespace VectorNNTPD.Common.Messaging.Cache
{
    /// <summary>
    /// Canonical compact System.Text.Json contracts for StorageServer article-lookup v1 bodies.
    /// </summary>
    /// <remarks>
    /// Request properties: <c>version</c>, <c>requestId</c>, <c>articleId</c>.
    /// Response properties: <c>version</c>, <c>requestId</c>, <c>serverId</c>, <c>fqdn</c>,
    /// <c>articleId</c>, <c>listenerPort</c>. A response that includes <c>uri</c> is rejected.
    /// AMQP <c>CorrelationId</c>, <c>ReplyTo</c>, and
    /// <c>Expiration</c> are never JSON fields.
    /// </remarks>
    internal static class StorageArticleLookupWireProtocol
    {
        /// <summary>Current application protocol version.</summary>
        public const int CurrentVersion = 1;

        /// <summary>AMQP <c>ContentType</c> for lookup bodies.</summary>
        public const string JsonContentType = "application/json";

        /// <summary>Serializes a version-1 lookup request.</summary>
        internal static byte[] SerializeRequestV1(StorageArticleLookupRequest request)
        {
            ArgumentNullException.ThrowIfNull(request);
            if (request.Version != CurrentVersion)
            {
                throw new InvalidOperationException($"Unsupported storage lookup request version '{request.Version}'.");
            }

            if (request.RequestId == Guid.Empty)
            {
                throw new InvalidOperationException("Storage lookup request requires a non-empty requestId.");
            }

            var writer = new ArrayBufferWriter<byte>();
            using var jsonWriter = CreateWriter(writer);
            jsonWriter.WriteStartObject();
            jsonWriter.WriteNumber("version", request.Version);
            jsonWriter.WriteString("requestId", request.RequestId);
            jsonWriter.WriteString("articleId", request.ArticleId.ToLowerHexString());
            jsonWriter.WriteEndObject();
            jsonWriter.Flush();
            return writer.WrittenSpan.ToArray();
        }

        /// <summary>Attempts to parse a version-1 lookup request.</summary>
        internal static bool TryParseRequestV1(
            ReadOnlySpan<byte> payload,
            out StorageArticleLookupRequest? request,
            out string reason)
        {
            request = null;
            reason = "Lookup request payload is empty.";
            if (payload.IsEmpty)
            {
                return false;
            }

            if (!TryParseObject(payload, out var document, out reason))
            {
                return false;
            }

            using (document)
            {
                var root = document.RootElement;
                if (!TryReadVersion(root, out var version, out reason) || version != CurrentVersion)
                {
                    reason = $"Unsupported storage lookup request version '{version}'.";
                    return false;
                }

                if (!TryReadGuid(root, "requestId", out var requestId, out reason) || requestId == Guid.Empty)
                {
                    reason = "Lookup request requestId must be a non-empty UUID.";
                    return false;
                }

                if (!TryReadArticleId(root, out var articleId, out reason))
                {
                    return false;
                }

                request = new StorageArticleLookupRequest(version, requestId, articleId);
                reason = string.Empty;
                return true;
            }
        }

        /// <summary>Serializes a version-1 positive lookup response.</summary>
        internal static byte[] SerializeResponseV1(StorageArticleLookupResponse response)
        {
            ArgumentNullException.ThrowIfNull(response);
            if (response.Version != CurrentVersion)
            {
                throw new InvalidOperationException($"Unsupported storage lookup response version '{response.Version}'.");
            }

            if (response.RequestId == Guid.Empty)
            {
                throw new InvalidOperationException("Storage lookup response requires a non-empty requestId.");
            }

            if (response.ServerId <= 0)
            {
                throw new InvalidOperationException("Storage lookup response requires a positive serverId.");
            }

            if (string.IsNullOrWhiteSpace(response.Fqdn))
            {
                throw new InvalidOperationException("Storage lookup response requires a non-empty fqdn.");
            }

            if (!CacheEndpointFields.IsCanonicalFqdn(response.Fqdn))
            {
                throw new InvalidOperationException("Storage lookup response requires a canonical fqdn.");
            }

            if (!CacheEndpointFields.IsCanonicalPort(response.ListenerPort))
            {
                throw new InvalidOperationException("Storage lookup response requires a listenerPort in the range 1–65535.");
            }

            var writer = new ArrayBufferWriter<byte>();
            using var jsonWriter = CreateWriter(writer);
            jsonWriter.WriteStartObject();
            jsonWriter.WriteNumber("version", response.Version);
            jsonWriter.WriteString("requestId", response.RequestId);
            jsonWriter.WriteNumber("serverId", response.ServerId);
            jsonWriter.WriteString("fqdn", response.Fqdn);
            jsonWriter.WriteString("articleId", response.ArticleId.ToLowerHexString());
            jsonWriter.WriteNumber("listenerPort", response.ListenerPort);
            jsonWriter.WriteEndObject();
            jsonWriter.Flush();
            return writer.WrittenSpan.ToArray();
        }

        /// <summary>Attempts to parse a version-1 positive lookup response.</summary>
        internal static bool TryParseResponseV1(
            ReadOnlySpan<byte> payload,
            out StorageArticleLookupResponse? response,
            out string reason)
        {
            response = null;
            reason = "Lookup response payload is empty.";
            if (payload.IsEmpty)
            {
                return false;
            }

            if (!TryParseObject(payload, out var document, out reason))
            {
                return false;
            }

            using (document)
            {
                var root = document.RootElement;
                if (!TryReadVersion(root, out var version, out reason) || version != CurrentVersion)
                {
                    reason = $"Unsupported storage lookup response version '{version}'.";
                    return false;
                }

                if (!TryReadGuid(root, "requestId", out var requestId, out reason) || requestId == Guid.Empty)
                {
                    reason = "Lookup response requestId must be a non-empty UUID.";
                    return false;
                }

                if (!TryReadInt32(root, "serverId", out var serverId, out reason) || serverId <= 0)
                {
                    reason = "Lookup response serverId must be a positive integer.";
                    return false;
                }

                if (!TryReadString(root, "fqdn", out var fqdn, out reason) || string.IsNullOrWhiteSpace(fqdn))
                {
                    reason = "Lookup response fqdn is required.";
                    return false;
                }

                if (!TryReadArticleId(root, out var articleId, out reason))
                {
                    return false;
                }

                if (root.TryGetProperty("uri", out _))
                {
                    reason = "Lookup response must not include 'uri'.";
                    return false;
                }

                if (root.TryGetProperty("vatpPort", out _))
                {
                    reason = "Lookup response must not include 'vatpPort'; use 'listenerPort'.";
                    return false;
                }

                if (!TryReadInt32(root, "listenerPort", out var listenerPort, out reason)
                    || !CacheEndpointFields.IsCanonicalPort(listenerPort))
                {
                    reason = "Lookup response listenerPort must be an integer in the range 1–65535.";
                    return false;
                }

                if (!CacheEndpointFields.IsCanonicalFqdn(fqdn))
                {
                    reason = "Lookup response fqdn must be a lowercase dotted DNS name.";
                    return false;
                }

                response = new StorageArticleLookupResponse(
                    version,
                    requestId,
                    serverId,
                    fqdn.Trim(),
                    articleId,
                    listenerPort);
                reason = string.Empty;
                return true;
            }
        }

        /// <summary>Creates a compact UTF-8 writer. Validation stays enabled; HTML escaping is relaxed.</summary>
        /// <param name="writer">Buffer that receives the lookup JSON.</param>
        /// <returns>A writer the caller must dispose after flushing.</returns>
        private static Utf8JsonWriter CreateWriter(ArrayBufferWriter<byte> writer) =>
            new(writer, new JsonWriterOptions
            {
                Indented = false,
                SkipValidation = false,
                Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            });

        /// <summary>Parses <paramref name="payload"/> as a JSON object.</summary>
        /// <param name="payload">UTF-8 lookup body. Copied into an array for <see cref="JsonDocument.Parse(System.ReadOnlyMemory{byte}, JsonDocumentOptions)"/>.</param>
        /// <param name="document">Parsed document on success. The caller disposes it. Default when parsing fails.</param>
        /// <param name="reason">Empty on success; otherwise why the payload was rejected.</param>
        /// <returns><see langword="false"/> for invalid JSON or a non-object root. The document is disposed in the failure path.</returns>
        private static bool TryParseObject(ReadOnlySpan<byte> payload, out JsonDocument document, out string reason)
        {
            reason = string.Empty;
            try
            {
                document = JsonDocument.Parse(payload.ToArray());
            }
            catch (JsonException)
            {
                document = null!;
                reason = "Payload was not valid JSON.";
                return false;
            }

            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                document.Dispose();
                document = null!;
                reason = "Payload root must be a JSON object.";
                return false;
            }

            return true;
        }

        /// <summary>Reads the integer <c>version</c> property.</summary>
        /// <param name="root">Lookup object.</param>
        /// <param name="version">Parsed version. Unchanged meaning on failure is the default 0 from <see cref="TryReadInt32"/>.</param>
        /// <param name="reason">Empty on success; otherwise a missing-property or type error.</param>
        /// <returns><see langword="true"/> when <c>version</c> is a JSON integer that fits in <see cref="int"/>.</returns>
        private static bool TryReadVersion(JsonElement root, out int version, out string reason) =>
            TryReadInt32(root, "version", out version, out reason);

        /// <summary>Reads <c>articleId</c> as a 64-character lowercase hexadecimal <see cref="ArticleId"/>.</summary>
        /// <param name="root">Lookup object.</param>
        /// <param name="articleId">Parsed id on success; otherwise the default value.</param>
        /// <param name="reason">Empty on success; otherwise a missing, non-string, or malformed id error.</param>
        /// <returns><see langword="true"/> when <see cref="ArticleId.TryParseLowerHex(ReadOnlySpan{char}, out ArticleId)"/> accepts the property.</returns>
        private static bool TryReadArticleId(JsonElement root, out ArticleId articleId, out string reason)
        {
            articleId = default;
            if (!TryReadString(root, "articleId", out var hex, out reason))
            {
                return false;
            }

            if (!ArticleId.TryParseLowerHex(hex, out articleId))
            {
                reason = "Property 'articleId' is not a 64-character lowercase hexadecimal ArticleId.";
                return false;
            }

            return true;
        }

        /// <summary>Reads <paramref name="name"/> as a GUID string.</summary>
        /// <param name="root">Lookup object.</param>
        /// <param name="name">Property name, such as <c>requestId</c> or <c>serverId</c>.</param>
        /// <param name="value">Parsed GUID on success; <see cref="Guid.Empty"/> on failure.</param>
        /// <param name="reason">Empty on success; otherwise a missing, non-string, or non-UUID error.</param>
        /// <returns><see langword="true"/> when <see cref="Guid.TryParse(string?, out Guid)"/> accepts the property.</returns>
        private static bool TryReadGuid(JsonElement root, string name, out Guid value, out string reason)
        {
            value = Guid.Empty;
            if (!TryReadString(root, name, out var text, out reason))
            {
                return false;
            }

            if (!Guid.TryParse(text, out value))
            {
                reason = $"Property '{name}' is not a UUID.";
                return false;
            }

            return true;
        }

        /// <summary>Reads <paramref name="name"/> as a JSON number that fits in <see cref="int"/>.</summary>
        /// <param name="root">Lookup object.</param>
        /// <param name="name">Required property name.</param>
        /// <param name="value">Parsed integer on success; 0 on failure.</param>
        /// <param name="reason">Empty on success; otherwise a missing-property or type error.</param>
        /// <returns><see langword="false"/> when the property is absent or not an <see cref="int"/> JSON number.</returns>
        private static bool TryReadInt32(JsonElement root, string name, out int value, out string reason)
        {
            value = 0;
            reason = string.Empty;
            if (!root.TryGetProperty(name, out var property))
            {
                reason = $"Payload is missing '{name}'.";
                return false;
            }

            if (property.ValueKind != JsonValueKind.Number || !property.TryGetInt32(out value))
            {
                reason = $"Property '{name}' must be an integer.";
                return false;
            }

            return true;
        }

        /// <summary>Reads <paramref name="name"/> as a JSON string. A JSON null string becomes empty.</summary>
        /// <param name="root">Lookup object.</param>
        /// <param name="name">Required property name.</param>
        /// <param name="value">Property text on success; empty on failure.</param>
        /// <param name="reason">Empty on success; otherwise a missing-property or type error.</param>
        /// <returns><see langword="false"/> when the property is absent or not a string.</returns>
        private static bool TryReadString(JsonElement root, string name, out string value, out string reason)
        {
            value = string.Empty;
            reason = string.Empty;
            if (!root.TryGetProperty(name, out var property))
            {
                reason = $"Payload is missing '{name}'.";
                return false;
            }

            if (property.ValueKind != JsonValueKind.String)
            {
                reason = $"Property '{name}' must be a string.";
                return false;
            }

            value = property.GetString() ?? string.Empty;
            return true;
        }
    }
}
