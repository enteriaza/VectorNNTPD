using System.Text;
using System.Text.Json;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Benchmarks.ArticleWork
{
    /// <summary>
    /// Reports managed bytes allocated by one valid Article Work parse.
    /// The counts are diagnostic. They are not a correctness contract.
    /// Not part of the ordinary unit-test or Coverlet suite; run this project explicitly.
    /// </summary>
    public sealed class ArticleWorkRequestParserAllocationProbe
    {
        private const string CanonicalRequestJson =
            """{"version":1,"requestId":"7c1cb8a0-95f9-4c13-8e53-339773e3afaa","messageId":"<12345@example.invalid>","backbone":"Giganews"}""";

        private const string CanonicalRequestId = "7c1cb8a0-95f9-4c13-8e53-339773e3afaa";
        private const string CanonicalCorrelationId = "61d4b5f6-8b24-4c14-8d40-741a378abfc8";
        private const string CanonicalReplyTo = "nntpd.01.0123456789abcdef0123456789abcdef.rpc";

        /// <summary>Writes per-parse allocation counts for the reader path and a JsonDocument comparison.</summary>
        [Fact]
        public void Valid_payload_allocation_is_reported()
        {
            var delivery = CreateCanonicalDelivery();
            const int warmup = 100;
            const int iterations = 1000;
            for (var i = 0; i < warmup; i++)
            {
                _ = ArticleWorkRequestParser.Parse(delivery, "Giganews", 1024);
                _ = ParseWithJsonDocument(delivery.Body);
            }

            var readerBytes = Measure(iterations, () => ArticleWorkRequestParser.Parse(delivery, "Giganews", 1024).Request!.MessageId.Length);
            var documentBytes = Measure(iterations, () => ParseWithJsonDocument(delivery.Body).Request!.MessageId.Length);

            var readerPerParse = readerBytes / (double)iterations;
            var documentPerParse = documentBytes / (double)iterations;
            Console.WriteLine(
                $"ArticleWorkRequestParser.Parse iterations={iterations} allocated={readerBytes} perParse={readerPerParse:F1}");
            Console.WriteLine(
                $"JsonDocument comparison iterations={iterations} allocated={documentBytes} perParse={documentPerParse:F1}");
            Console.WriteLine(
                "Measured after warmup on this thread. Both sides return ArticleWorkParseResult for the canonical payload. The JsonDocument side also copies requestId. It does not run the former parser.");

            Assert.True(ArticleWorkRequestParser.Parse(delivery, "Giganews", 1024).IsValid);
        }

        private static RabbitMqManualAckDelivery CreateCanonicalDelivery() =>
            new(
                7,
                Encoding.UTF8.GetBytes(CanonicalRequestJson),
                CanonicalCorrelationId,
                CanonicalReplyTo,
                ArticleWorkRequestParser.JsonContentType,
                CanonicalRequestId,
                Redelivered: false,
                RoutingKey: "backfiller.giganews",
                Exchange: "backfiller.giganews",
                ConsumerTag: "ctag-bench",
                Generation: 1,
                DeliveryCount: null);

        /// <summary>Builds the same request through <see cref="JsonDocument"/> so the probe can compare allocator traffic.</summary>
        private static ArticleWorkParseResult ParseWithJsonDocument(ReadOnlyMemory<byte> json)
        {
            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            var requestId = Guid.Parse(root.GetProperty("requestId").GetString()!);
            var messageId = root.GetProperty("messageId").GetString()!;
            var backbone = root.GetProperty("backbone").GetString()!;
            return ArticleWorkParseResult.Valid(new ArticleWorkRequest(1, requestId, messageId, backbone));
        }

        /// <summary>Returns bytes allocated on this thread by <paramref name="iterations"/> calls.</summary>
        private static long Measure(int iterations, Func<int> action)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var sink = 0;
            for (var i = 0; i < iterations; i++)
            {
                sink += action();
            }

            if (sink <= 0)
            {
                throw new InvalidOperationException("Measured work produced no output.");
            }

            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }
}
