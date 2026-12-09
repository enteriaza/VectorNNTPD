using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Tests.Configuration
{
    /// <summary>
    /// Locks MySQL-exclusive RabbitMQ authority: no shipped <c>VectorNNTPD.RabbitMQ.json</c>,
    /// and host primary JSON files must not contain a top-level <c>RabbitMQ</c> section.
    /// </summary>
    public sealed class SharedRabbitMqJsonTests
    {
        /// <summary>Repository source must not ship RabbitMQ JSON beside Common or any host.</summary>
        [Fact]
        public void Repository_does_not_ship_rabbitmq_json_files()
        {
            var repoRoot = FindRepositoryRoot();
            string[] relativePaths =
            [
                Path.Combine("src", "VectorNNTPD.Common", "VectorNNTPD.RabbitMQ.json"),
                Path.Combine("src", "VectorNNTPD.BackFillerService", "VectorNNTPD.RabbitMQ.json"),
                Path.Combine("src", "VectorNNTPD.ReaderService", "VectorNNTPD.RabbitMQ.json"),
                Path.Combine("src", "VectorNNTPD.TransitService", "VectorNNTPD.RabbitMQ.json"),
                Path.Combine("src", "VectorNNTPD.StorageService", "VectorNNTPD.RabbitMQ.json"),
            ];

            foreach (var relative in relativePaths)
            {
                Assert.False(
                    File.Exists(Path.Combine(repoRoot, relative)),
                    $"Unexpected RabbitMQ JSON at {relative}");
            }
        }

        /// <summary>Host primary JSON must not contain a top-level RabbitMQ section.</summary>
        [Fact]
        public void Host_primary_json_files_have_no_top_level_rabbitmq_section()
        {
            var repoRoot = FindRepositoryRoot();
            string[] hosts =
            [
                Path.Combine("src", "VectorNNTPD.BackFillerService", "VectorNNTPD.BackFillerService.json"),
                Path.Combine("src", "VectorNNTPD.ReaderService", "VectorNNTPD.ReaderService.json"),
                Path.Combine("src", "VectorNNTPD.TransitService", "VectorNNTPD.TransitService.json"),
                Path.Combine("src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.json"),
            ];

            foreach (var relative in hosts)
            {
                var json = File.ReadAllText(Path.Combine(repoRoot, relative));
                using var document = System.Text.Json.JsonDocument.Parse(json);
                Assert.False(
                    document.RootElement.TryGetProperty(RabbitMqOptions.SectionName, out _),
                    $"{relative} must not define top-level {RabbitMqOptions.SectionName}");
            }
        }

        /// <summary>MySQL workload placeholder matches the former JSON lab defaults.</summary>
        [Fact]
        public void Mysql_workload_placeholder_matches_former_json_defaults()
        {
            var workload = NntpSharedRabbitMqWorkload.Placeholder;
            Assert.Equal(1024, workload.WorkRequestMaxPayloadBytes);
            Assert.Equal(5, workload.ArticleWorkDeliveryLimit);
            Assert.Equal(10000, workload.ArticleWorkQueueMaxLength);
            Assert.Equal(60000, workload.ArticleWorkQueueMessageTtlMilliseconds);
            Assert.Null(workload.DiagnosticPayloadCorrelationId);
        }

        private static string FindRepositoryRoot()
        {
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir is not null)
            {
                if (File.Exists(Path.Combine(dir.FullName, "VectorNNTPD.slnx")))
                {
                    return dir.FullName;
                }

                dir = dir.Parent;
            }

            throw new InvalidOperationException("Could not locate VectorNNTPD.slnx from the test base directory.");
        }
    }
}
