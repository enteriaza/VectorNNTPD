using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    public sealed class StorageSpoolOptionsTests
    {
        [Fact]
        public void Bind_HotAndJbod_WindowsPaths()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["StorageSpool:Hot:Directory"] = @"C:\VectorNNTP\hot",
                    ["StorageSpool:Hot:MaxBytes"] = "1099511627776",
                    ["StorageSpool:Jbod:0:Path"] = @"E:\",
                    ["StorageSpool:MonitorInterval"] = "00:00:05",
                })
                .Build();

            var options = Bind(configuration);
            Assert.Equal(@"C:\VectorNNTP\hot", options.Hot.Directory);
            Assert.Equal(StorageSpoolOptions.DefaultHotSpoolMaxBytes, options.Hot.MaxBytes);
            Assert.Equal(@"E:\", Assert.Single(options.Jbod).Path);
            Assert.Equal(TimeSpan.FromSeconds(5), options.MonitorInterval);
        }

        [Fact]
        public void Bind_LinuxPaths_AndDefaultHotMax()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["StorageSpool:Hot:Directory"] = "/var/lib/vectornntp/storage/hot",
                    ["StorageSpool:Jbod:0:Path"] = "/mnt/storage0",
                    ["StorageSpool:Jbod:1:Path"] = "/mnt/storage1",
                })
                .Build();

            var options = Bind(configuration);
            Assert.Equal("/var/lib/vectornntp/storage/hot", options.Hot.Directory);
            Assert.Equal(StorageSpoolOptions.DefaultHotSpoolMaxBytes, options.Hot.MaxBytes);
            Assert.Equal(2, options.Jbod.Length);
            Assert.Equal("/mnt/storage0", options.Jbod[0].Path);
            Assert.Equal("/mnt/storage1", options.Jbod[1].Path);
        }

        [Fact]
        public void Validate_RejectsMissingHotDirectory()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = " ", MaxBytes = 1024 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"E:\" }],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("Hot.Directory", StringComparison.Ordinal));
        }

        [Fact]
        public void Validate_RejectsNonPositiveHotMax()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = @"C:\hot", MaxBytes = 0 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"E:\" }],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("MaxBytes", StringComparison.Ordinal));
        }

        [Fact]
        public void Validate_RejectsEmptyJbod()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = @"C:\hot", MaxBytes = 1024 },
                    Jbod = [],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("Jbod", StringComparison.Ordinal));
        }

        [Fact]
        public void Validate_RejectsDuplicateJbodPaths()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = @"C:\hot", MaxBytes = 1024 },
                    Jbod =
                    [
                        new StorageJbodSpoolOptions { Path = @"E:\data" },
                        new StorageJbodSpoolOptions { Path = @"E:\data\" },
                    ],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("duplicate", StringComparison.OrdinalIgnoreCase));
        }

        [Fact]
        public void Validate_RejectsHotMatchingJbod()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = @"E:\", MaxBytes = 1024 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"E:\" }],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("must not match", StringComparison.Ordinal));
        }

        [Fact]
        public void Validate_AllowsMissingJbodDirectory_WithoutCreatingIt()
        {
            var missing = Path.Combine(Path.GetTempPath(), "vectornntp-missing-jbod-" + Guid.NewGuid().ToString("N"));
            Assert.False(Directory.Exists(missing));
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = Path.Combine(Path.GetTempPath(), "hot"), MaxBytes = 1024 },
                    Jbod = [new StorageJbodSpoolOptions { Path = missing }],
                });
            Assert.False(result.Failed);
            Assert.False(Directory.Exists(missing));
        }

        private static StorageSpoolOptions Bind(IConfiguration configuration)
        {
            var services = new ServiceCollection();
            services.AddOptions<StorageSpoolOptions>()
                .Bind(configuration.GetSection(StorageSpoolOptions.SectionName));
            using var provider = services.BuildServiceProvider();
            return provider.GetRequiredService<IOptions<StorageSpoolOptions>>().Value;
        }
    }
}
