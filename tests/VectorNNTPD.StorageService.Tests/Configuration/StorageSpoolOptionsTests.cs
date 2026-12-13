using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>
    /// Binding and validation coverage for <see cref="StorageSpoolOptions"/> (hot spool, JBOD paths, monitor interval).
    /// </summary>
    public sealed class StorageSpoolOptionsTests
    {
        /// <summary>
        /// Binds Windows-style hot and JBOD paths plus an explicit monitor interval.
        /// </summary>
        [Fact]
        public void Bind_HotAndJbod_WindowsPaths()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["StorageServer:StorageSpool:RWCache:Path"] = @"C:\VectorNNTP\hot",
                    ["StorageServer:StorageSpool:RWCache:MaxBytes"] = "1099511627776",
                    ["StorageServer:StorageSpool:ROCache:0:Path"] = @"E:\",
                    ["StorageServer:StorageSpool:MonitorInterval"] = "00:00:05",
                })
                .Build();

            var options = Bind(configuration);
            Assert.Equal(@"C:\VectorNNTP\hot", options.RWCache.Path);
            Assert.Equal(StorageSpoolOptions.DefaultHotSpoolMaxBytes, options.RWCache.MaxBytes);
            Assert.Equal(@"E:\", Assert.Single(options.ROCache).Path);
            Assert.Equal(TimeSpan.FromSeconds(5), options.MonitorInterval);
        }

        /// <summary>
        /// Binds Linux-style paths and applies the default hot MaxBytes when omitted.
        /// </summary>
        [Fact]
        public void Bind_LinuxPaths_AndDefaultHotMax()
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(new Dictionary<string, string?>
                {
                    ["StorageServer:StorageSpool:RWCache:Path"] = "/var/lib/vectornntp/storage/hot",
                    ["StorageServer:StorageSpool:ROCache:0:Path"] = "/mnt/storage0",
                    ["StorageServer:StorageSpool:ROCache:1:Path"] = "/mnt/storage1",
                })
                .Build();

            var options = Bind(configuration);
            Assert.Equal("/var/lib/vectornntp/storage/hot", options.RWCache.Path);
            Assert.Equal(StorageSpoolOptions.DefaultHotSpoolMaxBytes, options.RWCache.MaxBytes);
            Assert.Equal(2, options.ROCache.Length);
            Assert.Equal("/mnt/storage0", options.ROCache[0].Path);
            Assert.Equal("/mnt/storage1", options.ROCache[1].Path);
        }

        /// <summary>
        /// Rejects a blank hot directory.
        /// </summary>
        [Fact]
        public void Validate_RejectsMissingHotDirectory()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = " ", MaxBytes = 1024 },
                    ROCache = [new StorageROCacheOptions { Path = @"E:\" }],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("RWCache.Path", StringComparison.Ordinal));
        }

        /// <summary>
        /// Rejects non-positive hot MaxBytes.
        /// </summary>
        [Fact]
        public void Validate_RejectsNonPositiveHotMax()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = @"C:\hot", MaxBytes = 0 },
                    ROCache = [new StorageROCacheOptions { Path = @"E:\" }],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("MaxBytes", StringComparison.Ordinal));
        }

        /// <summary>
        /// Rejects an empty JBOD array.
        /// </summary>
        [Fact]
        public void Validate_RejectsEmptyJbod()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = @"C:\hot", MaxBytes = 1024 },
                    ROCache = [],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("ROCache", StringComparison.Ordinal));
        }

        /// <summary>
        /// Rejects duplicate ROCache paths that differ only by a trailing separator
        /// (<c>/</c> or <c>\</c>), including Windows-style examples on Linux.
        /// </summary>
        [Fact]
        public void Validate_RejectsDuplicateJbodPaths()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = @"C:\hot", MaxBytes = 1024 },
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = @"E:\data" },
                        new StorageROCacheOptions { Path = @"E:\data\" },
                    ],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("duplicate", StringComparison.OrdinalIgnoreCase));
        }

        /// <summary>
        /// Rejects POSIX-style trailing-slash duplicates using the host temp directory
        /// (rooted paths expanded via GetFullPath on every OS).
        /// </summary>
        [Fact]
        public void Validate_RejectsDuplicateRoCachePaths_TrailingForwardSlash()
        {
            var root = Path.Combine(Path.GetTempPath(), "vectornntp-ro-dup-" + Guid.NewGuid().ToString("N"));
            var withSlash = root.TrimEnd('/', '\\') + "/";
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Combine(Path.GetTempPath(), "hot"), MaxBytes = 1024 },
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = root },
                        new StorageROCacheOptions { Path = withSlash },
                    ],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("duplicate", StringComparison.OrdinalIgnoreCase));
        }

        /// <summary>
        /// Comparison keys strip both trailing slash forms without requiring the path to exist.
        /// </summary>
        [Fact]
        public void NormalizeForComparison_StripsTrailingSlashAndBackslash()
        {
            Assert.Equal(
                StoragePathNormalization.NormalizeForComparison("/var/spool/data"),
                StoragePathNormalization.NormalizeForComparison("/var/spool/data/"));
            Assert.Equal(
                StoragePathNormalization.NormalizeForComparison(@"E:\data"),
                StoragePathNormalization.NormalizeForComparison(@"E:\data\"));
        }

        /// <summary>
        /// Rejects a hot directory that matches a JBOD path.
        /// </summary>
        [Fact]
        public void Validate_RejectsHotMatchingJbod()
        {
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = @"E:\", MaxBytes = 1024 },
                    ROCache = [new StorageROCacheOptions { Path = @"E:\" }],
                });
            Assert.True(result.Failed);
            Assert.Contains(result.Failures, static f => f.Contains("must not match", StringComparison.Ordinal));
        }

        /// <summary>
        /// Allows a missing JBOD directory at validate time without creating it on disk.
        /// </summary>
        [Fact]
        public void Validate_AllowsMissingJbodDirectory_WithoutCreatingIt()
        {
            var missing = Path.Combine(Path.GetTempPath(), "vectornntp-missing-jbod-" + Guid.NewGuid().ToString("N"));
            Assert.False(Directory.Exists(missing));
            var result = new StorageSpoolOptionsValidator().Validate(
                null,
                new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Combine(Path.GetTempPath(), "hot"), MaxBytes = 1024 },
                    ROCache = [new StorageROCacheOptions { Path = missing }],
                });
            Assert.False(result.Failed);
            Assert.False(Directory.Exists(missing));
        }

        /// <summary>
        /// Binds <see cref="StorageSpoolOptions"/> from the <c>StorageSpool</c> configuration section.
        /// </summary>
        /// <param name="configuration">In-memory or layered configuration under test.</param>
        /// <returns>Bound spool options snapshot.</returns>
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
