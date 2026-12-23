using System.IO.Hashing;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Payload-copy ownership and exact-byte contracts for <see cref="MemoryDumpSegmentStore"/> framed publish.
    /// </summary>
    public sealed class PayloadCopyOwnershipTests
    {
        /// <summary>
        /// Verifies framed publish preserves exact bytes and survives source mutation.
        /// </summary>
        /// <param name="length">Payload length in bytes.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(7)]
        [InlineData(63)]
        [InlineData(64)]
        [InlineData(65)]
        [InlineData(4096)]
        [InlineData(750 * 1024)]
        public async Task FramedPublish_PreservesExactBytes_AndSurvivesSourceMutation(int length)
        {
            var capacity = Math.Max(4 * 1024 * 1024, length + (256 * 1024));
            await using var h = await CreateAsync(capacity);
            var id = HashedMessageId.FromMessageId(
                System.Text.Encoding.ASCII.GetBytes($"<copy-exact-{length}@example>"));
            var payload = new byte[length];
            if (length > 0)
            {
                Random.Shared.NextBytes(payload);
            }

            var expected = payload.ToArray();

            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, payload, CancellationToken.None)).Status);

            // Caller mutates / clears the published source buffer.
            payload.AsSpan().Fill(0xA5);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                if (length == 0)
                {
                    Assert.Equal(0, open.Stream!.Length);
                    return;
                }

                var got = new byte[length];
                Assert.Equal(length, await open.Stream!.ReadAsync(got));
                Assert.Equal(expected, got);
                Assert.Equal(Crc32.HashToUInt32(expected), IeeeCrc32.HashToUInt32(got));
            }
        }

        /// <summary>
        /// Verifies framed publish above former five mi b policy preserves exact bytes.
        /// </summary>
        [Fact]
        public async Task FramedPublish_AboveFormerFiveMiBPolicy_PreservesExactBytes()
        {
            // Former Storage MaxArticleBytes was 5 MiB; publish above that without a size policy.
            const int length = (5 * 1024 * 1024) + (256 * 1024);
            var capacity = length + (1024 * 1024);
            await using var h = await CreateAsync(capacity);
            var id = HashedMessageId.FromMessageId("<copy-above5mib@example>"u8);
            var payload = new byte[length];
            payload.AsSpan().Fill(0x3C);
            var expectedCrc = Crc32.HashToUInt32(payload);

            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, payload, CancellationToken.None)).Status);

            payload.AsSpan().Clear();

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                var got = new byte[length];
                var read = 0;
                while (read < length)
                {
                    var n = await open.Stream!.ReadAsync(got.AsMemory(read));
                    Assert.True(n > 0);
                    read += n;
                }

                Assert.Equal(length, read);
                Assert.All(got, b => Assert.Equal(0x3C, b));
                Assert.Equal(expectedCrc, IeeeCrc32.HashToUInt32(got));
            }
        }

        /// <summary>
        /// Verifies framed publish unaligned source slice preserves exact bytes.
        /// </summary>
        /// <param name="sourceOffset">Offset into the backing buffer.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(7)]
        [InlineData(15)]
        [InlineData(17)]
        public async Task FramedPublish_UnalignedSourceSlice_PreservesExactBytes(int sourceOffset)
        {
            const int length = 750 * 1024;
            var backing = new byte[length + 64];
            Random.Shared.NextBytes(backing);
            var source = backing.AsMemory(sourceOffset, length);
            var expected = source.ToArray();

            await using var h = await CreateAsync(capacity: 4 * 1024 * 1024);
            var id = HashedMessageId.FromMessageId(
                System.Text.Encoding.ASCII.GetBytes($"<copy-ualign-{sourceOffset}@example>"));

            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, source, CancellationToken.None)).Status);

            backing.AsSpan().Fill(0x5A);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                var got = new byte[length];
                Assert.Equal(length, await open.Stream!.ReadAsync(got));
                Assert.Equal(expected, got);
            }
        }

        /// <summary>
        /// Verifies concurrent publishers and readers see independent payloads.
        /// </summary>
        [Fact]
        public async Task ConcurrentPublishers_AndReaders_SeeIndependentPayloads()
        {
            const int length = 64 * 1024;
            const int n = 32;
            await using var h = await CreateAsync(capacity: 16 * 1024 * 1024);

            var payloads = new byte[n][];
            var ids = new HashedMessageId[n];
            for (var i = 0; i < n; i++)
            {
                payloads[i] = new byte[length];
                payloads[i].AsSpan().Fill((byte)(i + 1));
                ids[i] = HashedMessageId.FromMessageId(
                    System.Text.Encoding.ASCII.GetBytes($"<copy-conc-{i}@example>"));
            }

            await Task.WhenAll(Enumerable.Range(0, n).Select(async i =>
            {
                Assert.Equal(
                    HotArticlePublishStatus.Published,
                    (await h.Store.PublishAsync(ids[i], payloads[i], CancellationToken.None)).Status);
                payloads[i].AsSpan().Fill(0xFF);
            }));

            await Task.WhenAll(Enumerable.Range(0, n).Select(async i =>
            {
                var open = await h.Store.OpenReadAsync(ids[i], CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                await using (open.Stream)
                {
                    var got = new byte[length];
                    Assert.Equal(length, await open.Stream!.ReadAsync(got));
                    Assert.All(got, b => Assert.Equal((byte)(i + 1), b));
                }
            }));
        }

        /// <summary>
        /// Verifies first wins duplicate does not replace published bytes.
        /// </summary>
        [Fact]
        public async Task FirstWins_DuplicateDoesNotReplacePublishedBytes()
        {
            await using var h = await CreateAsync(capacity: 4 * 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<copy-fw@example>"u8);
            var first = new byte[8192];
            first.AsSpan().Fill(0x11);
            var second = new byte[8192];
            second.AsSpan().Fill(0x22);

            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, first, CancellationToken.None)).Status);
            Assert.Equal(
                HotArticlePublishStatus.AlreadyExists,
                (await h.Store.PublishAsync(id, second, CancellationToken.None)).Status);

            first.AsSpan().Fill(0x00);
            second.AsSpan().Fill(0x00);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                var got = new byte[8192];
                Assert.Equal(8192, await open.Stream!.ReadAsync(got));
                Assert.All(got, b => Assert.Equal(0x11, b));
            }
        }

        /// <summary>
        /// Verifies reader on active and sealed sees stable bytes after source cleared.
        /// </summary>
        [Fact]
        public async Task ReaderOnActiveAndSealed_SeesStableBytesAfterSourceCleared()
        {
            var payload = new byte[24 * 1024];
            payload.AsSpan().Fill(0x77);
            var expected = payload.ToArray();

            var root = Path.Join(Path.GetTempPath(), "memdump-copy-seal-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();

                var activeId = HashedMessageId.FromMessageId("<copy-active@example>"u8);
                Assert.Equal(
                    HotArticlePublishStatus.Published,
                    (await store.PublishAsync(activeId, payload, CancellationToken.None)).Status);

                // Fill segment to force rotation / seal of first buffer.
                for (var i = 0; i < 20; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes($"<copy-fill-{i}@example>"));
                    var fill = new byte[24 * 1024];
                    fill.AsSpan().Fill(0x44);
                    _ = await store.PublishAsync(mid, fill, CancellationToken.None);
                }

                payload.AsSpan().Clear();

                var openActive = await store.OpenReadAsync(activeId, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, openActive.Status);
                await using (openActive.Stream)
                {
                    var got = new byte[expected.Length];
                    Assert.Equal(expected.Length, await openActive.Stream!.ReadAsync(got));
                    Assert.Equal(expected, got);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();

                var openDisk = await store.OpenReadAsync(activeId, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, openDisk.Status);
                await using (openDisk.Stream)
                {
                    var got = new byte[expected.Length];
                    Assert.Equal(expected.Length, await openDisk.Stream!.ReadAsync(got));
                    Assert.Equal(expected, got);
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Verifies payload copier rejects short destination.
        /// </summary>
        [Fact]
        public void PayloadCopier_RejectsShortDestination()
        {
            var src = new byte[16];
            var dst = new byte[8];
            Assert.Throws<ArgumentException>(() => PayloadCopier.Copy(src, dst));
        }

        /// <summary>
        /// Verifies payload copier copies exact bytes.
        /// </summary>
        /// <param name="length">Payload length in bytes.</param>
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(750 * 1024)]
        public void PayloadCopier_CopiesExactBytes(int length)
        {
            var src = new byte[length + 8];
            Random.Shared.NextBytes(src);
            var slice = src.AsSpan(3, length);
            var dst = new byte[length + 16];
            PayloadCopier.Copy(slice, dst.AsSpan(5, length));
            Assert.True(slice.SequenceEqual(dst.AsSpan(5, length)));
        }

        /// <summary>
        /// Creates and opens the scenario harness under a unique temp root.
        /// </summary>
        /// <param name="capacity">SegmentCapacityBytes.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<Harness> CreateAsync(int capacity)
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-copy-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = capacity,
                PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
            });
            await store.OpenAsync();
            return new Harness(root, store);
        }

        /// <summary>
        /// Temp root + store harness that deletes the directory on dispose.
        /// </summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>
            /// Creates a harness owning the temporary root and opened store.
            /// </summary>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            public Harness(string root, MemoryDumpSegmentStore store)
            {
                Root = root;
                Store = store;
            }

            /// <summary>
            /// Temporary filesystem root owned by the harness.
            /// </summary>
            /// <value>Temporary filesystem root owned by the harness.</value>
            public string Root { get; }

            /// <summary>
            /// Opened MemoryDumpSegmentStore under test.
            /// </summary>
            /// <value>Opened MemoryDumpSegmentStore under test.</value>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try { Directory.Delete(Root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }
    }
}