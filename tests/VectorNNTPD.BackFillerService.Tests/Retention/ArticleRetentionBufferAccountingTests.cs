using System.Buffers;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Text;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.BackFillerService.Tests.Retention
{
    /// <summary>
    /// Retention accounts the rented array length, and keeps an expired or removed array accounted while a delivery claim holds it.
    /// </summary>
    public sealed class ArticleRetentionBufferAccountingTests
    {
        /// <summary>UTC anchor for expiry tests.</summary>
        private static readonly DateTimeOffset Start = new(2026, 12, 8, 12, 0, 0, TimeSpan.Zero);

        /// <summary>Retention TTL used by every test.</summary>
        private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(10);

        /// <summary>The accounted size is the rented array length, not <see cref="ArticleRecord.ArtSize"/>.</summary>
        [Fact]
        public async Task Accounts_the_rented_array_length()
        {
            var pool = new RoundingBytePool();
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: 1024 * 1024);

            var record = Admit(authority, pool, "<a@example.test>", 300);

            var capacity = Capacity(record);
            Assert.True(capacity > record.ArtSize);
            Assert.Equal(capacity, authority.RetainedPayloadBytes);
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(capacity, authority.AccountedPayloadBytes);
            Assert.Equal(pool.OutstandingBytes, authority.AccountedPayloadBytes);
        }

        /// <summary>
        /// <see cref="ArrayPool{T}.Shared"/>, which Article Work uses in production, rounds up to a power of two. Retention accounts that length.
        /// </summary>
        [Fact]
        public async Task Shared_pool_rounding_is_accounted()
        {
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: 1024 * 1024);
            var created = Create(ArrayPool<byte>.Shared, "<shared@example.test>", 1000);
            try
            {
                Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, created).Kind);
                var capacity = Capacity(created.Record);
                Assert.Equal((int)BitOperations.RoundUpToPowerOf2((uint)created.Record.ArtSize), capacity);
                Assert.True(capacity > created.Record.ArtSize);
                Assert.True(capacity < 2 * created.Record.ArtSize);
                Assert.Equal(capacity, authority.RetainedPayloadBytes);
            }
            finally
            {
                created.Record.ReleaseUnusedCanonicalBuffer();
            }
        }

        /// <summary>
        /// An array longer than the maximum is rejected as too large even when the article length alone would fit.
        /// At the ceiling it is admitted.
        /// </summary>
        /// <param name="delta">Maximum minus the rented length.</param>
        /// <param name="admitted">Whether the article is expected to be retained.</param>
        [Theory]
        [InlineData(-1, false)]
        [InlineData(0, true)]
        [InlineData(1, true)]
        public async Task Single_article_boundary_uses_the_rented_length(int delta, bool admitted)
        {
            var expected = admitted ? ArticleRetentionKind.Retained : ArticleRetentionKind.PayloadExceedsCapacity;
            var pool = new RoundingBytePool();
            var created = Create(pool, "<one@example.test>", 300);
            var capacity = Capacity(created.Record);
            Assert.True(created.Record.ArtSize <= capacity + delta);
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: capacity + delta);

            var result = Retain(authority, created);
            created.Record.ReleaseUnusedCanonicalBuffer();

            Assert.Equal(expected, result.Kind);
            Assert.Equal(expected == ArticleRetentionKind.Retained ? capacity : 0, authority.AccountedPayloadBytes);
            Assert.Equal(authority.AccountedPayloadBytes, pool.OutstandingBytes);
        }

        /// <summary>
        /// With one pinned entry retained, a second entry of the same rented length fits exactly at the ceiling,
        /// fits with one byte to spare above it, and is rejected one byte below it.
        /// </summary>
        /// <param name="delta">Maximum minus twice the rented length.</param>
        /// <param name="admitted">Whether the second article is expected to be retained.</param>
        [Theory]
        [InlineData(-1, false)]
        [InlineData(0, true)]
        [InlineData(1, true)]
        public async Task Combined_boundary_uses_rented_lengths(int delta, bool admitted)
        {
            var expected = admitted ? ArticleRetentionKind.Retained : ArticleRetentionKind.CapacityUnavailable;
            var pool = new RoundingBytePool();
            var first = Create(pool, "<first@example.test>", 300);
            var second = Create(pool, "<other@example.test>", 300);
            var capacity = Capacity(first.Record);
            Assert.Equal(capacity, Capacity(second.Record));
            var maximum = (2 * capacity) + delta;
            Assert.True(first.Record.ArtSize + second.Record.ArtSize <= maximum);
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: maximum);
            Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, first).Kind);
            first.Record.ReleaseUnusedCanonicalBuffer();

            var result = Retain(authority, second);
            second.Record.ReleaseUnusedCanonicalBuffer();

            Assert.Equal(expected, result.Kind);
            var accounted = expected == ArticleRetentionKind.Retained ? 2 * capacity : capacity;
            Assert.Equal(accounted, authority.AccountedPayloadBytes);
            Assert.True(authority.AccountedPayloadBytes <= maximum);
            Assert.Equal(accounted, pool.OutstandingBytes);
        }

        /// <summary>
        /// A swept entry still held by a claim stays accounted and blocks an admission that would exceed the maximum.
        /// Settling the claim returns the array, releases the bytes once, and a later admission succeeds.
        /// </summary>
        [Fact]
        public async Task Swept_claimed_buffer_stays_accounted_until_the_claim_settles()
        {
            var pool = new RoundingBytePool();
            var time = new ManualTimeProvider(Start);
            var probe = Create(pool, "<held@example.test>", 300);
            var capacity = Capacity(probe.Record);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: capacity, ttl: Ttl);
            Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, probe).Kind);
            probe.Record.ReleaseUnusedCanonicalBuffer();
            using var claim = Claim(authority, "<held@example.test>");

            time.Advance(Ttl);
            Assert.Equal(capacity, authority.SweepExpired());
            Assert.Equal(0, authority.RetainedCount);
            Assert.Equal(0, authority.RetainedPayloadBytes);
            Assert.Equal(capacity, authority.ClaimHeldPayloadBytes);
            Assert.Equal(0, authority.SweepExpired());
            Assert.Equal(capacity, authority.ClaimHeldPayloadBytes);

            var blocked = Create(pool, "<next@example.test>", 300);
            Assert.Equal(ArticleRetentionKind.CapacityUnavailable, Retain(authority, blocked).Kind);
            blocked.Record.ReleaseUnusedCanonicalBuffer();
            Assert.Equal(1, pool.ReturnCount);
            Assert.Equal(capacity, authority.AccountedPayloadBytes);

            claim.Dispose();
            Assert.Equal(2, pool.ReturnCount);
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(0, authority.AccountedPayloadBytes);
            claim.Dispose();
            claim.Commit();
            Assert.Equal(2, pool.ReturnCount);
            Assert.Equal(0, authority.AccountedPayloadBytes);

            var later = Create(pool, "<last@example.test>", 300);
            Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, later).Kind);
            later.Record.ReleaseUnusedCanonicalBuffer();
            Assert.Equal(capacity, authority.AccountedPayloadBytes);
            Assert.Equal(capacity, pool.OutstandingBytes);
        }

        /// <summary>
        /// Expiry performed by the admission path itself moves the claimed bytes to claim-held and rejects that admission.
        /// Committing the claim then releases them once.
        /// </summary>
        [Fact]
        public async Task Admission_expiry_of_a_claimed_entry_rejects_until_commit()
        {
            var pool = new RoundingBytePool();
            var time = new ManualTimeProvider(Start);
            var first = Create(pool, "<held@example.test>", 300);
            var capacity = Capacity(first.Record);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: capacity, ttl: Ttl);
            Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, first).Kind);
            first.Record.ReleaseUnusedCanonicalBuffer();
            var claim = Claim(authority, "<held@example.test>");
            time.Advance(Ttl);

            var blocked = Create(pool, "<next@example.test>", 300);
            Assert.Equal(ArticleRetentionKind.CapacityUnavailable, Retain(authority, blocked).Kind);
            blocked.Record.ReleaseUnusedCanonicalBuffer();
            Assert.Equal(0, authority.RetainedPayloadBytes);
            Assert.Equal(capacity, authority.ClaimHeldPayloadBytes);
            Assert.Equal(1, pool.ReturnCount);

            claim.Commit();
            Assert.Equal(2, pool.ReturnCount);
            Assert.Equal(0, authority.AccountedPayloadBytes);
            var later = Create(pool, "<last@example.test>", 300);
            Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, later).Kind);
            later.Record.ReleaseUnusedCanonicalBuffer();
            Assert.Equal(capacity, authority.AccountedPayloadBytes);
        }

        /// <summary>
        /// A committed unexpired claim leaves no claim-held bytes behind, and its array returns once.
        /// </summary>
        [Fact]
        public async Task Commit_of_a_live_claim_releases_every_counter()
        {
            var pool = new RoundingBytePool();
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: 1024 * 1024);
            _ = Admit(authority, pool, "<live@example.test>", 300);
            var claim = Claim(authority, "<live@example.test>");

            claim.Commit();

            Assert.Equal(0, authority.RetainedPayloadBytes);
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(1, pool.ReturnCount);
            Assert.Equal(0, pool.OutstandingBytes);
        }

        /// <summary>
        /// Disposing the authority under an active claim keeps that array accounted as claim-held until the claim settles.
        /// </summary>
        [Fact]
        public async Task Dispose_under_a_claim_keeps_the_bytes_claim_held_until_settlement()
        {
            var pool = new RoundingBytePool();
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: 1024 * 1024);
            var record = Admit(authority, pool, "<held@example.test>", 300);
            var capacity = Capacity(record);
            _ = Admit(authority, pool, "<free@example.test>", 300);
            using var claim = Claim(authority, "<held@example.test>");

            await authority.DisposeAsync();

            Assert.Equal(0, authority.RetainedPayloadBytes);
            Assert.Equal(capacity, authority.ClaimHeldPayloadBytes);
            Assert.Equal(1, pool.ReturnCount);
            claim.Dispose();
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);
            Assert.Equal(2, pool.ReturnCount);
            Assert.Equal(0, pool.Outstanding);
        }

        /// <summary>
        /// Across retained entries and claim-held arrays, the accounted total equals the bytes of every array still rented,
        /// at each step from admission through expiry, settlement, and disposal.
        /// </summary>
        [Fact]
        public async Task Accounted_bytes_cover_every_retained_and_claim_held_array()
        {
            var pool = new RoundingBytePool();
            var time = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: 1024 * 1024, ttl: Ttl);
            _ = Admit(authority, pool, "<a@example.test>", 100);
            _ = Admit(authority, pool, "<b@example.test>", 700);
            using var heldA = Claim(authority, "<a@example.test>");
            AssertCovers(authority, pool);

            time.Advance(Ttl);
            _ = authority.SweepExpired();
            AssertCovers(authority, pool);
            Assert.True(authority.ClaimHeldPayloadBytes > 0);

            _ = Admit(authority, pool, "<c@example.test>", 900);
            _ = Admit(authority, pool, "<d@example.test>", 40);
            using var heldC = Claim(authority, "<c@example.test>");
            AssertCovers(authority, pool);

            heldA.Dispose();
            AssertCovers(authority, pool);
            Assert.Equal(0, authority.ClaimHeldPayloadBytes);

            await authority.DisposeAsync();
            AssertCovers(authority, pool);
            Assert.True(authority.ClaimHeldPayloadBytes > 0);

            heldC.Commit();
            AssertCovers(authority, pool);
            Assert.Equal(0, authority.AccountedPayloadBytes);
            Assert.Equal(0, pool.Outstanding);
        }

        /// <summary>
        /// Sweep, claim settlement, and admission race after every entry expires. Counters never go negative,
        /// the accounted total never exceeds the maximum, and after each round the accounted total equals the rented bytes
        /// with nothing claim-held. The pool throws on a double return.
        /// </summary>
        [Fact]
        public async Task Concurrent_expiry_settlement_and_admission_keep_accounting_exact()
        {
            const int Slots = 4;
            const int Rounds = 200;
            var pool = new RoundingBytePool();
            var time = new ManualTimeProvider(Start);
            var probe = Create(pool, Id(0, 0), 300);
            var capacity = Capacity(probe.Record);
            probe.Record.ReleaseUnusedCanonicalBuffer();
            var maximum = Slots * capacity;
            var authority = ArticleRetentionAuthorityTests.Create(time, maxBytes: maximum, ttl: Ttl);

            for (var round = 1; round <= Rounds; round++)
            {
                time.Advance(Ttl);
                for (var slot = 0; slot < Slots; slot++)
                {
                    _ = Admit(authority, pool, Id(round, slot), 300);
                }

                var commit = Claim(authority, Id(round, 0));
                var rollback = Claim(authority, Id(round, 1));
                time.Advance(Ttl);

                using var start = new Barrier(4);
                var done = 0;
                var sweeper = OnDedicatedThread(() =>
                {
                    start.SignalAndWait();
                    _ = authority.SweepExpired();
                    Interlocked.Increment(ref done);
                });
                var settler = OnDedicatedThread(() =>
                {
                    start.SignalAndWait();
                    commit.Commit();
                    rollback.Dispose();
                    Interlocked.Increment(ref done);
                });
                var admitter = OnDedicatedThread(() =>
                {
                    start.SignalAndWait();
                    for (var slot = 0; slot < Slots; slot++)
                    {
                        var created = Create(pool, Id(round + Rounds, slot), 300);
                        _ = Retain(authority, created);
                        created.Record.ReleaseUnusedCanonicalBuffer();
                        Assert.True(authority.AccountedPayloadBytes <= maximum);
                    }

                    Interlocked.Increment(ref done);
                });
                var monitor = OnDedicatedThread(() =>
                {
                    start.SignalAndWait();
                    while (Volatile.Read(ref done) < 3)
                    {
                        var retained = authority.RetainedPayloadBytes;
                        var held = authority.ClaimHeldPayloadBytes;
                        var accounted = authority.AccountedPayloadBytes;
                        Assert.True(retained >= 0);
                        Assert.True(held >= 0);
                        Assert.True(accounted <= maximum);
                    }
                });

                await Task.WhenAll(sweeper, settler, admitter, monitor).WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Equal(0, authority.ClaimHeldPayloadBytes);
                Assert.Equal(pool.OutstandingBytes, authority.AccountedPayloadBytes);
            }

            await authority.DisposeAsync();
            Assert.Equal(0, authority.AccountedPayloadBytes);
            Assert.Equal(0, pool.Outstanding);
            Assert.Equal(pool.RentCount, pool.ReturnCount);
        }

        /// <summary>Runs <paramref name="action"/> on its own thread so a blocking <see cref="Barrier"/> cannot starve the thread pool.</summary>
        private static Task OnDedicatedThread(Action action) =>
            Task.Factory.StartNew(action, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        /// <summary>Asserts the accounted total equals the bytes of every array still rented. Creators are already released.</summary>
        private static void AssertCovers(ArticleRetentionAuthority authority, RoundingBytePool pool)
        {
            Assert.Equal(
                checked(authority.RetainedPayloadBytes + authority.ClaimHeldPayloadBytes),
                authority.AccountedPayloadBytes);
            Assert.Equal(pool.OutstandingBytes, authority.AccountedPayloadBytes);
        }

        /// <summary>Message-ID with a fixed length, so every article built from it rents the same array length.</summary>
        private static string Id(int round, int slot) =>
            string.Create(System.Globalization.CultureInfo.InvariantCulture, $"<r{round:D5}s{slot:D2}@example.test>");

        /// <summary>Claims <paramref name="messageId"/> and returns the claim.</summary>
        private static ArticleRetentionAuthority.ArticleDeliveryClaim Claim(ArticleRetentionAuthority authority, string messageId)
        {
            var claimed = authority.TryClaimForDelivery(Encoding.ASCII.GetBytes(messageId));
            Assert.Equal(ArticleDeliveryClaimKind.Claimed, claimed.Kind);
            return claimed.Claim!;
        }

        /// <summary>Length of the rented array behind <paramref name="record"/>.</summary>
        private static int Capacity(ArticleRecord record)
        {
            Assert.True(MemoryMarshal.TryGetArray(record.ArtData, out var segment));
            return segment.Array!.Length;
        }

        /// <summary>Retains a pooled record and drops the creator reference, matching Article Work after a successful retain.</summary>
        private static ArticleRecord Admit(ArticleRetentionAuthority authority, ArrayPool<byte> pool, string messageId, int bodyBytes)
        {
            var created = Create(pool, messageId, bodyBytes);
            Assert.Equal(ArticleRetentionKind.Retained, Retain(authority, created).Kind);
            created.Record.ReleaseUnusedCanonicalBuffer();
            return created.Record;
        }

        /// <summary>Builds a pooled record whose body is <paramref name="bodyBytes"/> octets plus CRLF.</summary>
        private static Prepared Create(ArrayPool<byte> pool, string messageId, int bodyBytes)
        {
            var article = Encoding.ASCII.GetBytes(
                "Path: peer.example\r\n"
                + "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n"
                + "Message-ID: " + messageId + "\r\n"
                + "Newsgroups: alt.test\r\n"
                + "From: user@example.test\r\n"
                + "Subject: s\r\n"
                + "\r\n"
                + new string('x', bodyBytes)
                + "\r\n");
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("backfiller.test"),
                article,
                ArticlePathMode.Traverse,
                pool);
            Assert.True(created.IsAccepted, created.MaterializeFailure.ToString());
            return new Prepared(messageId, Guid.NewGuid(), created.Record, created.SelectedDateHeaderName);
        }

        /// <summary>Retains <paramref name="prepared"/> without dropping its creator reference.</summary>
        private static ArticleRetentionResult Retain(ArticleRetentionAuthority authority, Prepared prepared) =>
            authority.RetainCanonical(prepared.MessageId, prepared.RequestId, prepared.Record, prepared.SelectedDateHeaderName);

        /// <summary>Prepared pooled article.</summary>
        /// <param name="MessageId">Message-ID used as the retention key.</param>
        /// <param name="RequestId">Openable request id.</param>
        /// <param name="Record">Canonical record.</param>
        /// <param name="SelectedDateHeaderName">Date header selected by the parser.</param>
        private readonly record struct Prepared(
            string MessageId,
            Guid RequestId,
            ArticleRecord Record,
            NntpArticleHeaderName SelectedDateHeaderName);

        /// <summary>
        /// Pool that rounds every rent up to a power of two, like <see cref="ArrayPool{T}.Shared"/>, tracks the bytes it has
        /// outstanding, and throws when an array is returned twice.
        /// </summary>
        private sealed class RoundingBytePool : ArrayPool<byte>
        {
            /// <summary>Serializes the outstanding set and byte totals.</summary>
            private readonly Lock _gate = new();

            /// <summary>Rented arrays not yet returned, by reference identity.</summary>
            private readonly HashSet<byte[]> _outstanding = new(ReferenceEqualityComparer.Instance);

            /// <summary>Sum of outstanding array lengths.</summary>
            private long _outstandingBytes;

            /// <summary>Total rent count.</summary>
            private int _rents;

            /// <summary>Total return count.</summary>
            private int _returns;

            /// <summary>Number of <see cref="Rent"/> calls.</summary>
            public int RentCount
            {
                get
                {
                    lock (_gate)
                    {
                        return _rents;
                    }
                }
            }

            /// <summary>Number of returns.</summary>
            public int ReturnCount
            {
                get
                {
                    lock (_gate)
                    {
                        return _returns;
                    }
                }
            }

            /// <summary>Arrays rented and not yet returned.</summary>
            public int Outstanding
            {
                get
                {
                    lock (_gate)
                    {
                        return _outstanding.Count;
                    }
                }
            }

            /// <summary>Sum of the lengths of arrays rented and not yet returned.</summary>
            public long OutstandingBytes
            {
                get
                {
                    lock (_gate)
                    {
                        return _outstandingBytes;
                    }
                }
            }
            /// <inheritdoc />
            public override byte[] Rent(int minimumLength)
            {
                var buffer = GC.AllocateUninitializedArray<byte>((int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(minimumLength, 16)));
                lock (_gate)
                {
                    _rents++;
                    _ = _outstanding.Add(buffer);
                    _outstandingBytes += buffer.Length;
                }

                return buffer;
            }

            /// <inheritdoc />
            public override void Return(byte[] array, bool clearArray = false)
            {
                lock (_gate)
                {
                    if (!_outstanding.Remove(array))
                    {
                        throw new InvalidOperationException("The array was returned twice or was not rented here.");
                    }

                    _returns++;
                    _outstandingBytes -= array.Length;
                }

                array.AsSpan().Fill(0xA5);
            }
        }
    }
}
