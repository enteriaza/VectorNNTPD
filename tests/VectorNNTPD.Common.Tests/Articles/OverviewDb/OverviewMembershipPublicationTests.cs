using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.Common.Tests.Articles.OverviewDb
{
    /// <summary>D4 membership publication, retry, and reconciliation contracts.</summary>
    public sealed class OverviewMembershipPublicationTests
    {
        /// <summary>Local hop used when parsing articles before journal append.</summary>
        private const string LocalFqdn = "nntpd01.usenet.ninja";

        /// <summary>One-group publication commits the membership and completes the logical article.</summary>
        [Fact]
        public async Task Publish_OneGroup_CompletesLogicalArticle()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<one@example.test>"));
            var sink = new InMemoryMembershipSink();
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            var publication = new OverviewMembershipPublication(journal, sink);

            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq));
            Assert.Empty(journal.GetPending());
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.Equal(OverviewJournalMembershipState.Committed, membership.State);
            Assert.Equal(1UL, membership.ArticleNumber);
            Assert.Equal(1UL, membership.ProducerSeq);
        }

        /// <summary>A cross-post keeps independent partition assignments and sequences.</summary>
        [Fact]
        public async Task Publish_MultiGroup_UsesIndependentAssignments()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<multi@example.test>", newsgroups: "alt.test,rec.test"));
            var sink = new InMemoryMembershipSink();
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            sink.AddGroup("rec.test", 12, 22, 2, 1);
            var publication = new OverviewMembershipPublication(journal, sink);

            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var memberships = journal.GetMemberships(entry.ProducerSeq);
            Assert.Equal(21UL, memberships[0].PartitionId);
            Assert.Equal(22UL, memberships[1].PartitionId);
            Assert.Equal(1, memberships[0].ServerId);
            Assert.Equal(2, memberships[1].ServerId);
            Assert.Equal(1UL, memberships[0].ProducerSeq);
            Assert.Equal(1UL, memberships[1].ProducerSeq);
        }

        /// <summary>Retry after one membership commits does not allocate a second identity.</summary>
        [Fact]
        public async Task Retry_AfterOneMembershipCommits_KeepsTheOriginalAssignment()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<partial@example.test>", newsgroups: "alt.test,rec.test"));
            var sink = new InMemoryMembershipSink { FailGroup = "rec.test" };
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            sink.AddGroup("rec.test", 12, 22, 1, 1);
            var publication = new OverviewMembershipPublication(journal, sink);

            Assert.False(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var first = journal.GetMemberships(entry.ProducerSeq);
            Assert.Equal(OverviewJournalMembershipState.Committed, first[0].State);
            var number = first[0].ArticleNumber;
            var seq = first[0].ProducerSeq;

            sink.FailGroup = null;
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var retry = journal.GetMemberships(entry.ProducerSeq);
            Assert.Equal(number, retry[0].ArticleNumber);
            Assert.Equal(seq, retry[0].ProducerSeq);
            Assert.Equal(1, sink.PublishCount("alt.test"));
        }

        /// <summary>A present membership found before assignment freeze still confirms through frozen publish.</summary>
        [Fact]
        public async Task PresentLookup_BeforeAssignmentFreeze_RecordsFrozenSequence()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<present-first@example.test>"));
            var sink = new InMemoryMembershipSink();
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            sink.SeedExisting("alt.test", "<present-first@example.test>", 21, 7, 1);
            var publication = new OverviewMembershipPublication(journal, sink);

            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.Equal(7UL, membership.ArticleNumber);
            Assert.Equal(1UL, membership.ProducerSeq);
            Assert.Equal(21UL, membership.PartitionId);
            Assert.Equal(OverviewJournalMembershipState.Committed, membership.State);
            Assert.Equal(1, sink.PublishCount("alt.test"));
        }

        /// <summary>A lost response after durable commit is reconciled by identity.</summary>
        [Fact]
        public async Task LostResponse_AfterDurableCommit_ReconcilesWithoutNewIdentity()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<lost@example.test>"));
            var sink = new InMemoryMembershipSink { CommitThenThrow = true };
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            var publication = new OverviewMembershipPublication(journal, sink);

            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.Equal(1UL, membership.ArticleNumber);
            Assert.Equal(1UL, membership.ProducerSeq);
            Assert.Equal(2, sink.PublishCount("alt.test"));
        }

        /// <summary>Restart after allocation freeze reuses the original sequence.</summary>
        [Fact]
        public async Task Restart_AfterAssignmentFreeze_DoesNotAllocateANewSequence()
        {
            using var dir = new TempJournalDirectory();
            ulong producerId;
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                producerId = journal.ProducerId;
                var entry = journal.Append(CreateRecord("<assign@example.test>"));
                var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
                journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 21, 1, 1);
                journal.AssignMembershipSequence(entry.ProducerSeq, group);
                journal.RecordMembershipAttempted(entry.ProducerSeq, group);
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            Assert.Equal(producerId, reopened.ProducerId);
            var sink = new InMemoryMembershipSink();
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            var publication = new OverviewMembershipPublication(reopened, sink);
            Assert.True(await publication.PublishLogicalAsync(1));
            var membership = Assert.Single(reopened.GetMemberships(1));
            Assert.Equal(1UL, membership.ProducerSeq);
            Assert.Equal(21UL, membership.PartitionId);
        }

        /// <summary>A stale generation preserves the frozen assignment and fails closed.</summary>
        [Fact]
        public async Task StaleGeneration_PreservesFrozenAssignment()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<stale@example.test>"));
            var sink = new InMemoryMembershipSink();
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            var publication = new OverviewMembershipPublication(journal, sink);
            var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
            journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 21, 1, 1);
            journal.AssignMembershipSequence(entry.ProducerSeq, group);
            sink.Generation = 2;

            Assert.False(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var membership = journal.GetMembership(entry.ProducerSeq, group)!;
            Assert.Equal(21UL, membership.PartitionId);
            Assert.Equal(1UL, membership.Generation);
            Assert.Equal(1UL, membership.ProducerSeq);
            Assert.Equal(OverviewJournalMembershipState.FailedRetryable, membership.State);
        }

        /// <summary>Grouped Present without a locator-confirmed publish ACK is not journal Committed.</summary>
        [Fact]
        public async Task PresentLookup_WithoutPublishConfirm_DoesNotCommit()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<present-fail@example.test>"));
            var sink = new InMemoryMembershipSink { FailGroup = "alt.test" };
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            sink.SeedExisting("alt.test", "<present-fail@example.test>", 21, 7, 1);
            var publication = new OverviewMembershipPublication(journal, sink);

            Assert.False(await publication.PublishLogicalAsync(entry.ProducerSeq));
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.NotEqual(OverviewJournalMembershipState.Committed, membership.State);
            Assert.Equal(2, sink.PublishCount("alt.test"));
        }

        /// <summary>All memberships committed before logical acknowledgement remain complete after restart.</summary>
        [Fact]
        public async Task Restart_AfterAllMembershipsCommit_CompletesLogicalArticle()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                var entry = journal.Append(CreateRecord("<done@example.test>", newsgroups: "alt.test,rec.test"));
                var memberships = journal.GetMemberships(entry.ProducerSeq);
                journal.RecordMembershipResolved(entry.ProducerSeq, memberships[0].Newsgroup, 11, 21, 1, 1);
                journal.RecordMembershipResolved(entry.ProducerSeq, memberships[1].Newsgroup, 12, 22, 1, 1);
                journal.AssignMembershipSequence(entry.ProducerSeq, memberships[0].Newsgroup);
                journal.AssignMembershipSequence(entry.ProducerSeq, memberships[1].Newsgroup);
                journal.RecordMembershipCommitted(entry.ProducerSeq, memberships[0].Newsgroup, 1, 1);
                journal.RecordMembershipCommitted(entry.ProducerSeq, memberships[1].Newsgroup, 1, 1);
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            Assert.Single(reopened.GetPending());
            var sink = new InMemoryMembershipSink();
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            sink.AddGroup("rec.test", 12, 22, 1, 1);
            sink.SeedExisting("alt.test", "<done@example.test>", 21, 1, 1);
            sink.SeedExisting("rec.test", "<done@example.test>", 22, 1, 1);
            var publication = new OverviewMembershipPublication(reopened, sink);
            Assert.True(await publication.PublishLogicalAsync(1));
            Assert.Empty(reopened.GetPending());
            Assert.Equal(0, sink.PublishCount("alt.test"));
            Assert.Equal(0, sink.PublishCount("rec.test"));
        }

        /// <summary>
        /// A window larger than the RPC connection bound still completes when later sequences
        /// wait for earlier producer admit order.
        /// </summary>
        [Fact]
        public async Task PublishPending_WindowLargerThanConnectionBound_DoesNotStarveEarlierSequences()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var sink = new AdmitOrderedMembershipSink(maxInFlight: OverviewPersistentRpc.DefaultMaxConnectionsPerEndpoint);
            sink.AddGroup("alt.test", 11, 21, 1, 1);
            const int count = 64;
            for (var i = 0; i < count; i++)
            {
                journal.Append(CreateRecord("<window." + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.test>"));
            }

            var publication = new OverviewMembershipPublication(journal, sink);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            await publication.PublishPendingAsync(timeout.Token);
            Assert.Empty(journal.GetPending());
            Assert.Equal(count, sink.CompletedCount);
        }

        private static ArticleRecord CreateRecord(string messageId, string newsgroups = "alt.test")
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + newsgroups + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: journal-test\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            return created.Record;
        }

        /// <summary>In-memory membership sink for publisher reconciliation tests.</summary>
        private sealed class InMemoryMembershipSink : IOverviewDbMembershipSink
        {
            private readonly Dictionary<string, OverviewMembershipTarget> _targets = new(StringComparer.Ordinal);
            private readonly Dictionary<string, OverviewMembershipLookup> _members = new(StringComparer.Ordinal);
            private readonly Dictionary<string, int> _publishes = new(StringComparer.Ordinal);

            /// <summary>When set, publication of this group fails before commit.</summary>
            public string? FailGroup { get; set; }

            /// <summary>When true, the membership commits and then the response is lost.</summary>
            public bool CommitThenThrow { get; set; }

            /// <summary>Live generation used to simulate a stale frozen assignment.</summary>
            public ulong Generation { get; set; } = 1;

            /// <summary>Registers one writable target.</summary>
            public void AddGroup(string name, ulong newsgroupId, ulong partitionId, int serverId, ulong generation)
            {
                _targets[name] = new OverviewMembershipTarget
                {
                    NewsgroupId = newsgroupId,
                    PartitionId = partitionId,
                    ServerId = serverId,
                    Generation = generation,
                };
            }

            /// <summary>Seeds an already committed membership.</summary>
            public void SeedExisting(string group, string messageId, ulong partitionId, ulong articleNumber, ulong producerSeq)
            {
                _members[Key(group, messageId)] = new OverviewMembershipLookup
                {
                    PartitionId = partitionId,
                    ArticleNumber = articleNumber,
                    ProducerSeq = producerSeq,
                };
            }

            /// <summary>Returns how many times the group was published.</summary>
            public int PublishCount(string group) => _publishes.TryGetValue(group, out var count) ? count : 0;

            /// <inheritdoc />
            public Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default)
            {
                var name = Encoding.ASCII.GetString(newsgroup);
                var target = _targets[name];
                return Task.FromResult(new OverviewMembershipTarget
                {
                    NewsgroupId = target.NewsgroupId,
                    PartitionId = target.PartitionId,
                    ServerId = target.ServerId,
                    Generation = Generation,
                });
            }

            /// <summary>Confirms the requested producer sequence without a live catalogue.</summary>
            /// <param name="partitionId">Partition identity.</param>
            /// <param name="producerId">Producer identity.</param>
            /// <param name="producerSeq">Requested sequence.</param>
            /// <param name="generation">Frozen generation.</param>
            /// <param name="cancellationToken">Cancellation token.</param>
            /// <returns>The confirmed sequence.</returns>
            public Task<ulong> AssignProducerSequenceAsync(
                ulong partitionId,
                ulong producerId,
                ulong producerSeq,
                ulong generation,
                CancellationToken cancellationToken = default) =>
                Task.FromResult(producerSeq);

            /// <inheritdoc />
            public Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
                byte[] newsgroup,
                byte[] messageId,
                ulong partitionId = 0,
                ulong generation = 0,
                CancellationToken cancellationToken = default)
            {
                if (_members.TryGetValue(Key(Encoding.ASCII.GetString(newsgroup), Encoding.ASCII.GetString(messageId)), out var hit))
                {
                    return Task.FromResult(OverviewMembershipLookupResult.Present(hit));
                }

                return Task.FromResult(OverviewMembershipLookupResult.Absent());
            }

            /// <inheritdoc />
            public Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
                OverviewMembershipPublishRequest request,
                CancellationToken cancellationToken = default)
            {
                var name = Encoding.ASCII.GetString(request.Newsgroup);
                _publishes[name] = PublishCount(name) + 1;
                if (request.Generation != Generation)
                {
                    return Task.FromResult(new OverviewMembershipPublishOutcome
                    {
                        Status = OverviewMembershipPublishStatus.GenerationMismatch,
                        FailureReason = "Frozen membership generation is stale.",
                    });
                }

                if (string.Equals(FailGroup, name, StringComparison.Ordinal))
                {
                    return Task.FromResult(new OverviewMembershipPublishOutcome
                    {
                        Status = OverviewMembershipPublishStatus.PartitionUnavailable,
                        FailureReason = "Target partition is unavailable.",
                    });
                }

                var messageId = Encoding.ASCII.GetString(request.Article.MessageId);
                var key = Key(name, messageId);
                if (_members.TryGetValue(key, out var existing))
                {
                    return Task.FromResult(new OverviewMembershipPublishOutcome
                    {
                        Status = OverviewMembershipPublishStatus.AlreadyPresent,
                        ArticleNumber = existing.ArticleNumber,
                        ProducerSeq = existing.ProducerSeq,
                    });
                }

                var lookup = new OverviewMembershipLookup
                {
                    PartitionId = request.PartitionId,
                    ArticleNumber = 1,
                    ProducerSeq = request.ProducerSeq,
                };
                _members[key] = lookup;
                if (CommitThenThrow)
                {
                    CommitThenThrow = false;
                    throw new IOException("Lost acknowledgement.");
                }

                return Task.FromResult(new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.Durable,
                    ArticleNumber = lookup.ArticleNumber,
                    ProducerSeq = request.ProducerSeq,
                });
            }

            private static string Key(string group, string messageId) => group + "\n" + messageId;
        }

        /// <summary>
        /// Membership sink that admits one producer stream in sequence order and bounds in-flight work.
        /// </summary>
        /// <remarks>
        /// This reproduces the persistent RPC pool plus partition admit wait: a later sequence that
        /// occupies a connection cannot complete until the earlier sequence is published.
        /// </remarks>
        private sealed class AdmitOrderedMembershipSink : IOverviewDbMembershipSink
        {
            private readonly InMemoryMembershipSink _inner = new();
            private readonly object _innerGate = new();
            private readonly SemaphoreSlim _inFlight;
            private readonly object _admitGate = new();
            private TaskCompletionSource _admitPulse = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private ulong _nextSeq = 1;
            private int _completed;

            /// <summary>Creates a sink with a bounded in-flight publish count.</summary>
            /// <param name="maxInFlight">Maximum concurrent publish calls.</param>
            public AdmitOrderedMembershipSink(int maxInFlight)
            {
                _inFlight = new SemaphoreSlim(maxInFlight, maxInFlight);
            }

            /// <summary>Number of durable publishes completed in admit order.</summary>
            public int CompletedCount => Volatile.Read(ref _completed);

            /// <summary>Registers one writable target.</summary>
            public void AddGroup(string name, ulong newsgroupId, ulong partitionId, int serverId, ulong generation) =>
                _inner.AddGroup(name, newsgroupId, partitionId, serverId, generation);

            /// <inheritdoc />
            public Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default)
            {
                lock (_innerGate)
                {
                    return _inner.ResolveTargetAsync(newsgroup, cancellationToken);
                }
            }

            /// <inheritdoc />
            public Task<ulong> AssignProducerSequenceAsync(
                ulong partitionId,
                ulong producerId,
                ulong producerSeq,
                ulong generation,
                CancellationToken cancellationToken = default)
            {
                lock (_innerGate)
                {
                    return _inner.AssignProducerSequenceAsync(partitionId, producerId, producerSeq, generation, cancellationToken);
                }
            }

            /// <inheritdoc />
            public Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
                byte[] newsgroup,
                byte[] messageId,
                ulong partitionId = 0,
                ulong generation = 0,
                CancellationToken cancellationToken = default)
            {
                lock (_innerGate)
                {
                    return _inner.TryGetMembershipAsync(newsgroup, messageId, partitionId, generation, cancellationToken);
                }
            }

            /// <inheritdoc />
            public async Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
                OverviewMembershipPublishRequest request,
                CancellationToken cancellationToken = default)
            {
                await _inFlight.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    while (true)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        Task wait;
                        lock (_admitGate)
                        {
                            if (request.ProducerSeq == _nextSeq)
                            {
                                break;
                            }

                            wait = _admitPulse.Task;
                        }

                        await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
                    }

                    var outcome = await _inner.PublishFrozenAsync(request, cancellationToken).ConfigureAwait(false);
                    lock (_admitGate)
                    {
                        _nextSeq++;
                        var pulse = _admitPulse;
                        _admitPulse = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        pulse.TrySetResult();
                    }

                    Interlocked.Increment(ref _completed);
                    return outcome;
                }
                finally
                {
                    _inFlight.Release();
                }
            }
        }

        /// <summary>Owns a temporary journal directory for one test.</summary>
        private sealed class TempJournalDirectory : IDisposable
        {
            public TempJournalDirectory()
            {
                Path = System.IO.Path.Combine(
                    System.IO.Path.GetTempPath(),
                    "vectornntp-overview-membership-tests",
                    Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(Path);
            }

            public string Path { get; }

            public void Dispose()
            {
                try
                {
                    if (Directory.Exists(Path))
                    {
                        Directory.Delete(Path, recursive: true);
                    }
                }
                catch (IOException)
                {
                }
            }
        }
    }
}
