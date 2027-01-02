using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.Common.Tests.Articles.OverviewDb
{
    /// <summary>Durable OverviewDB publisher journal identity, sequencing, and recovery contracts.</summary>
    public sealed class OverviewPublisherJournalTests
    {
        /// <summary>Local hop used when parsing articles before journal append.</summary>
        private const string LocalFqdn = "nntpd01.usenet.ninja";

        /// <summary>Producer identity survives journal close and reopen.</summary>
        [Fact]
        public void Open_PersistsProducerId_AcrossRestart()
        {
            using var dir = new TempJournalDirectory();
            ulong first;
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                first = journal.ProducerId;
                Assert.NotEqual(0UL, first);
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            Assert.Equal(first, reopened.ProducerId);
        }

        /// <summary>Independent journal directories receive independent producer identities.</summary>
        [Fact]
        public void Open_IndependentDirectories_UseIndependentProducerIds()
        {
            using var firstDir = new TempJournalDirectory();
            using var secondDir = new TempJournalDirectory();
            using var first = OverviewPublisherJournal.Open(firstDir.Path);
            using var second = OverviewPublisherJournal.Open(secondDir.Path);
            Assert.NotEqual(first.ProducerId, second.ProducerId);
        }

        /// <summary>Sequences start at 1, stay contiguous, and persist partition 1 with exact payload bytes.</summary>
        [Fact]
        public void Append_AssignsContiguousSequences_AndPersistsExactPayload()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var first = journal.Append(CreateRecord("<one@example.test>"));
            var second = journal.Append(CreateRecord("<two@example.test>", newsgroups: "alt.test,rec.test"));

            Assert.Equal(1UL, first.ProducerSeq);
            Assert.Equal(2UL, second.ProducerSeq);
            Assert.Equal(journal.ProducerId, first.ProducerId);
            Assert.Equal(OverviewPublisherJournal.InitialPartitionId, first.PartitionId);
            Assert.Equal(OverviewPublisherJournal.InitialPartitionId, second.PartitionId);

            var decoded = OverviewArticleV1Codec.Decode(second.Payload);
            Assert.Equal(2, decoded.Newsgroups.Count);
            Assert.Equal(journal.ProducerId, decoded.ProducerId);
            Assert.Equal(2UL, decoded.ProducerSeq);

            journal.Dispose();
            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            var pending = reopened.GetPending();
            Assert.Equal(2, pending.Length);
            Assert.Equal(first.Payload, pending[0].Payload);
            Assert.Equal(second.Payload, pending[1].Payload);
            Assert.Equal(1UL, pending[0].ProducerSeq);
            Assert.Equal(2UL, pending[1].ProducerSeq);
        }

        /// <summary>Deferred journal bytes become recoverable only after the flush boundary.</summary>
        [Fact]
        public void DeferredFlush_PersistsMembershipStateAfterFlush()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                var entry = journal.Append(CreateRecord("<defer@example.test>"));
                var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
                journal.BeginDeferredFlush();
                journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 21, 1, 1);
                journal.EndDeferredFlush();
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            var membership = Assert.Single(reopened.GetMemberships(1));
            Assert.Equal(OverviewJournalMembershipState.Resolved, membership.State);
            Assert.Equal(21UL, membership.PartitionId);
        }

        /// <summary>A multi-newsgroup article consumes one producer sequence.</summary>
        [Fact]
        public void Append_MultiNewsgroupArticle_ConsumesOneSequence()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<multi@example.test>", newsgroups: "alt.test,rec.test,comp.test"));
            Assert.Equal(1UL, entry.ProducerSeq);
            Assert.Single(journal.GetPending());
            Assert.Equal(3, OverviewArticleV1Codec.Decode(entry.Payload).Newsgroups.Count);
        }

        /// <summary>Concurrent appends allocate unique contiguous sequences.</summary>
        [Fact]
        public void Append_ConcurrentSubmissions_AllocateUniqueSequences()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var seqs = new ulong[32];
            Parallel.For(0, seqs.Length, i =>
            {
                seqs[i] = journal.Append(CreateRecord($"<c{i}@example.test>")).ProducerSeq;
            });

            Array.Sort(seqs);
            Assert.Equal(Enumerable.Range(1, seqs.Length).Select(static n => (ulong)n), seqs);
        }

        /// <summary>MarkPublished removes the pending entry without consuming a later sequence.</summary>
        [Fact]
        public void MarkPublished_RemovesPending_AndRestartContinuesSequence()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                var first = journal.Append(CreateRecord("<pub@example.test>"));
                journal.MarkPublished(first.ProducerSeq);
                Assert.Empty(journal.GetPending());
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            Assert.Empty(reopened.GetPending());
            var next = reopened.Append(CreateRecord("<next@example.test>"));
            Assert.Equal(2UL, next.ProducerSeq);
        }

        /// <summary>A torn trailing journal record is truncated and does not consume a sequence.</summary>
        [Fact]
        public void Recover_TruncatesTornTail()
        {
            using var dir = new TempJournalDirectory();
            byte[] payload;
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                payload = journal.Append(CreateRecord("<torn@example.test>")).Payload;
            }

            var journalPath = Path.Combine(dir.Path, OverviewPublisherJournal.JournalFileName);
            File.AppendAllBytes(journalPath, [0x01, 0x02, 0x03]);

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            var pending = Assert.Single(reopened.GetPending());
            Assert.Equal(payload, pending.Payload);
            var next = reopened.Append(CreateRecord("<after-torn@example.test>"));
            Assert.Equal(2UL, next.ProducerSeq);
        }

        /// <summary>A complete record with a corrupt checksum fails closed.</summary>
        [Fact]
        public void Recover_CompleteChecksumCorruption_FailsClosed()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                _ = journal.Append(CreateRecord("<crc@example.test>"));
            }

            var journalPath = Path.Combine(dir.Path, OverviewPublisherJournal.JournalFileName);
            var bytes = File.ReadAllBytes(journalPath);
            bytes[^1] ^= 0xFF;
            File.WriteAllBytes(journalPath, bytes);

            var ex = Assert.Throws<InvalidOperationException>(() => OverviewPublisherJournal.Open(dir.Path));
            Assert.Contains("checksum", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>A complete record with an impossible payload length fails closed.</summary>
        [Fact]
        public void Recover_CompletePayloadLengthCorruption_FailsClosed()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                Assert.NotEqual(0UL, journal.ProducerId);
            }

            const int headerBytes = 44;
            const int maxPayloadBytes = 1_048_576;
            var payloadLen = maxPayloadBytes + 1;
            var record = new byte[headerBytes + payloadLen + 4];
            record[0] = (byte)'O';
            record[1] = (byte)'V';
            record[2] = (byte)'D';
            record[3] = (byte)'J';
            record[40] = 0x01;
            record[41] = 0x00;
            record[42] = 0x10;
            record[43] = 0x00;
            File.WriteAllBytes(Path.Combine(dir.Path, OverviewPublisherJournal.JournalFileName), record);

            var ex = Assert.Throws<InvalidOperationException>(() => OverviewPublisherJournal.Open(dir.Path));
            Assert.Contains("payload length", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Crash after a publisher confirm but before the published record is written
        /// leaves the same pending submission for safe republish.
        /// </summary>
        [Fact]
        public void Recover_UnmarkedConfirm_KeepsPendingSubmission()
        {
            using var dir = new TempJournalDirectory();
            byte[] payload;
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                payload = journal.Append(CreateRecord("<unmarked@example.test>")).Payload;
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            var pending = Assert.Single(reopened.GetPending());
            Assert.Equal(payload, pending.Payload);
            Assert.Equal(1UL, pending.ProducerSeq);
        }

        /// <summary>A disposed journal cannot report a successful durable append.</summary>
        [Fact]
        public void Append_AfterDispose_DoesNotReportDurableAcceptance()
        {
            using var dir = new TempJournalDirectory();
            var journal = OverviewPublisherJournal.Open(dir.Path);
            journal.Dispose();
            Assert.Throws<ObjectDisposedException>(() => journal.Append(CreateRecord("<disposed@example.test>")));
            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            Assert.Empty(reopened.GetPending());
            Assert.Equal(1UL, reopened.Append(CreateRecord("<after-dispose@example.test>")).ProducerSeq);
        }

        /// <summary>A corrupt producer identity file fails closed.</summary>
        [Fact]
        public void Open_CorruptProducerId_FailsClosed()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                Assert.NotEqual(0UL, journal.ProducerId);
            }

            File.WriteAllBytes(Path.Combine(dir.Path, OverviewPublisherJournal.ProducerIdFileName), [1, 2, 3]);
            var ex = Assert.Throws<InvalidOperationException>(() => OverviewPublisherJournal.Open(dir.Path));
            Assert.Contains("corrupt", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Version-2 append freezes the canonical target set in ordinal order.</summary>
        [Fact]
        public void Append_FreezesCanonicalTargetMemberships()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<freeze@example.test>", newsgroups: "rec.test,alt.test"));
            var memberships = journal.GetMemberships(entry.ProducerSeq);
            Assert.Equal(2, memberships.Length);
            Assert.Equal("alt.test"u8.ToArray(), memberships[0].Newsgroup);
            Assert.Equal("rec.test"u8.ToArray(), memberships[1].Newsgroup);
            Assert.Equal(OverviewJournalMembershipState.Unresolved, memberships[0].State);
            Assert.Equal(0UL, memberships[0].ProducerSeq);
        }

        /// <summary>A frozen assignment cannot be redirected to another partition.</summary>
        [Fact]
        public void RecordMembershipResolved_RejectsChangedAssignment()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<immut@example.test>"));
            var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
            journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 21, 1, 1);
            Assert.Throws<InvalidOperationException>(
                () => journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 22, 1, 1));
            var frozen = journal.GetMembership(entry.ProducerSeq, group)!;
            Assert.Equal(21UL, frozen.PartitionId);
        }

        /// <summary>Independent partition streams assign independent sequences.</summary>
        [Fact]
        public void AssignMembershipSequence_UsesIndependentPartitionStreams()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var entry = journal.Append(CreateRecord("<seq@example.test>", newsgroups: "alt.test,rec.test"));
            var memberships = journal.GetMemberships(entry.ProducerSeq);
            journal.RecordMembershipResolved(entry.ProducerSeq, memberships[0].Newsgroup, 11, 21, 1, 1);
            journal.RecordMembershipResolved(entry.ProducerSeq, memberships[1].Newsgroup, 12, 22, 1, 1);
            journal.AssignMembershipSequence(entry.ProducerSeq, memberships[0].Newsgroup);
            journal.AssignMembershipSequence(entry.ProducerSeq, memberships[1].Newsgroup);
            journal.AssignMembershipSequence(entry.ProducerSeq, memberships[0].Newsgroup);
            Assert.Equal(1UL, journal.GetMembership(entry.ProducerSeq, memberships[0].Newsgroup)!.ProducerSeq);
            Assert.Equal(1UL, journal.GetMembership(entry.ProducerSeq, memberships[1].Newsgroup)!.ProducerSeq);
        }

        /// <summary>A committed article number, including the unsigned 64-bit maximum, survives restart.</summary>
        [Fact]
        public void RecordMembershipCommitted_PersistsFullUnsignedArticleNumber()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                var entry = journal.Append(CreateRecord("<ulong@example.test>"));
                var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
                journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 21, 1, 1);
                journal.AssignMembershipSequence(entry.ProducerSeq, group);
                journal.RecordMembershipCommitted(entry.ProducerSeq, group, ulong.MaxValue, 1);
            }

            using var reopened = OverviewPublisherJournal.Open(dir.Path);
            var pending = Assert.Single(reopened.GetPending());
            var membership = Assert.Single(reopened.GetMemberships(pending.ProducerSeq));
            Assert.Equal(ulong.MaxValue, membership.ArticleNumber);
            Assert.Equal(OverviewJournalMembershipState.Committed, membership.State);
        }

        /// <summary>An unknown journal format version fails closed.</summary>
        [Fact]
        public void Recover_UnknownVersion_FailsClosed()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                _ = journal.Append(CreateRecord("<ver@example.test>"));
            }

            var path = Path.Combine(dir.Path, OverviewPublisherJournal.JournalFileName);
            var bytes = File.ReadAllBytes(path);
            bytes[4] = 9;
            File.WriteAllBytes(path, bytes);
            var ex = Assert.Throws<InvalidOperationException>(() => OverviewPublisherJournal.Open(dir.Path));
            Assert.True(
                ex.Message.Contains("version", StringComparison.OrdinalIgnoreCase)
                || ex.Message.Contains("checksum", StringComparison.OrdinalIgnoreCase)
                || ex.Message.Contains("header", StringComparison.OrdinalIgnoreCase));
        }

        /// <summary>An unknown version-2 record type fails closed.</summary>
        [Fact]
        public void Recover_UnknownRecordType_FailsClosed()
        {
            using var dir = new TempJournalDirectory();
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                _ = journal.Append(CreateRecord("<type@example.test>"));
            }

            var path = Path.Combine(dir.Path, OverviewPublisherJournal.JournalFileName);
            var bytes = File.ReadAllBytes(path);
            bytes[6] = 99;
            File.WriteAllBytes(path, bytes);
            var ex = Assert.Throws<InvalidOperationException>(() => OverviewPublisherJournal.Open(dir.Path));
            Assert.True(
                ex.Message.Contains("type", StringComparison.OrdinalIgnoreCase)
                || ex.Message.Contains("checksum", StringComparison.OrdinalIgnoreCase));
        }

        /// <summary>A version-1 journal is upgraded and leaves the original file as a backup.</summary>
        [Fact]
        public void Open_Version1Journal_UpgradesWithoutReinterpretingRecords()
        {
            using var dir = new TempJournalDirectory();
            ulong producerId;
            byte[] payload;
            using (var journal = OverviewPublisherJournal.Open(dir.Path))
            {
                producerId = journal.ProducerId;
                payload = journal.Append(CreateRecord("<v1@example.test>", newsgroups: "rec.test,alt.test")).Payload;
            }

            File.WriteAllBytes(
                Path.Combine(dir.Path, OverviewPublisherJournal.JournalFileName),
                OverviewPublisherJournal.EncodeVersion1Submit(producerId, 1, 1, payload));

            using var upgraded = OverviewPublisherJournal.Open(dir.Path);
            var pending = Assert.Single(upgraded.GetPending());
            Assert.Equal(payload, pending.Payload);
            Assert.Equal(2, upgraded.GetMemberships(1).Length);
            Assert.True(File.Exists(Path.Combine(dir.Path, OverviewPublisherJournal.Version1BackupFileName)));
        }

        /// <summary>Invalid metadata is rejected before a sequence is consumed.</summary>
        [Fact]
        public void Append_InvalidMetadata_DoesNotConsumeSequence()
        {
            using var dir = new TempJournalDirectory();
            using var journal = OverviewPublisherJournal.Open(dir.Path);
            var invalid = CreateRecord("<bad-group@example.test>", newsgroups: "alt.test,ALT.TEST");
            Assert.Throws<OverviewCanonicalisationException>(() => journal.Append(invalid));
            var accepted = journal.Append(CreateRecord("<ok@example.test>"));
            Assert.Equal(1UL, accepted.ProducerSeq);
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

        /// <summary>Owns a temporary journal directory for one test.</summary>
        private sealed class TempJournalDirectory : IDisposable
        {
            public TempJournalDirectory()
            {
                Path = System.IO.Path.Combine(
                    System.IO.Path.GetTempPath(),
                    "vectornntp-overview-journal-tests",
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
