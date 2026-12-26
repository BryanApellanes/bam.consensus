using System.Text;
using Bam.Test;
using static Bam.Consensus.Tests.Unit.RaftTestData;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// The durable log keeps every acknowledged entry and vote: it locks its directory, recovers from a failed write,
/// drops only what a crash can leave, and refuses to open over any other damage.
/// </summary>
[UnitTestMenu("RaftReplicationLogShould", Selector = "rlog")]
public class RaftReplicationLogShould : UnitTestMenuContainer
{
    [UnitTest]
    public void LockItsDirectoryAgainstASecondLog()
    {
        When.A<RaftReplicationLogShould>("opens a second log on a directory that is open, then after closing the first", () => this, _ => InFolder(folder =>
        {
            bool refused;
            using (RaftReplicationLog first = new RaftReplicationLog(folder))
            {
                first.SaveElectionAsync(new RaftLeaderElection(5, new RaftVote(5, B))).GetAwaiter().GetResult();
                refused = Fails<IOException>(() => new RaftReplicationLog(folder).Dispose());
            }
            using RaftReplicationLog second = new RaftReplicationLog(folder);
            return new LockOutcome(refused, second.Election);
        }))
        .TheTest
        .ShouldPass<LockOutcome>((because, outcome) =>
        {
            because.ItsTrue("a second log can't open a directory in use, so two processes can't both vote in term 5", outcome.Refused);
            because.ItsTrue($"once the first closes, the next sees its vote ({outcome.Election})", outcome.Election == new RaftLeaderElection(5, new RaftVote(5, B)));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void OverwriteWhatAFailedWriteLeft()
    {
        When.A<RaftReplicationLogShould>("fails a write part-way, appends the same entries again, and reopens", () => this, _ => InFolder(folder =>
        {
            bool failed;
            long lastAfterFailure;
            using (RaftReplicationLog log = new RaftReplicationLog(folder))
            {
                log.SaveElectionAsync(new RaftLeaderElection(1, null)).GetAwaiter().GetResult();
                log.AppendAsync(new[] { Entry(1, 1, "one") }).GetAwaiter().GetResult();
                log.FailAfterRecords = 1;
                failed = Fails<IOException>(() => log.AppendAsync(new[] { Entry(2, 1, "two"), Entry(3, 1, "three") }).GetAwaiter().GetResult());
                lastAfterFailure = log.LastIndex;
                log.AppendAsync(new[] { Entry(2, 1, "two"), Entry(3, 1, "three") }).GetAwaiter().GetResult();
            }
            using RaftReplicationLog reopened = new RaftReplicationLog(folder);
            return new FailedWriteOutcome(failed, lastAfterFailure, Payloads(reopened), reopened.DroppedTornRecord);
        }))
        .TheTest
        .ShouldPass<FailedWriteOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the failed write is reported and stores nothing ({outcome.LastAfterFailure})", outcome.Failed && outcome.LastAfterFailure == 1);
            because.ItsTrue($"every acknowledged entry comes back ({string.Join(",", outcome.Payloads)})", outcome.Payloads.SequenceEqual(new[] { "one", "two", "three" }));
            because.ItsFalse("nothing needed dropping", outcome.Dropped);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void DropOnlyAnIncompleteFinalRecord()
    {
        When.A<RaftReplicationLogShould>("cuts five bytes off the last record, then damages a record in the middle", () => this, _ => InFolder(folder =>
        {
            WriteThree(folder);
            string entries = Path.Combine(folder, "entries.log");
            byte[] file = File.ReadAllBytes(entries);
            File.WriteAllBytes(entries, file[..^5]);
            List<string> afterCut;
            bool dropped;
            using (RaftReplicationLog reopened = new RaftReplicationLog(folder))
            {
                afterCut = Payloads(reopened);
                dropped = reopened.DroppedTornRecord;
                reopened.AppendAsync(new[] { Entry(3, 1, "three") }).GetAwaiter().GetResult();
            }
            byte[] whole = File.ReadAllBytes(entries);
            whole[33] ^= 0xFF;
            File.WriteAllBytes(entries, whole);
            bool refused = Fails<InvalidDataException>(() => new RaftReplicationLog(folder).Dispose());
            return new TornOutcome(afterCut, dropped, refused, File.ReadAllBytes(entries).Length == whole.Length);
        }))
        .TheTest
        .ShouldPass<TornOutcome>((because, outcome) =>
        {
            because.ItsTrue($"a cut final record is dropped, keeping the two before it ({string.Join(",", outcome.AfterCut)})", outcome.Dropped && outcome.AfterCut.SequenceEqual(new[] { "one", "two" }));
            because.ItsTrue("damage with records after it stops the open", outcome.Refused);
            because.ItsTrue("and the file is left as it was, not cut short", outcome.FileKept);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void KeepThePreviousVoteWhenTheLatestSlotIsTorn()
    {
        When.A<RaftReplicationLogShould>("stores two votes, tears the later one's slot, reopens, and stores a third", () => this, _ => InFolder(folder =>
        {
            using (RaftReplicationLog log = new RaftReplicationLog(folder))
            {
                log.SaveElectionAsync(new RaftLeaderElection(3, new RaftVote(3, B))).GetAwaiter().GetResult();
                log.SaveElectionAsync(new RaftLeaderElection(4, new RaftVote(4, C))).GetAwaiter().GetResult();
            }
            string path = Path.Combine(folder, "election.bin");
            byte[] file = File.ReadAllBytes(path);
            file[22] ^= 0xFF;
            File.WriteAllBytes(path, file);
            RaftLeaderElection afterTear;
            using (RaftReplicationLog reopened = new RaftReplicationLog(folder))
            {
                afterTear = reopened.Election;
                reopened.SaveElectionAsync(new RaftLeaderElection(5, null)).GetAwaiter().GetResult();
            }
            using RaftReplicationLog last = new RaftReplicationLog(folder);
            return new SlotOutcome(afterTear, last.Election);
        }))
        .TheTest
        .ShouldPass<SlotOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the vote before the torn one comes back ({outcome.AfterTear})", outcome.AfterTear == new RaftLeaderElection(3, new RaftVote(3, B)));
            because.ItsTrue($"a later write replaces the torn slot and survives reopening ({outcome.Last})", outcome.Last == new RaftLeaderElection(5, null));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseAPayloadOverItsLimit()
    {
        When.A<RaftReplicationLogShould>("appends 17 bytes to a log that holds at most 16, then 16 bytes", () => this, _ => InFolder(folder =>
        {
            bool refused;
            using (RaftReplicationLog log = new RaftReplicationLog(folder, 16))
            {
                log.SaveElectionAsync(new RaftLeaderElection(1, null)).GetAwaiter().GetResult();
                refused = Fails<InvalidOperationException>(() => log.AppendAsync(new[] { new RaftLogEntry(1, 1, DateTimeOffset.UnixEpoch, new byte[17]) }).GetAwaiter().GetResult());
                log.AppendAsync(new[] { new RaftLogEntry(1, 1, DateTimeOffset.UnixEpoch, new byte[16]) }).GetAwaiter().GetResult();
            }
            using RaftReplicationLog reopened = new RaftReplicationLog(folder, 16);
            return new LimitOutcome(refused, reopened.LastIndex);
        }))
        .TheTest
        .ShouldPass<LimitOutcome>((because, outcome) =>
        {
            because.ItsTrue("an entry over the limit is refused before anything is written", outcome.Refused);
            because.ItsTrue($"an entry at the limit is stored and reopens ({outcome.LastIndex})", outcome.LastIndex == 1);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseToOpenWhenBothVoteSlotsAreDamaged()
    {
        When.A<RaftReplicationLogShould>("stores two votes, damages both slots, and reopens; then tears a first-ever vote", () => this, _ =>
        {
            bool refused = InFolder(folder =>
            {
                using (RaftReplicationLog log = new RaftReplicationLog(folder))
                {
                    log.SaveElectionAsync(new RaftLeaderElection(5, new RaftVote(5, B))).GetAwaiter().GetResult();
                    log.SaveElectionAsync(new RaftLeaderElection(6, new RaftVote(6, B))).GetAwaiter().GetResult();
                }
                string path = Path.Combine(folder, "election.bin");
                byte[] file = File.ReadAllBytes(path);
                file[22] ^= 0xFF;
                file[4096 + 22] ^= 0xFF;
                File.WriteAllBytes(path, file);
                return Fails<InvalidDataException>(() => new RaftReplicationLog(folder).Dispose());
            });
            RaftLeaderElection afterFirstTorn = InFolder(folder =>
            {
                using (RaftReplicationLog log = new RaftReplicationLog(folder))
                {
                    log.SaveElectionAsync(new RaftLeaderElection(1, new RaftVote(1, B))).GetAwaiter().GetResult();
                }
                string path = Path.Combine(folder, "election.bin");
                byte[] file = File.ReadAllBytes(path);
                file[4096 + 22] ^= 0xFF;
                File.WriteAllBytes(path, file);
                using RaftReplicationLog reopened = new RaftReplicationLog(folder);
                return reopened.Election;
            });
            return new DamagedVoteOutcome(refused, afterFirstTorn);
        })
        .TheTest
        .ShouldPass<DamagedVoteOutcome>((because, outcome) =>
        {
            because.ItsTrue("two damaged slots stop the open, so the node can't vote again in term 6", outcome.Refused);
            because.ItsTrue($"a torn first-ever vote beside a blank slot opens with no vote, since its reply was never sent ({outcome.AfterFirstTorn})", outcome.AfterFirstTorn == RaftLeaderElection.Initial);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseToOpenWhenTheVoteFileCantMatchTheEntries()
    {
        When.A<RaftReplicationLogShould>("deletes election.bin beside entries, then stores a term older than the last entry's", () => this, _ =>
        {
            bool missing = InFolder(folder =>
            {
                WriteThree(folder);
                File.Delete(Path.Combine(folder, "election.bin"));
                return Fails<InvalidDataException>(() => new RaftReplicationLog(folder).Dispose());
            });
            bool older = InFolder(folder =>
            {
                using (RaftReplicationLog log = new RaftReplicationLog(folder))
                {
                    log.SaveElectionAsync(new RaftLeaderElection(2, null)).GetAwaiter().GetResult();
                    log.AppendAsync(new[] { Entry(1, 3, "from-term-3") }).GetAwaiter().GetResult();
                }
                return Fails<InvalidDataException>(() => new RaftReplicationLog(folder).Dispose());
            });
            return new MismatchOutcome(missing, older);
        })
        .TheTest
        .ShouldPass<MismatchOutcome>((because, outcome) =>
        {
            because.ItsTrue("a missing vote file beside entries stops the open", outcome.Missing);
            because.ItsTrue("a stored term older than the last entry's stops the open", outcome.Older);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseToOpenWithALowerPayloadLimitThanItsRecords()
    {
        When.A<RaftReplicationLogShould>("stores a 100-byte payload, then reopens with a 16-byte limit", () => this, _ => InFolder(folder =>
        {
            using (RaftReplicationLog log = new RaftReplicationLog(folder))
            {
                log.SaveElectionAsync(new RaftLeaderElection(1, null)).GetAwaiter().GetResult();
                log.AppendAsync(new[] { new RaftLogEntry(1, 1, DateTimeOffset.UnixEpoch, new byte[100]) }).GetAwaiter().GetResult();
            }
            long length = new FileInfo(Path.Combine(folder, "entries.log")).Length;
            bool refused = Fails<InvalidDataException>(() => new RaftReplicationLog(folder, 16).Dispose());
            using RaftReplicationLog reopened = new RaftReplicationLog(folder);
            return new LowerLimitOutcome(refused, new FileInfo(Path.Combine(folder, "entries.log")).Length == length, reopened.LastIndex);
        }))
        .TheTest
        .ShouldPass<LowerLimitOutcome>((because, outcome) =>
        {
            because.ItsTrue("a record over the new limit stops the open rather than being dropped as torn", outcome.Refused);
            because.ItsTrue("the file is left whole, and reopens with the old limit", outcome.FileKept && outcome.LastIndex == 1);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseWritesAfterAFailedTruncate()
    {
        When.A<RaftReplicationLogShould>("fails a truncation after the file is shortened, then appends", () => this, _ => InFolder(folder =>
        {
            bool truncateFailed;
            bool appendRefused;
            bool voteRefused;
            using (RaftReplicationLog log = new RaftReplicationLog(folder))
            {
                log.SaveElectionAsync(new RaftLeaderElection(1, null)).GetAwaiter().GetResult();
                log.AppendAsync(new[] { Entry(1, 1, "one"), Entry(2, 1, "two"), Entry(3, 1, "three") }).GetAwaiter().GetResult();
                log.FailNextTruncate = true;
                truncateFailed = Fails<IOException>(() => log.TruncateFromAsync(2).GetAwaiter().GetResult());
                appendRefused = Fails<IOException>(() => log.AppendAsync(new[] { Entry(4, 1, "four") }).GetAwaiter().GetResult());
                voteRefused = Fails<IOException>(() => log.SaveElectionAsync(new RaftLeaderElection(2, null)).GetAwaiter().GetResult());
            }
            using RaftReplicationLog reopened = new RaftReplicationLog(folder);
            return new FailedTruncateOutcome(truncateFailed, appendRefused, voteRefused, Payloads(reopened));
        }))
        .TheTest
        .ShouldPass<FailedTruncateOutcome>((because, outcome) =>
        {
            because.ItsTrue("the truncation reports its failure", outcome.TruncateFailed);
            because.ItsTrue("later writes are refused until the log is reopened", outcome.AppendRefused && outcome.VoteRefused);
            because.ItsTrue($"reopening finds a readable log ({string.Join(",", outcome.Payloads)})", outcome.Payloads.SequenceEqual(new[] { "one" }));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private static TResult InFolder<TResult>(Func<string, TResult> work)
    {
        string folder = Path.Combine(Path.GetTempPath(), "bam-raft-log-" + Guid.NewGuid().ToString("N"));
        try
        {
            return work(folder);
        }
        finally
        {
            Directory.Delete(folder, true);
        }
    }

    private static void WriteThree(string folder)
    {
        using RaftReplicationLog log = new RaftReplicationLog(folder);
        log.SaveElectionAsync(new RaftLeaderElection(1, null)).GetAwaiter().GetResult();
        log.AppendAsync(new[] { Entry(1, 1, "one"), Entry(2, 1, "two"), Entry(3, 1, "three") }).GetAwaiter().GetResult();
    }

    private static List<string> Payloads(IRaftReplicationLog log)
        => Enumerable.Range(1, (int)log.LastIndex).Select(index => Encoding.UTF8.GetString(log.EntryAt(index)!.Payload)).ToList();

    private static bool Fails<TException>(Action action)
        where TException : Exception
    {
        try
        {
            action();
            return false;
        }
        catch (TException)
        {
            return true;
        }
    }

    private sealed record DamagedVoteOutcome(bool Refused, RaftLeaderElection AfterFirstTorn);

    private sealed record MismatchOutcome(bool Missing, bool Older);

    private sealed record LowerLimitOutcome(bool Refused, bool FileKept, long LastIndex);

    private sealed record FailedTruncateOutcome(bool TruncateFailed, bool AppendRefused, bool VoteRefused, List<string> Payloads);

    private sealed record LockOutcome(bool Refused, RaftLeaderElection Election);

    private sealed record FailedWriteOutcome(bool Failed, long LastAfterFailure, List<string> Payloads, bool Dropped);

    private sealed record TornOutcome(List<string> AfterCut, bool Dropped, bool Refused, bool FileKept);

    private sealed record SlotOutcome(RaftLeaderElection AfterTear, RaftLeaderElection Last);

    private sealed record LimitOutcome(bool Refused, long LastIndex);
}
