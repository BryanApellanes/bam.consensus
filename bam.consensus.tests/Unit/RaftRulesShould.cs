using System.Text;
using Bam.Test;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// One test for each fault in the design's findings table that the port corrects (threeheadz-tracker#95), plus the
/// durable log.
/// </summary>
[UnitTestMenu("RaftRulesShould", Selector = "rrl")]
public class RaftRulesShould : UnitTestMenuContainer
{
    private static readonly RaftNodeIdentifier A = new RaftNodeIdentifier("a");
    private static readonly RaftNodeIdentifier B = new RaftNodeIdentifier("b");
    private static readonly RaftNodeIdentifier C = new RaftNodeIdentifier("c");

    [UnitTest]
    public void ConstructARingWithoutRecursing()
    {
        When.A<RaftRulesShould>("constructs a ring and reads its local node (the legacy constructor recursed without end)", () => this, _ =>
        {
            RaftRing ring = Ring(A, new InMemoryRaftReplicationLog(), new RecordingState(), B, C);
            return new ConstructOutcome(ring.LocalNode, ring.RingSize, ring.NodeState);
        })
        .TheTest
        .ShouldPass<ConstructOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the local node is the one given ({outcome.LocalNode})", outcome.LocalNode == A);
            because.ItsTrue($"the ring counts itself ({outcome.RingSize})", outcome.RingSize == 3);
            because.ItsTrue("it starts as a follower", outcome.State == RaftNodeState.Follower);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseAnAppendWhosePreviousEntryDiffers()
    {
        When.A<RaftRulesShould>("plans appends against a log of terms 1, 1, 2 (legacy entries had no index or term)", () => this, _ =>
        {
            InMemoryRaftReplicationLog log = LogOf(1, 1, 2);
            RaftReplicationRules rules = new RaftReplicationRules();
            RaftAppendPlan wrongTerm = rules.Accept(Append(3, 2, 2, Entry(3, 3)), log);
            RaftAppendPlan missing = rules.Accept(Append(3, 5, 2, Entry(6, 3)), log);
            RaftAppendPlan matching = rules.Accept(Append(3, 3, 2, Entry(4, 3)), log);
            RaftAppendPlan conflict = rules.Accept(Append(3, 2, 1, Entry(3, 3), Entry(4, 3)), log);
            RaftAppendPlan repeat = rules.Accept(Append(2, 1, 1, Entry(2, 1)), log);
            return new AppendOutcome(wrongTerm, missing, matching, conflict, repeat);
        })
        .TheTest
        .ShouldPass<AppendOutcome>((because, outcome) =>
        {
            because.ItsFalse("a previous entry of another term is refused", outcome.WrongTerm.Success);
            because.ItsFalse("a previous entry past the end is refused", outcome.Missing.Success);
            because.ItsTrue("a matching previous entry is accepted, and the entry appended", outcome.Matching.Success && outcome.Matching.TruncateFrom == null && outcome.Matching.NewEntries.Count == 1 && outcome.Matching.MatchIndex == 4);
            because.ItsTrue($"a conflicting entry is removed with everything after it ({outcome.Conflict.TruncateFrom})", outcome.Conflict.Success && outcome.Conflict.TruncateFrom == 3 && outcome.Conflict.NewEntries.Count == 2);
            because.ItsTrue("a repeated append keeps what follows it: nothing is removed or appended", outcome.Repeat.Success && outcome.Repeat.TruncateFrom == null && outcome.Repeat.NewEntries.Count == 0 && outcome.Repeat.MatchIndex == 2);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RefuseAVoteForACandidateWithAStaleLog()
    {
        When.A<RaftRulesShould>("decides votes for a voter whose last entry is index 5 of term 3 (the legacy vote never compared logs)", () => this, _ =>
        {
            RaftElectionRules rules = new RaftElectionRules();
            RaftLeaderElection fresh = new RaftLeaderElection(3, null);
            List<bool> granted = new List<bool>
            {
                rules.Decide(new RaftVoteRequest(4, B, 9, 2), fresh, 3, 5).Granted,
                rules.Decide(new RaftVoteRequest(4, B, 4, 3), fresh, 3, 5).Granted,
                rules.Decide(new RaftVoteRequest(4, B, 5, 3), fresh, 3, 5).Granted,
                rules.Decide(new RaftVoteRequest(4, B, 1, 4), fresh, 3, 5).Granted,
            };
            RaftVoteDecision first = rules.Decide(new RaftVoteRequest(4, B, 5, 3), fresh, 3, 5);
            RaftVoteDecision second = rules.Decide(new RaftVoteRequest(4, C, 5, 3), first.Election, 3, 5);
            RaftVoteDecision again = rules.Decide(new RaftVoteRequest(4, B, 5, 3), first.Election, 3, 5);
            RaftVoteDecision stale = rules.Decide(new RaftVoteRequest(2, C, 9, 9), fresh, 3, 5);
            return new VoteOutcome(granted, first, second, again, stale);
        })
        .TheTest
        .ShouldPass<VoteOutcome>((because, outcome) =>
        {
            because.ItsTrue($"an earlier last term or a shorter log is refused; an equal or later one is granted ({string.Join(",", outcome.Granted)})", outcome.Granted.SequenceEqual(new[] { false, false, true, true }));
            because.ItsTrue("a granted vote is stored for the request's term", outcome.First.Changed && outcome.First.Election == new RaftLeaderElection(4, new RaftVote(4, B)));
            because.ItsFalse("a second candidate in the same term is refused", outcome.Second.Granted);
            because.ItsTrue("the same candidate asking again is granted again, with nothing new to store", outcome.Again.Granted && !outcome.Again.Changed);
            because.ItsTrue("a request from an earlier term is refused and changes nothing", !outcome.Stale.Granted && !outcome.Stale.Changed);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void CountAMajorityOfTheWholeRing()
    {
        When.A<RaftRulesShould>("counts majorities, the local node included (the legacy ring took 51% of the other nodes)", () => this, _ =>
            new MajorityOutcome(new List<bool>
            {
                RaftElectionRules.HasMajority(1, 2), RaftElectionRules.HasMajority(2, 2),
                RaftElectionRules.HasMajority(1, 3), RaftElectionRules.HasMajority(2, 3),
                RaftElectionRules.HasMajority(2, 4), RaftElectionRules.HasMajority(3, 4),
                RaftElectionRules.HasMajority(2, 5), RaftElectionRules.HasMajority(3, 5),
            }))
        .TheTest
        .ShouldPass<MajorityOutcome>((because, outcome) =>
        {
            because.ItsTrue($"2 needs 2, 3 needs 2, 4 needs 3, 5 needs 3 ({string.Join(",", outcome.Results)})",
                outcome.Results.SequenceEqual(new[] { false, true, false, true, false, true, false, true }));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RecognizeTheLeaderFromAHeartbeat()
    {
        When.A<RaftRulesShould>("gives a follower a heartbeat, then a proposal (the legacy ring compared a string with an identifier)", () => this, _ =>
        {
            RaftRing follower = Ring(A, new InMemoryRaftReplicationLog(), new RecordingState(), B, C);
            RaftAppendResponse heartbeat = follower.ReceiveAppendEntriesAsync(new RaftAppendRequest(1, B, 0, 0, Array.Empty<RaftLogEntry>(), 0)).GetAwaiter().GetResult();
            RaftProposalResult proposal = follower.ProposeAsync(Encoding.UTF8.GetBytes("x")).GetAwaiter().GetResult();
            return new HeartbeatOutcome(heartbeat, follower.Leader, follower.CurrentTerm, proposal);
        })
        .TheTest
        .ShouldPass<HeartbeatOutcome>((because, outcome) =>
        {
            because.ItsTrue("the heartbeat is accepted", outcome.Heartbeat.Success);
            because.ItsTrue($"the follower knows the leader and its term ({outcome.Leader}, {outcome.Term})", outcome.Leader == B && outcome.Term == 1);
            because.ItsTrue($"a proposal is sent to that leader ({outcome.Proposal})", outcome.Proposal is RaftProposalResult.NotLeader notLeader && notLeader.Leader == B);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void ApplyOneOperationAsOneEntry()
    {
        When.A<RaftRulesShould>("proposes three operations on a one-node ring (the legacy ring wrote one entry per property)", () => this, _ =>
        {
            RecordingState state = new RecordingState();
            InMemoryRaftReplicationLog log = new InMemoryRaftReplicationLog();
            RaftRing ring = Ring(A, log, state);
            for (int tick = 0; tick < 30 && ring.NodeState != RaftNodeState.Leader; tick++)
            {
                ring.TickAsync().GetAwaiter().GetResult();
            }
            List<RaftProposalResult> results = new List<RaftProposalResult>
            {
                ring.ProposeAsync(Encoding.UTF8.GetBytes("{\"name\":\"x\",\"value\":1}")).GetAwaiter().GetResult(),
                ring.ProposeAsync(Encoding.UTF8.GetBytes("bad-rule")).GetAwaiter().GetResult(),
                ring.ProposeAsync(Encoding.UTF8.GetBytes("deny-apply")).GetAwaiter().GetResult(),
                ring.ProposeAsync(Encoding.UTF8.GetBytes("deny-append")).GetAwaiter().GetResult(),
                ring.ProposeAsync(Array.Empty<byte>()).GetAwaiter().GetResult(),
            };
            return new OperationOutcome(results, state.Applied, log.LastIndex);
        })
        .TheTest
        .ShouldPass<OperationOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the operation is applied whole, once ({string.Join(" | ", outcome.Applied)})", outcome.Applied.SequenceEqual(new[] { "{\"name\":\"x\",\"value\":1}" }));
            because.ItsTrue($"it is one entry after the leader's no-op ({outcome.LastIndex})", outcome.LastIndex == 4);
            because.ItsTrue($"an operation the consumer's rules refuse is committed but not applied ({outcome.Results[1]})", outcome.Results[1] is RaftProposalResult.NotApplied);
            because.ItsTrue($"so is one admission refuses to apply ({outcome.Results[2]})", outcome.Results[2] is RaftProposalResult.NotApplied);
            because.ItsTrue($"one admission refuses to append is never appended ({outcome.Results[3]})", outcome.Results[3] is RaftProposalResult.Refused);
            because.ItsTrue($"an empty payload is refused ({outcome.Results[4]})", outcome.Results[4] is RaftProposalResult.Refused);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void StoreBeforeReplying()
    {
        When.A<RaftRulesShould>("holds the log's writes open and watches when the answers complete (the legacy node acknowledged before saving)", () => this, _ =>
        {
            HeldLog log = new HeldLog();
            RaftRing follower = Ring(A, log, new RecordingState(), B, C);
            Task<RaftVoteResponse> vote = follower.ReceiveVoteRequestAsync(new RaftVoteRequest(1, B, 0, 0));
            bool voteWaited = !vote.IsCompleted;
            log.Release();
            bool voteGranted = vote.GetAwaiter().GetResult().Granted;
            log.Hold();
            Task<RaftAppendResponse> append = follower.ReceiveAppendEntriesAsync(new RaftAppendRequest(1, B, 0, 0, new[] { Entry(1, 1, "x") }, 0));
            bool appendWaited = !append.IsCompleted;
            log.Release();
            RaftAppendResponse appended = append.GetAwaiter().GetResult();
            return new StoreOutcome(voteWaited, voteGranted, appendWaited, appended.Success, log.LastIndex);
        })
        .TheTest
        .ShouldPass<StoreOutcome>((because, outcome) =>
        {
            because.ItsTrue("the vote isn't answered until the vote is stored", outcome.VoteWaited);
            because.ItsTrue("then it is granted", outcome.VoteGranted);
            because.ItsTrue("the append isn't answered until the entry is stored", outcome.AppendWaited);
            because.ItsTrue("then it succeeds with the entry in the log", outcome.AppendSucceeded && outcome.LastIndex == 1);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void CommitEarlierTermsOnlyThroughTheCurrentOne()
    {
        When.A<RaftRulesShould>("advances a term-4 leader's commit over entries of terms 1, 2 and 4 (the paper's figure 8)", () => this, _ =>
        {
            RaftReplicationRules rules = new RaftReplicationRules();
            InMemoryRaftReplicationLog log = LogOf(1, 2);
            long oldOnly = rules.AdvanceCommit(1, new long[] { 2, 2, 2, 1, 1 }, 4, log);
            log.AppendAsync(new[] { Entry(3, 4) }).GetAwaiter().GetResult();
            long notYet = rules.AdvanceCommit(1, new long[] { 3, 3, 2, 1, 1 }, 4, log);
            long through = rules.AdvanceCommit(1, new long[] { 3, 3, 3, 1, 1 }, 4, log);
            return new CommitOutcome(oldOnly, notYet, through);
        })
        .TheTest
        .ShouldPass<CommitOutcome>((because, outcome) =>
        {
            because.ItsTrue($"a majority holding only an earlier term's entry doesn't commit it ({outcome.OldOnly})", outcome.OldOnly == 1);
            because.ItsTrue($"a current-term entry on a minority commits nothing, though an earlier one is on a majority ({outcome.NotYet})", outcome.NotYet == 1);
            because.ItsTrue($"once a majority holds the current-term entry, it and everything before it commit ({outcome.Through})", outcome.Through == 3);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void KeepTheLogAcrossReopeningAndDropATornRecord()
    {
        When.A<RaftRulesShould>("writes a durable log, truncates it, reopens it, then tears its last record", () => this, _ =>
        {
            string folder = Path.Combine(Path.GetTempPath(), "bam-raft-log-" + Guid.NewGuid().ToString("N"));
            try
            {
                using (RaftReplicationLog log = new RaftReplicationLog(folder))
                {
                    log.SaveElectionAsync(new RaftLeaderElection(3, new RaftVote(3, B))).GetAwaiter().GetResult();
                    log.AppendAsync(new[] { Entry(1, 1, "one"), Entry(2, 2, "two"), Entry(3, 3, "three") }).GetAwaiter().GetResult();
                    log.TruncateFromAsync(3).GetAwaiter().GetResult();
                }
                RaftLeaderElection election;
                long lastIndex;
                long lastTerm;
                string second;
                using (RaftReplicationLog reopened = new RaftReplicationLog(folder))
                {
                    election = reopened.Election;
                    lastIndex = reopened.LastIndex;
                    lastTerm = reopened.LastTerm;
                    second = Encoding.UTF8.GetString(reopened.EntryAt(2)!.Payload);
                }
                File.AppendAllText(Path.Combine(folder, "entries.log"), "torn");
                bool droppedTorn;
                bool refusedGap;
                bool refusedTermBack;
                using (RaftReplicationLog torn = new RaftReplicationLog(folder))
                {
                    droppedTorn = torn.DroppedTornRecord;
                    refusedGap = Throws(() => torn.AppendAsync(new[] { Entry(5, 3, "gap") }).GetAwaiter().GetResult());
                    refusedTermBack = Throws(() => torn.SaveElectionAsync(new RaftLeaderElection(2, null)).GetAwaiter().GetResult());
                    torn.AppendAsync(new[] { Entry(3, 3, "after") }).GetAwaiter().GetResult();
                }
                using RaftReplicationLog last = new RaftReplicationLog(folder);
                return new LogOutcome(election, lastIndex, lastTerm, second, droppedTorn, last.LastIndex, Encoding.UTF8.GetString(last.EntryAt(3)!.Payload), refusedGap, refusedTermBack);
            }
            finally
            {
                Directory.Delete(folder, true);
            }
        })
        .TheTest
        .ShouldPass<LogOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the term and vote come back ({outcome.Election})", outcome.Election == new RaftLeaderElection(3, new RaftVote(3, B)));
            because.ItsTrue($"the truncated log comes back with two entries ({outcome.LastIndex}, term {outcome.LastTerm}, {outcome.Second})", outcome.LastIndex == 2 && outcome.LastTerm == 2 && outcome.Second == "two");
            because.ItsTrue("a torn record at the end is found and dropped", outcome.DroppedTorn);
            because.ItsTrue($"appending afterwards works and survives reopening ({outcome.FinalIndex}, {outcome.Third})", outcome.FinalIndex == 3 && outcome.Third == "after");
            because.ItsTrue("an entry that leaves a gap is refused", outcome.RefusedGap);
            because.ItsTrue("a term that goes back is refused", outcome.RefusedTermBack);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private static RaftRing Ring(RaftNodeIdentifier local, IRaftReplicationLog log, RecordingState state, params RaftNodeIdentifier[] others)
        => new RaftRing(local, others.Select(other => new RaftNode(other, new UnreachableClient())), log, new ScriptedAdmission(), state, new RaftConfig(), TimeProvider.System, new Random(7));

    private static InMemoryRaftReplicationLog LogOf(params long[] terms)
    {
        InMemoryRaftReplicationLog log = new InMemoryRaftReplicationLog();
        log.AppendAsync(terms.Select((term, position) => Entry(position + 1, term)).ToList()).GetAwaiter().GetResult();
        return log;
    }

    private static RaftLogEntry Entry(long index, long term, string payload = "p") => new RaftLogEntry(index, term, DateTimeOffset.UnixEpoch, Encoding.UTF8.GetBytes(payload));

    private static RaftAppendRequest Append(long term, long previousIndex, long previousTerm, params RaftLogEntry[] entries) => new RaftAppendRequest(term, B, previousIndex, previousTerm, entries, 0);

    private static bool Throws(Action action)
    {
        try
        {
            action();
            return false;
        }
        catch (InvalidOperationException)
        {
            return true;
        }
    }

    private sealed class UnreachableClient : IRaftProtocolClient
    {
        public Task<RaftVoteResponse> RequestVoteAsync(RaftVoteRequest request, CancellationToken cancellationToken = default) => Task.FromException<RaftVoteResponse>(new IOException("unreachable"));

        public Task<RaftAppendResponse> AppendEntriesAsync(RaftAppendRequest request, CancellationToken cancellationToken = default) => Task.FromException<RaftAppendResponse>(new IOException("unreachable"));
    }

    /// <summary>A log whose writes don't complete until the test releases them.</summary>
    private sealed class HeldLog : IRaftReplicationLog
    {
        private readonly InMemoryRaftReplicationLog _inner = new InMemoryRaftReplicationLog();
        private TaskCompletionSource _gate = new TaskCompletionSource();

        public RaftLeaderElection Election => _inner.Election;

        public long LastIndex => _inner.LastIndex;

        public long LastTerm => _inner.LastTerm;

        public void Release() => _gate.TrySetResult();

        public void Hold() => _gate = new TaskCompletionSource();

        public RaftLogEntry? EntryAt(long index) => _inner.EntryAt(index);

        public long TermAt(long index) => _inner.TermAt(index);

        public IReadOnlyList<RaftLogEntry> EntriesFrom(long index, int maximum) => _inner.EntriesFrom(index, maximum);

        public async Task SaveElectionAsync(RaftLeaderElection election, CancellationToken cancellationToken = default)
        {
            await _gate.Task.ConfigureAwait(false);
            await _inner.SaveElectionAsync(election, cancellationToken).ConfigureAwait(false);
        }

        public async Task AppendAsync(IReadOnlyList<RaftLogEntry> entries, CancellationToken cancellationToken = default)
        {
            await _gate.Task.ConfigureAwait(false);
            await _inner.AppendAsync(entries, cancellationToken).ConfigureAwait(false);
        }

        public async Task TruncateFromAsync(long index, CancellationToken cancellationToken = default)
        {
            await _gate.Task.ConfigureAwait(false);
            await _inner.TruncateFromAsync(index, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed record ConstructOutcome(RaftNodeIdentifier LocalNode, int RingSize, RaftNodeState State);

    private sealed record AppendOutcome(RaftAppendPlan WrongTerm, RaftAppendPlan Missing, RaftAppendPlan Matching, RaftAppendPlan Conflict, RaftAppendPlan Repeat);

    private sealed record VoteOutcome(List<bool> Granted, RaftVoteDecision First, RaftVoteDecision Second, RaftVoteDecision Again, RaftVoteDecision Stale);

    private sealed record MajorityOutcome(List<bool> Results);

    private sealed record HeartbeatOutcome(RaftAppendResponse Heartbeat, RaftNodeIdentifier? Leader, long Term, RaftProposalResult Proposal);

    private sealed record OperationOutcome(List<RaftProposalResult> Results, List<string> Applied, long LastIndex);

    private sealed record StoreOutcome(bool VoteWaited, bool VoteGranted, bool AppendWaited, bool AppendSucceeded, long LastIndex);

    private sealed record CommitOutcome(long OldOnly, long NotYet, long Through);

    private sealed record LogOutcome(RaftLeaderElection Election, long LastIndex, long LastTerm, string Second, bool DroppedTorn, long FinalIndex, string Third, bool RefusedGap, bool RefusedTermBack);
}
