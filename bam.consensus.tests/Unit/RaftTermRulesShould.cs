using Bam.Test;
using static Bam.Consensus.Tests.Unit.RaftTestData;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// Directed tests for three rules the scenario tests can't reach: a follower commits only what matches its leader, and
/// votes and append answers count only in the term they were asked in. Each test fails if its rule is removed.
/// </summary>
[UnitTestMenu("RaftTermRulesShould", Selector = "rtr")]
public class RaftTermRulesShould : UnitTestMenuContainer
{
    [UnitTest]
    public void CommitOnAFollowerOnlyWhatMatchesItsLeader()
    {
        When.A<RaftTermRulesShould>("gives a follower holding a stale tail a heartbeat that matches only its first entry and commits 3", () => this, _ =>
        {
            InMemoryRaftReplicationLog log = new InMemoryRaftReplicationLog();
            log.AppendAsync(new[] { Entry(1, 1, "shared"), Entry(2, 1, "stale-2"), Entry(3, 1, "stale-3") }).GetAwaiter().GetResult();
            RecordingState state = new RecordingState();
            RaftRing follower = new RaftRing(A, new[] { new RaftNode(B, new ScriptedClient()), new RaftNode(C, new ScriptedClient()) }, log, new ScriptedAdmission(), state, new RaftConfig(), TimeProvider.System, new Random(7));
            RaftAppendResponse response = follower.ReceiveAppendEntriesAsync(new RaftAppendRequest(2, B, 1, 1, Array.Empty<RaftLogEntry>(), 3)).GetAwaiter().GetResult();
            follower.WhenAppliedAsync().GetAwaiter().GetResult();
            return new FollowerCommitOutcome(response.Success, follower.CommitIndex, state.Applied);
        })
        .TheTest
        .ShouldPass<FollowerCommitOutcome>((because, outcome) =>
        {
            because.ItsTrue("the heartbeat matches at entry 1", outcome.Success);
            because.ItsTrue($"the follower commits only entry 1, the part known to match ({outcome.CommitIndex})", outcome.CommitIndex == 1);
            because.ItsTrue($"its stale entries are never applied ({string.Join(",", outcome.Applied)})", outcome.Applied.SequenceEqual(new[] { "shared" }));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void CountAVoteOnlyInTheTermItWasAskedFor()
    {
        When.A<RaftTermRulesShould>("lets a candidate time out into term 2, then delivers b's grant for term 1", () => this, _ =>
        {
            ScriptedClient b = new ScriptedClient();
            ScriptedClient c = new ScriptedClient();
            RaftRing candidate = ScriptedRing(b, c, new InMemoryRaftReplicationLog(), new RecordingState());
            TickUntil(candidate, () => b.Votes.Count == 1);
            TickUntil(candidate, () => b.Votes.Count == 2);
            b.Votes[0].Answer.SetResult(new RaftVoteResponse(1, true));
            RaftNodeState afterStale = candidate.NodeState;
            b.Votes[1].Answer.SetResult(new RaftVoteResponse(2, true));
            return new StaleVoteOutcome(b.Votes[0].Request.Term, b.Votes[1].Request.Term, afterStale, candidate.NodeState, candidate.CurrentTerm);
        })
        .TheTest
        .ShouldPass<StaleVoteOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the votes were asked for in terms 1 and 2 ({outcome.FirstTerm}, {outcome.SecondTerm})", outcome.FirstTerm == 1 && outcome.SecondTerm == 2);
            because.ItsTrue($"a grant for term 1 doesn't make it leader in term 2 ({outcome.AfterStale})", outcome.AfterStale == RaftNodeState.Candidate);
            because.ItsTrue($"a grant for term 2 does ({outcome.AfterCurrent}, term {outcome.Term})", outcome.AfterCurrent == RaftNodeState.Leader && outcome.Term == 2);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void CountAnAppendAnswerOnlyInTheTermItWasSentIn()
    {
        When.A<RaftTermRulesShould>("delivers b's term-1 success for entries 2 to 5 after a's log changed and a leads term 3", () => this, _ =>
        {
            ScriptedClient b = new ScriptedClient();
            ScriptedClient c = new ScriptedClient();
            RaftRing ring = ScriptedRing(b, c, new InMemoryRaftReplicationLog(), new RecordingState());

            // Term 1: a leads, stores entries 1 to 5, and sends entries 2 to 5 to b, which hasn't answered yet.
            TickUntil(ring, () => b.Votes.Count == 1);
            b.Votes[0].Answer.SetResult(new RaftVoteResponse(1, true));
            List<Task<RaftProposalResult>> proposals = Enumerable.Range(2, 4).Select(number => ring.ProposeAsync(Bytes($"t1-{number}"))).ToList();
            Settle(ring);
            b.Appends[0].Answer.SetResult(new RaftAppendResponse(1, true, 1));
            PendingAppend stale = b.Appends[1];
            Settle(ring);

            // Term 2: c leads and replaces a's entries 2 to 5 with two of its own.
            ring.ReceiveAppendEntriesAsync(new RaftAppendRequest(2, C, 1, 1, new[] { Entry(2, 2, "c-2"), Entry(3, 2, "c-3") }, 1)).GetAwaiter().GetResult();

            // Term 3: a leads again, with its no-op at entry 4.
            TickUntil(ring, () => b.Votes.Count == 2);
            Settle(ring);
            b.Votes[1].Answer.SetResult(new RaftVoteResponse(3, true));
            WaitFor(() => ring.NodeState == RaftNodeState.Leader);
            Settle(ring);
            long commitBefore = ring.CommitIndex;
            stale.Answer.SetResult(new RaftAppendResponse(1, true, 5));
            Settle(ring);
            // Proposers resume on the thread pool, so give the lost ones a moment to finish.
            Task.WaitAll(proposals.Cast<Task>().ToArray(), TimeSpan.FromSeconds(3));
            return new StaleAppendOutcome(stale.Request.Term, stale.Request.Entries.Count, ring.NodeState, ring.CurrentTerm, ring.Log.LastIndex, commitBefore, ring.CommitIndex,
                proposals.All(proposal => proposal.IsCompleted && proposal.Result is RaftProposalResult.Lost));
        })
        .TheTest
        .ShouldPass<StaleAppendOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the stale append was term 1's, for four entries ({outcome.StaleTerm}, {outcome.StaleEntries})", outcome.StaleTerm == 1 && outcome.StaleEntries == 4);
            because.ItsTrue($"a leads term 3 with its no-op at entry 4 ({outcome.State}, term {outcome.Term}, last {outcome.LastIndex})", outcome.State == RaftNodeState.Leader && outcome.Term == 3 && outcome.LastIndex == 4);
            because.ItsTrue("term 1's proposals were reported lost when c replaced them", outcome.ProposalsLost);
            because.ItsTrue($"the term-1 answer commits nothing: b never stored term 3's entry 4 ({outcome.CommitBefore} → {outcome.CommitAfter})", outcome.CommitBefore == 1 && outcome.CommitAfter == 1);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void WaitForTheHeartbeatWhenARefusalCantMoveNext()
    {
        When.A<RaftTermRulesShould>("has b refuse the leader's first append at entry 0, which can't move next any lower", () => this, _ =>
        {
            ScriptedClient b = new ScriptedClient();
            ScriptedClient c = new ScriptedClient();
            RaftRing ring = ScriptedRing(b, c, new InMemoryRaftReplicationLog(), new RecordingState());
            TickUntil(ring, () => b.Votes.Count == 1);
            b.Votes[0].Answer.SetResult(new RaftVoteResponse(1, true));
            long firstPrevious = b.Appends[0].Request.PrevLogIndex;
            b.Appends[0].Answer.SetResult(new RaftAppendResponse(1, false, 0));
            int afterRefusal = b.Appends.Count;
            TickUntil(ring, () => b.Appends.Count > afterRefusal, 10);
            return new RefusalOutcome(firstPrevious, afterRefusal, b.Appends.Count, b.Appends[^1].Request.PrevLogIndex);
        })
        .TheTest
        .ShouldPass<RefusalOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the first append was from entry 0 ({outcome.FirstPrevious})", outcome.FirstPrevious == 0);
            because.ItsTrue($"the refusal sends nothing at once ({outcome.AfterRefusal} sent)", outcome.AfterRefusal == 1);
            because.ItsTrue($"the next heartbeat tries again ({outcome.AfterHeartbeat} sent, from entry {outcome.RetryPrevious})", outcome.AfterHeartbeat == 2 && outcome.RetryPrevious == 0);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private sealed record RefusalOutcome(long FirstPrevious, int AfterRefusal, int AfterHeartbeat, long RetryPrevious);

    [UnitTest]
    public void KeepTheElectionTimerWhenAHigherTermVoteIsRefused()
    {
        When.A<RaftTermRulesShould>("asks a follower one tick from its timeout for a vote in a higher term, refused for a stale log and granted for an up-to-date one", () => this, _ =>
        {
            RaftNodeState afterRefused = OneTickAfterVote(new RaftVoteRequest(2, B, 0, 0), out bool refusedGranted);
            RaftNodeState afterGranted = OneTickAfterVote(new RaftVoteRequest(2, B, 1, 1), out bool grantedGranted);
            return new TimerOutcome(refusedGranted, afterRefused, grantedGranted, afterGranted);
        })
        .TheTest
        .ShouldPass<TimerOutcome>((because, outcome) =>
        {
            because.ItsTrue($"a refused vote leaves the timer running, so the next tick starts an election ({outcome.AfterRefused})", !outcome.RefusedGranted && outcome.AfterRefused == RaftNodeState.Candidate);
            because.ItsTrue($"a granted vote restarts the timer ({outcome.AfterGranted})", outcome.GrantedGranted && outcome.AfterGranted == RaftNodeState.Follower);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private static RaftNodeState OneTickAfterVote(RaftVoteRequest request, out bool granted)
    {
        InMemoryRaftReplicationLog log = new InMemoryRaftReplicationLog();
        log.SaveElectionAsync(new RaftLeaderElection(1, null)).GetAwaiter().GetResult();
        log.AppendAsync(new[] { Entry(1, 1, "mine") }).GetAwaiter().GetResult();
        RaftConfig config = new RaftConfig { ElectionTicksMinimum = 10, ElectionTicksMaximum = 10 };
        RaftRing ring = new RaftRing(A, new[] { new RaftNode(B, new ScriptedClient()), new RaftNode(C, new ScriptedClient()) }, log, new ScriptedAdmission(), new RecordingState(), config, TimeProvider.System, new Random(7));
        for (int tick = 0; tick < 9; tick++)
        {
            ring.TickAsync().GetAwaiter().GetResult();
        }
        granted = ring.ReceiveVoteRequestAsync(request).GetAwaiter().GetResult().Granted;
        ring.TickAsync().GetAwaiter().GetResult();
        return ring.NodeState;
    }

    private sealed record TimerOutcome(bool RefusedGranted, RaftNodeState AfterRefused, bool GrantedGranted, RaftNodeState AfterGranted);

    private sealed record FollowerCommitOutcome(bool Success, long CommitIndex, List<string> Applied);

    private sealed record StaleVoteOutcome(long FirstTerm, long SecondTerm, RaftNodeState AfterStale, RaftNodeState AfterCurrent, long Term);

    private sealed record StaleAppendOutcome(long StaleTerm, int StaleEntries, RaftNodeState State, long Term, long LastIndex, long CommitBefore, long CommitAfter, bool ProposalsLost);
}
