using Bam.Test;
using static Bam.Consensus.Tests.Unit.RaftTestData;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// Admission, consumer and proposer code never runs while the ring holds its lock, and what that code throws is
/// reported and retried rather than lost.
/// </summary>
[UnitTestMenu("RaftRingLockShould", Selector = "rlk")]
public class RaftRingLockShould : UnitTestMenuContainer
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(3);

    [UnitTest]
    public void KeepAnsweringWhileAnApplyCheckWaits()
    {
        When.A<RaftRingLockShould>("holds the apply check of a committed entry, asks the leader for a vote, then releases the check", () => this, _ =>
        {
            WaitingAdmission admission = new WaitingAdmission();
            RecordingState state = new RecordingState();
            RaftRing ring = LoneRing(admission, state);
            TickUntil(ring, () => ring.NodeState == RaftNodeState.Leader);
            Settle(ring);
            Task<RaftProposalResult> proposal = ring.ProposeAsync(Bytes("wait-1"));
            bool proposalWaited = admission.WaitUntilStarted(Patience) && !proposal.IsCompleted;
            Task<RaftVoteResponse> vote = ring.ReceiveVoteRequestAsync(new RaftVoteRequest(ring.CurrentTerm + 1, B, 99, 99));
            bool answered = vote.Wait(Patience);
            admission.Release();
            bool completed = proposal.Wait(Patience);
            return new WaitOutcome(proposalWaited, answered, answered && vote.Result.Granted, ring.NodeState, completed ? proposal.Result : null, state.Applied);
        })
        .TheTest
        .ShouldPass<WaitOutcome>((because, outcome) =>
        {
            because.ItsTrue("the proposal waits for its apply check", outcome.ProposalWaited);
            because.ItsTrue("a vote request is answered while the check waits", outcome.VoteAnswered);
            because.ItsTrue($"granting it, the node steps down ({outcome.State})", outcome.VoteGranted && outcome.State == RaftNodeState.Follower);
            because.ItsTrue($"the committed entry is still applied once the check answers ({outcome.Result})", outcome.Result is RaftProposalResult.Applied && outcome.Applied.SequenceEqual(new[] { "wait-1" }));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void CancelAWaitingApplyCheckWhenStopped()
    {
        When.A<RaftRingLockShould>("stops a leader whose apply check is waiting", () => this, _ =>
        {
            WaitingAdmission admission = new WaitingAdmission();
            RaftRing ring = LoneRing(admission, new RecordingState());
            TickUntil(ring, () => ring.NodeState == RaftNodeState.Leader);
            Task<RaftProposalResult> proposal = ring.ProposeAsync(Bytes("wait-forever"));
            bool started = admission.WaitUntilStarted(Patience);
            bool stopped = ring.DisposeAsync().AsTask().Wait(Patience);
            bool completed = proposal.Wait(Patience);
            return new StopOutcome(started && stopped, admission.Cancelled, completed ? proposal.Result : null);
        })
        .TheTest
        .ShouldPass<StopOutcome>((because, outcome) =>
        {
            because.ItsTrue("the check started, and stopping doesn't wait for it", outcome.Stopped);
            because.ItsTrue("the check is cancelled", outcome.Cancelled);
            because.ItsTrue($"the proposal is reported lost ({outcome.Result})", outcome.Result is RaftProposalResult.Lost);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void ResumeAProposerOutsideTheLock()
    {
        When.A<RaftRingLockShould>("has a proposer call the ring synchronously as soon as a follower's answer commits its proposal", () => this, _ =>
        {
            ScriptedClient b = new ScriptedClient();
            ScriptedClient c = new ScriptedClient();
            RaftRing ring = ScriptedRing(b, c, new InMemoryRaftReplicationLog(), new RecordingState());
            TickUntil(ring, () => b.Votes.Count == 1);
            b.Votes[0].Answer.SetResult(new RaftVoteResponse(1, true));
            Task<bool> proposer = ProposeThenCallAsync(ring);
            Settle(ring);
            b.Appends[0].Answer.SetResult(new RaftAppendResponse(1, true, 1));
            Settle(ring);
            b.Appends[1].Answer.SetResult(new RaftAppendResponse(1, true, 2));
            bool finished = proposer.Wait(Patience + Patience);
            return finished && proposer.Result;
        })
        .TheTest
        .ShouldPass<bool>((because, callReturned) =>
        {
            because.ItsTrue("the proposer's synchronous call returns instead of deadlocking on the ring's lock", callReturned);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void ReportAFailingApplyAndRetryItOnTheNextTick()
    {
        When.A<RaftRingLockShould>("applies an entry whose consumer throws once, then ticks and proposes again", () => this, _ =>
        {
            FlakyState state = new FlakyState();
            RaftRing ring = LoneRing(new ScriptedAdmission(), state);
            List<RaftFaultEventArgs> faults = new List<RaftFaultEventArgs>();
            ring.Faulted += (sender, fault) => faults.Add(fault);
            TickUntil(ring, () => ring.NodeState == RaftNodeState.Leader);
            ring.WhenAppliedAsync().GetAwaiter().GetResult();
            Task<RaftProposalResult> flaky = ring.ProposeAsync(Bytes("flaky"));
            ring.WhenAppliedAsync().GetAwaiter().GetResult();
            bool waitedAfterFault = !flaky.IsCompleted;
            long appliedAfterFault = ring.LastApplied;
            ring.TickAsync().GetAwaiter().GetResult();
            bool retried = flaky.Wait(Patience);
            RaftProposalResult next = ring.ProposeAsync(Bytes("next")).GetAwaiter().GetResult();
            return new FaultOutcome(faults, waitedAfterFault, appliedAfterFault, retried ? flaky.Result : null, next, state.Applied);
        })
        .TheTest
        .ShouldPass<FaultOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the throw is reported once, as an apply fault on entry 2 ({outcome.Faults.Count})",
                outcome.Faults.Count == 1 && outcome.Faults[0].Stage == RaftFaultStage.Apply && outcome.Faults[0].Index == 2);
            because.ItsTrue($"the proposal keeps waiting and nothing past the no-op is applied ({outcome.AppliedAfterFault})", outcome.WaitedAfterFault && outcome.AppliedAfterFault == 1);
            because.ItsTrue($"the next tick retries the entry and the proposal completes ({outcome.Flaky})", outcome.Flaky is RaftProposalResult.Applied);
            because.ItsTrue($"later proposals carry on in order ({string.Join(",", outcome.Applied)})", outcome.Next is RaftProposalResult.Applied && outcome.Applied.SequenceEqual(new[] { "flaky", "next" }));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void AnswerAnAppendWhileApplyBlocks()
    {
        When.A<RaftRingLockShould>("sends a follower a committed entry whose Apply blocks its thread", () => this, _ =>
        {
            BlockingState state = new BlockingState();
            RaftRing follower = new RaftRing(A, new[] { new RaftNode(B, new ScriptedClient()), new RaftNode(C, new ScriptedClient()) }, new InMemoryRaftReplicationLog(), new ScriptedAdmission(), state, new RaftConfig(), TimeProvider.System, new Random(7));
            Task<RaftAppendResponse> append = Task.Run(() => follower.ReceiveAppendEntriesAsync(new RaftAppendRequest(1, B, 0, 0, new[] { Entry(1, 1, "slow") }, 1)));
            bool entered = state.WaitUntilEntered(Patience);
            bool answered = append.Wait(Patience);
            bool finishedBeforeAnswer = state.Finished;
            state.Release();
            follower.WhenAppliedAsync().Wait(Patience);
            return new BlockedApplyOutcome(entered, answered, answered && append.Result.Success, finishedBeforeAnswer, state.Applied);
        })
        .TheTest
        .ShouldPass<BlockedApplyOutcome>((because, outcome) =>
        {
            because.ItsTrue("Apply started", outcome.Entered);
            because.ItsTrue("the leader gets its answer while Apply is still blocked", outcome.Answered && outcome.Succeeded && !outcome.FinishedBeforeAnswer);
            because.ItsTrue($"the entry is applied once Apply returns ({string.Join(",", outcome.Applied)})", outcome.Applied.SequenceEqual(new[] { "slow" }));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void WaitForARunningApplyWhenStopped()
    {
        When.A<RaftRingLockShould>("stops a node while Apply is running", () => this, _ =>
        {
            BlockingState state = new BlockingState();
            RaftRing ring = LoneRing(new ScriptedAdmission(), state);
            TickUntil(ring, () => ring.NodeState == RaftNodeState.Leader);
            Task<RaftProposalResult> proposal = ring.ProposeAsync(Bytes("slow"));
            bool entered = state.WaitUntilEntered(Patience);
            Task stopping = ring.DisposeAsync().AsTask();
            bool stoppedEarly = stopping.Wait(TimeSpan.FromMilliseconds(300));
            state.Release();
            bool stopped = stopping.Wait(Patience);
            return new StopWaitOutcome(entered, stoppedEarly, stopped, state.Finished);
        })
        .TheTest
        .ShouldPass<StopWaitOutcome>((because, outcome) =>
        {
            because.ItsTrue("Apply started", outcome.Entered);
            because.ItsFalse("stopping doesn't finish while Apply runs", outcome.StoppedEarly);
            because.ItsTrue("it finishes once Apply returns, with Apply complete", outcome.Stopped && outcome.ApplyFinished);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void AppendNothingWhenLeadershipIsLostDuringTheAppendCheck()
    {
        When.A<RaftRingLockShould>("grants a vote to another node while the leader's append check waits, then lets the check pass", () => this, _ =>
        {
            HeldAppendAdmission admission = new HeldAppendAdmission();
            RaftRing ring = LoneRing(admission, new RecordingState());
            TickUntil(ring, () => ring.NodeState == RaftNodeState.Leader);
            long lastBefore = ring.Log.LastIndex;
            Task<RaftProposalResult> proposal = ring.ProposeAsync(Bytes("late"));
            RaftVoteResponse vote = ring.ReceiveVoteRequestAsync(new RaftVoteRequest(ring.CurrentTerm + 1, B, 99, 99)).GetAwaiter().GetResult();
            admission.Release();
            bool completed = proposal.Wait(Patience);
            return new RecheckOutcome(vote.Granted, completed ? proposal.Result : null, lastBefore, ring.Log.LastIndex);
        })
        .TheTest
        .ShouldPass<RecheckOutcome>((because, outcome) =>
        {
            because.ItsTrue("the node granted the vote and stepped down during the check", outcome.Granted);
            because.ItsTrue($"the proposal is sent elsewhere ({outcome.Result})", outcome.Result is RaftProposalResult.NotLeader);
            because.ItsTrue($"nothing was appended to the former leader's log ({outcome.LastBefore} → {outcome.LastAfter})", outcome.LastAfter == outcome.LastBefore);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void ResumeALostProposerOutsideTheLock()
    {
        When.A<RaftRingLockShould>("has a proposer call the ring synchronously as soon as its proposal is lost to a new leader", () => this, _ =>
        {
            ScriptedClient b = new ScriptedClient();
            ScriptedClient c = new ScriptedClient();
            RaftRing ring = ScriptedRing(b, c, new InMemoryRaftReplicationLog(), new RecordingState());
            TickUntil(ring, () => b.Votes.Count == 1);
            b.Votes[0].Answer.SetResult(new RaftVoteResponse(1, true));
            Task<LostCallOutcome> proposer = ProposeLoseThenCallAsync(ring);
            ring.ReceiveAppendEntriesAsync(new RaftAppendRequest(2, C, 0, 0, Array.Empty<RaftLogEntry>(), 0)).Wait(Patience + Patience);
            bool finished = proposer.Wait(Patience + Patience);
            return finished ? proposer.Result : new LostCallOutcome(null, false);
        })
        .TheTest
        .ShouldPass<LostCallOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the proposal is lost ({outcome.Result})", outcome.Result is RaftProposalResult.Lost);
            because.ItsTrue("the proposer's synchronous call returns instead of deadlocking on the ring's lock", outcome.CallReturned);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void StepDownWhenItsNoOpCantBeStored()
    {
        When.A<RaftRingLockShould>("fails the new leader's no-op once, then keeps ticking", () => this, _ =>
        {
            FailingLog log = new FailingLog { FailNextAppend = true };
            RaftRing ring = new RaftRing(A, Array.Empty<RaftNode>(), log, new ScriptedAdmission(), new RecordingState(), new RaftConfig(), TimeProvider.System, new Random(7));
            bool failed = false;
            RaftNodeState afterFailure = RaftNodeState.Follower;
            for (int tick = 0; tick < 100 && !failed; tick++)
            {
                try
                {
                    ring.TickAsync().GetAwaiter().GetResult();
                }
                catch (IOException)
                {
                    failed = true;
                    afterFailure = ring.NodeState;
                }
            }
            long termAfterFailure = ring.CurrentTerm;
            TickUntil(ring, () => ring.NodeState == RaftNodeState.Leader);
            ring.WhenAppliedAsync().GetAwaiter().GetResult();
            return new NoOpOutcome(failed, afterFailure, termAfterFailure, ring.CurrentTerm, ring.Log.LastIndex, ring.CommitIndex);
        })
        .TheTest
        .ShouldPass<NoOpOutcome>((because, outcome) =>
        {
            because.ItsTrue("storing the no-op failed", outcome.Failed);
            because.ItsTrue($"the node didn't stay leader without its no-op ({outcome.AfterFailure})", outcome.AfterFailure == RaftNodeState.Follower);
            because.ItsTrue($"a later election makes it leader in a new term with its no-op committed (term {outcome.TermAfterFailure} → {outcome.FinalTerm}, last {outcome.LastIndex}, commit {outcome.CommitIndex})",
                outcome.FinalTerm > outcome.TermAfterFailure && outcome.LastIndex == 1 && outcome.CommitIndex == 1);
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private static async Task<LostCallOutcome> ProposeLoseThenCallAsync(RaftRing ring)
    {
        RaftProposalResult result = await ring.ProposeAsync(Bytes("lost")).ConfigureAwait(false);
        return new LostCallOutcome(result, ring.ReceiveVoteRequestAsync(new RaftVoteRequest(0, B, 0, 0)).Wait(Patience));
    }

    private static async Task<bool> ProposeThenCallAsync(RaftRing ring)
    {
        await ring.ProposeAsync(Bytes("then-call")).ConfigureAwait(false);
        return ring.ReceiveVoteRequestAsync(new RaftVoteRequest(0, B, 0, 0)).Wait(Patience);
    }

    private sealed record BlockedApplyOutcome(bool Entered, bool Answered, bool Succeeded, bool FinishedBeforeAnswer, List<string> Applied);

    private sealed record StopWaitOutcome(bool Entered, bool StoppedEarly, bool Stopped, bool ApplyFinished);

    private sealed record RecheckOutcome(bool Granted, RaftProposalResult? Result, long LastBefore, long LastAfter);

    private sealed record LostCallOutcome(RaftProposalResult? Result, bool CallReturned);

    private sealed record NoOpOutcome(bool Failed, RaftNodeState AfterFailure, long TermAfterFailure, long FinalTerm, long LastIndex, long CommitIndex);

    private sealed record WaitOutcome(bool ProposalWaited, bool VoteAnswered, bool VoteGranted, RaftNodeState State, RaftProposalResult? Result, List<string> Applied);

    private sealed record StopOutcome(bool Stopped, bool Cancelled, RaftProposalResult? Result);

    private sealed record FaultOutcome(List<RaftFaultEventArgs> Faults, bool WaitedAfterFault, long AppliedAfterFault, RaftProposalResult? Flaky, RaftProposalResult Next, List<string> Applied);
}
