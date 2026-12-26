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
            Task<RaftProposalResult> proposal = ring.ProposeAsync(Bytes("wait-1"));
            bool proposalWaited = !proposal.IsCompleted;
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
            bool stopped = ring.DisposeAsync().AsTask().Wait(Patience);
            bool completed = proposal.Wait(Patience);
            return new StopOutcome(stopped, admission.Cancelled, completed ? proposal.Result : null);
        })
        .TheTest
        .ShouldPass<StopOutcome>((because, outcome) =>
        {
            because.ItsTrue("stopping doesn't wait for the check", outcome.Stopped);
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
            b.Appends[0].Answer.SetResult(new RaftAppendResponse(1, true, 1));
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
            Task<RaftProposalResult> flaky = ring.ProposeAsync(Bytes("flaky"));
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

    private static async Task<bool> ProposeThenCallAsync(RaftRing ring)
    {
        await ring.ProposeAsync(Bytes("then-call")).ConfigureAwait(false);
        return ring.ReceiveVoteRequestAsync(new RaftVoteRequest(0, B, 0, 0)).Wait(Patience);
    }

    private sealed record WaitOutcome(bool ProposalWaited, bool VoteAnswered, bool VoteGranted, RaftNodeState State, RaftProposalResult? Result, List<string> Applied);

    private sealed record StopOutcome(bool Stopped, bool Cancelled, RaftProposalResult? Result);

    private sealed record FaultOutcome(List<RaftFaultEventArgs> Faults, bool WaitedAfterFault, long AppliedAfterFault, RaftProposalResult? Flaky, RaftProposalResult Next, List<string> Applied);
}
