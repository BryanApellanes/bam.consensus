using Bam.Test;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// The ported ring on a simulated clock and network (bamtk#523), for rings of 2, 3, 4 and 5 nodes. Every run checks,
/// after each step, that there is at most one leader per term and that no committed entry is lost or changed.
/// </summary>
[UnitTestMenu("RaftRingShould", Selector = "rrs")]
public class RaftRingShould : UnitTestMenuContainer
{
    private static readonly int[] Sizes = { 2, 3, 4, 5 };

    [UnitTest]
    public void ElectOneLeaderAndApplyEveryProposalOnEveryNode()
    {
        When.A<RaftRingShould>("elects a leader and replicates five proposals, for each ring size", () => this, _ =>
        {
            List<SizeOutcome> outcomes = new List<SizeOutcome>();
            foreach (int size in Sizes)
            {
                using SimulatedCluster cluster = new SimulatedCluster(size, 100 + size);
                cluster.ElectLeader();
                List<RaftProposalResult> results = Enumerable.Range(1, 5).Select(number => cluster.Propose($"fact-{number}")).ToList();
                cluster.Run(60);
                outcomes.Add(new SizeOutcome(size, cluster.Violations, results.All(result => result is RaftProposalResult.Applied),
                    cluster.Nodes.All(node => cluster.Applied(node).SequenceEqual(Enumerable.Range(1, 5).Select(number => $"fact-{number}")))));
            }
            return new RingOutcome(outcomes);
        })
        .TheTest
        .ShouldPass<RingOutcome>((because, outcome) =>
        {
            foreach (SizeOutcome size in outcome.Sizes)
            {
                because.ItsTrue($"{size.Size} nodes: safety holds ({string.Join("; ", size.Violations)})", size.Violations.Count == 0);
                because.ItsTrue($"{size.Size} nodes: every proposal is applied on the leader", size.Proposed);
                because.ItsTrue($"{size.Size} nodes: every node applied the same five entries in order", size.Converged);
            }
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void SurviveALeaderCrashWhenAMajorityRemains()
    {
        When.A<RaftRingShould>("crashes the leader after three proposals, for each ring size", () => this, _ =>
        {
            List<SizeOutcome> outcomes = new List<SizeOutcome>();
            foreach (int size in Sizes)
            {
                using SimulatedCluster cluster = new SimulatedCluster(size, 200 + size);
                RaftRing first = cluster.ElectLeader();
                List<RaftProposalResult> before = Enumerable.Range(1, 3).Select(number => cluster.Propose($"before-{number}")).ToList();
                // Let heartbeats carry the last commit to the followers; with two nodes nothing commits after the crash.
                cluster.Run(10);
                RaftNodeIdentifier crashed = first.LocalNode;
                cluster.Crash(crashed);
                bool canProgress = RaftElectionRules.HasMajority(size - 1, size);
                bool newLeader = cluster.RunUntil(() => cluster.Leader != null, 1500);
                List<RaftProposalResult> after = canProgress ? Enumerable.Range(1, 3).Select(number => cluster.Propose($"after-{number}")).ToList() : new List<RaftProposalResult>();
                cluster.Run(60);
                List<string> expected = Enumerable.Range(1, 3).Select(number => $"before-{number}").Concat(canProgress ? Enumerable.Range(1, 3).Select(number => $"after-{number}") : Enumerable.Empty<string>()).ToList();
                bool converged = cluster.Nodes.Where(cluster.IsLive).All(node => cluster.Applied(node).SequenceEqual(expected));
                outcomes.Add(new SizeOutcome(size, cluster.Violations, before.All(result => result is RaftProposalResult.Applied) && after.All(result => result is RaftProposalResult.Applied),
                    converged && newLeader == canProgress));
            }
            return new RingOutcome(outcomes);
        })
        .TheTest
        .ShouldPass<RingOutcome>((because, outcome) =>
        {
            foreach (SizeOutcome size in outcome.Sizes)
            {
                because.ItsTrue($"{size.Size} nodes: safety holds ({string.Join("; ", size.Violations)})", size.Violations.Count == 0);
                because.ItsTrue($"{size.Size} nodes: proposals before and after the crash are applied", size.Proposed);
                because.ItsTrue($"{size.Size} nodes: a new leader exists exactly when a majority survives, and survivors kept every committed entry", size.Converged);
            }
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void CommitOnlyOnTheMajoritySideOfASplit()
    {
        When.A<RaftRingShould>("splits the old leader from the majority, proposes on both sides, then heals, for each ring size", () => this, _ =>
        {
            List<SplitOutcome> outcomes = new List<SplitOutcome>();
            foreach (int size in Sizes)
            {
                using SimulatedCluster cluster = new SimulatedCluster(size, 300 + size);
                RaftRing oldLeader = cluster.ElectLeader();
                cluster.Propose("before");
                List<RaftNodeIdentifier> minority = cluster.Nodes.Where(node => node != oldLeader.LocalNode).Take(size / 2 - 1).Append(oldLeader.LocalNode).ToList();
                bool majorityExists = RaftElectionRules.HasMajority(size - minority.Count, size);
                long commitAtSplit = oldLeader.CommitIndex;
                cluster.Network.Partition(minority);
                Task<RaftProposalResult> stranded = oldLeader.ProposeAsync(System.Text.Encoding.UTF8.GetBytes("minority-write"));
                cluster.Run(300);
                bool oldLeaderCommitted = oldLeader.CommitIndex > commitAtSplit;
                RaftRing? majorityLeader = cluster.Nodes.Where(node => !minority.Contains(node)).Select(cluster.Ring).FirstOrDefault(ring => ring.NodeState == RaftNodeState.Leader);
                RaftProposalResult? majorityWrite = null;
                if (majorityLeader != null)
                {
                    Task<RaftProposalResult> write = majorityLeader.ProposeAsync(System.Text.Encoding.UTF8.GetBytes("majority-write"));
                    cluster.RunUntil(() => write.IsCompleted, 1000);
                    majorityWrite = write.IsCompleted ? write.Result : null;
                }
                cluster.Network.Heal();
                cluster.Run(400);
                bool converged = cluster.Nodes.All(node => cluster.Applied(node).SequenceEqual(cluster.Applied(cluster.Nodes[0])));
                outcomes.Add(new SplitOutcome(size, cluster.Violations, majorityExists, oldLeaderCommitted, majorityLeader != null, majorityWrite is RaftProposalResult.Applied,
                    stranded.IsCompleted ? stranded.Result : null, converged, cluster.Applied(cluster.Nodes[0]).ToList()));
            }
            return new SplitRunOutcome(outcomes);
        })
        .TheTest
        .ShouldPass<SplitRunOutcome>((because, outcome) =>
        {
            foreach (SplitOutcome size in outcome.Sizes)
            {
                because.ItsTrue($"{size.Size} nodes: safety holds ({string.Join("; ", size.Violations)})", size.Violations.Count == 0);
                because.ItsFalse($"{size.Size} nodes: the old leader, cut off from a majority, commits nothing", size.OldLeaderCommitted);
                because.ItsTrue($"{size.Size} nodes: the majority side elects a leader and commits exactly when it is a majority", size.MajorityLeader == size.MajorityExists && size.MajorityCommitted == size.MajorityExists);
                if (size.MajorityExists)
                {
                    because.ItsTrue($"{size.Size} nodes: the stranded write is lost, never applied ({size.Stranded})", size.Stranded is RaftProposalResult.Lost);
                    because.ItsTrue($"{size.Size} nodes: after healing every node holds the majority's write and not the stranded one ({string.Join(",", size.Applied)})",
                        size.Applied.Contains("majority-write") && !size.Applied.Contains("minority-write"));
                }
                because.ItsTrue($"{size.Size} nodes: after healing every node applied the same entries", size.Converged);
            }
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void StaySafeWhenMessagesAreDroppedDelayedAndRepeated()
    {
        When.A<RaftRingShould>("proposes ten entries on a network that drops 20%, repeats 20% and delays up to 5 steps, for each ring size", () => this, _ =>
        {
            List<SizeOutcome> outcomes = new List<SizeOutcome>();
            int repeated = 0;
            foreach (int size in Sizes)
            {
                using SimulatedCluster cluster = new SimulatedCluster(size, 400 + size);
                cluster.Network.DropRate = 0.2;
                cluster.Network.RepeatRate = 0.2;
                cluster.Network.MaximumDelaySteps = 5;
                List<RaftProposalResult> results = Enumerable.Range(1, 10).Select(number => cluster.Propose($"noisy-{number}", 4000)).ToList();
                cluster.Network.MakePerfect();
                cluster.Run(300);
                repeated += cluster.Network.Repeated;
                List<string> reference = cluster.Applied(cluster.Nodes[0]);
                bool converged = cluster.Nodes.All(node => cluster.Applied(node).SequenceEqual(reference))
                    && Enumerable.Range(1, 10).All(number => reference.Contains($"noisy-{number}"));
                outcomes.Add(new SizeOutcome(size, cluster.Violations, results.All(result => result is RaftProposalResult.Applied), converged));
            }
            return new RingOutcome(outcomes) { Repeated = repeated };
        })
        .TheTest
        .ShouldPass<RingOutcome>((because, outcome) =>
        {
            because.ItsTrue($"the network really repeated messages ({outcome.Repeated})", outcome.Repeated > 0);
            foreach (SizeOutcome size in outcome.Sizes)
            {
                because.ItsTrue($"{size.Size} nodes: safety holds ({string.Join("; ", size.Violations)})", size.Violations.Count == 0);
                because.ItsTrue($"{size.Size} nodes: every proposal is eventually applied, retried through a new leader when one is lost", size.Proposed);
                because.ItsTrue($"{size.Size} nodes: every node applied the same entries, all ten among them", size.Converged);
            }
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RestartFromDiskWithItsTermVoteAndEntries()
    {
        When.A<RaftRingShould>("stops every node after four proposals, restarts them from their logs, and carries on, for each ring size", () => this, _ =>
        {
            List<SizeOutcome> outcomes = new List<SizeOutcome>();
            foreach (int size in Sizes)
            {
                using SimulatedCluster cluster = new SimulatedCluster(size, 500 + size);
                cluster.ElectLeader();
                List<RaftProposalResult> before = Enumerable.Range(1, 4).Select(number => cluster.Propose($"kept-{number}")).ToList();
                Dictionary<RaftNodeIdentifier, long> terms = cluster.Nodes.ToDictionary(node => node, node => cluster.Ring(node).CurrentTerm);
                foreach (RaftNodeIdentifier node in cluster.Nodes)
                {
                    cluster.Crash(node);
                }
                foreach (RaftNodeIdentifier node in cluster.Nodes)
                {
                    cluster.Restart(node);
                }
                bool termsKept = cluster.Nodes.All(node => cluster.Ring(node).CurrentTerm == terms[node]);
                cluster.ElectLeader();
                RaftProposalResult after = cluster.Propose("after-restart");
                cluster.Run(60);
                List<string> expected = Enumerable.Range(1, 4).Select(number => $"kept-{number}").Append("after-restart").ToList();
                bool converged = termsKept && cluster.Nodes.All(node => cluster.Applied(node).SequenceEqual(expected));
                outcomes.Add(new SizeOutcome(size, cluster.Violations, before.All(result => result is RaftProposalResult.Applied) && after is RaftProposalResult.Applied, converged));
            }
            return new RingOutcome(outcomes);
        })
        .TheTest
        .ShouldPass<RingOutcome>((because, outcome) =>
        {
            foreach (SizeOutcome size in outcome.Sizes)
            {
                because.ItsTrue($"{size.Size} nodes: safety holds across the restart ({string.Join("; ", size.Violations)})", size.Violations.Count == 0);
                because.ItsTrue($"{size.Size} nodes: proposals before and after the restart are applied", size.Proposed);
                because.ItsTrue($"{size.Size} nodes: terms come back from disk, and every node rebuilt its state and applied the new entry", size.Converged);
            }
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void RepairAFollowerThatLostItsDiskWithoutFloodingIt()
    {
        When.A<RaftRingShould>("wipes a follower's log after five proposals and restarts it, for rings of 3, 4 and 5", () => this, _ =>
        {
            List<RepairOutcome> outcomes = new List<RepairOutcome>();
            foreach (int size in new[] { 3, 4, 5 })
            {
                using SimulatedCluster cluster = new SimulatedCluster(size, 600 + size);
                RaftRing leader = cluster.ElectLeader();
                List<RaftProposalResult> results = Enumerable.Range(1, 5).Select(number => cluster.Propose($"kept-{number}")).ToList();
                cluster.Run(20);
                RaftNodeIdentifier follower = cluster.Nodes.First(node => node != cluster.Leader!.LocalNode);
                cluster.Wipe(follower);
                cluster.Restart(follower);
                int deliveredBefore = cluster.Network.Delivered;
                const int steps = 100;
                cluster.Run(steps);
                int delivered = cluster.Network.Delivered - deliveredBefore;
                List<string> expected = Enumerable.Range(1, 5).Select(number => $"kept-{number}").ToList();
                outcomes.Add(new RepairOutcome(size, cluster.Violations, results.All(result => result is RaftProposalResult.Applied),
                    cluster.Applied(follower).SequenceEqual(expected), cluster.Faults.Any(fault => fault.Stage == RaftFaultStage.LostEntries),
                    delivered, steps * size * size));
            }
            return new RepairRunOutcome(outcomes);
        })
        .TheTest
        .ShouldPass<RepairRunOutcome>((because, outcome) =>
        {
            foreach (RepairOutcome size in outcome.Sizes)
            {
                because.ItsTrue($"{size.Size} nodes: safety holds ({string.Join("; ", size.Violations)})", size.Violations.Count == 0);
                because.ItsTrue($"{size.Size} nodes: the proposals were applied", size.Proposed);
                because.ItsTrue($"{size.Size} nodes: the wiped follower is sent every entry again and applies them", size.Repaired);
                because.ItsTrue($"{size.Size} nodes: the leader reports that the follower lost entries it had stored", size.Reported);
                because.ItsTrue($"{size.Size} nodes: messages stay bounded ({size.Delivered} delivered, at most {size.Bound})", size.Delivered <= size.Bound);
            }
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private sealed record RepairOutcome(int Size, List<string> Violations, bool Proposed, bool Repaired, bool Reported, int Delivered, int Bound);

    private sealed record RepairRunOutcome(List<RepairOutcome> Sizes);

    private sealed record SizeOutcome(int Size, List<string> Violations, bool Proposed, bool Converged);

    private sealed record RingOutcome(List<SizeOutcome> Sizes)
    {
        public int Repeated { get; init; }
    }

    private sealed record SplitOutcome(int Size, List<string> Violations, bool MajorityExists, bool OldLeaderCommitted, bool MajorityLeader, bool MajorityCommitted,
        RaftProposalResult? Stranded, bool Converged, List<string> Applied);

    private sealed record SplitRunOutcome(List<SplitOutcome> Sizes);
}
