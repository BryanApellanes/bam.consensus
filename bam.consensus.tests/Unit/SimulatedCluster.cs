using System.Text;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// A network between rings in one process. Every message, and every answer, is queued and delivered when the test
/// steps the network. Messages can be dropped, repeated, delayed, or cut off between partitions. A node may send from
/// a pool thread when its lock was busy, so the queue and its random source are locked; the seed fixes the network's
/// choices, but not the order in which threads reach it.
/// </summary>
internal sealed class SimulatedNetwork
{
    private readonly Random _random;
    private readonly Dictionary<RaftNodeIdentifier, RaftRing> _rings = new Dictionary<RaftNodeIdentifier, RaftRing>();
    private readonly List<Delivery> _queue = new List<Delivery>();
    private readonly object _sync = new object();
    private HashSet<RaftNodeIdentifier>? _sideA;
    private int _now;

    public SimulatedNetwork(Random random)
    {
        _random = random;
    }

    public double DropRate { get; set; }

    public double RepeatRate { get; set; }

    public int MaximumDelaySteps { get; set; }

    private int _delivered;

    public int Delivered => Volatile.Read(ref _delivered);

    public int Repeated { get; private set; }

    public void Register(RaftRing ring) => _rings[ring.LocalNode] = ring;

    public void Unregister(RaftNodeIdentifier node) => _rings.Remove(node);

    public void Partition(IEnumerable<RaftNodeIdentifier> sideA) => _sideA = new HashSet<RaftNodeIdentifier>(sideA);

    public void Heal() => _sideA = null;

    public void MakePerfect()
    {
        DropRate = 0;
        RepeatRate = 0;
        MaximumDelaySteps = 0;
    }

    public IRaftProtocolClient ClientFor(RaftNodeIdentifier from, RaftNodeIdentifier to) => new Client(this, from, to);

    public void Step()
    {
        List<Delivery> due;
        lock (_sync)
        {
            due = _queue.Where(delivery => delivery.Due <= _now).ToList();
            _queue.RemoveAll(delivery => delivery.Due <= _now);
        }
        foreach (Delivery delivery in due)
        {
            delivery.Run().GetAwaiter().GetResult();
        }
        lock (_sync)
        {
            _now++;
        }
    }

    private bool CanReach(RaftNodeIdentifier from, RaftNodeIdentifier to)
        => _rings.ContainsKey(from) && _rings.ContainsKey(to) && (_sideA == null || _sideA.Contains(from) == _sideA.Contains(to));

    private void Send(RaftNodeIdentifier from, RaftNodeIdentifier to, Func<Task> deliver, Action lost)
    {
        bool dropped;
        lock (_sync)
        {
            dropped = _random.NextDouble() < DropRate;
            if (!dropped)
            {
                int copies = _random.NextDouble() < RepeatRate ? 2 : 1;
                Repeated += copies - 1;
                for (int copy = 0; copy < copies; copy++)
                {
                    int due = _now + (MaximumDelaySteps == 0 ? 0 : _random.Next(0, MaximumDelaySteps + 1));
                    _queue.Add(new Delivery(due, async () =>
                    {
                        if (!CanReach(from, to))
                        {
                            lost();
                            return;
                        }
                        Interlocked.Increment(ref _delivered);
                        await deliver().ConfigureAwait(false);
                    }));
                }
            }
        }
        if (dropped)
        {
            lost();
        }
    }

    private Task<TResponse> Exchange<TResponse>(RaftNodeIdentifier from, RaftNodeIdentifier to, Func<RaftRing, Task<TResponse>> receive)
    {
        TaskCompletionSource<TResponse> answer = new TaskCompletionSource<TResponse>();
        void Lost() => answer.TrySetException(new IOException("The message was lost."));
        Send(from, to, async () =>
        {
            TResponse response;
            try
            {
                response = await receive(_rings[to]).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is ObjectDisposedException or OperationCanceledException)
            {
                Lost();
                return;
            }
            Send(to, from, () =>
            {
                answer.TrySetResult(response);
                return Task.CompletedTask;
            }, Lost);
        }, Lost);
        return answer.Task;
    }

    private sealed record Delivery(int Due, Func<Task> Run);

    private sealed class Client : IRaftProtocolClient
    {
        private readonly SimulatedNetwork _network;
        private readonly RaftNodeIdentifier _from;
        private readonly RaftNodeIdentifier _to;

        public Client(SimulatedNetwork network, RaftNodeIdentifier from, RaftNodeIdentifier to)
        {
            _network = network;
            _from = from;
            _to = to;
        }

        // The sender's token stays with the sender, as on a real network: a message from a node that has since
        // stopped can still arrive, and the receiver must handle it.
        public Task<RaftVoteResponse> RequestVoteAsync(RaftVoteRequest request, CancellationToken cancellationToken = default)
            => _network.Exchange(_from, _to, ring => ring.ReceiveVoteRequestAsync(request));

        public Task<RaftAppendResponse> AppendEntriesAsync(RaftAppendRequest request, CancellationToken cancellationToken = default)
            => _network.Exchange(_from, _to, ring => ring.ReceiveAppendEntriesAsync(request));
    }
}

/// <summary>Records what a node applied, in order. Refuses payloads that start with "bad".</summary>
internal sealed class RecordingState : IReplicatedState
{
    public List<string> Applied { get; } = new List<string>();

    public bool Validate(RaftLogEntry entry) => !Encoding.UTF8.GetString(entry.Payload).StartsWith("bad", StringComparison.Ordinal);

    public void Apply(RaftLogEntry entry) => Applied.Add(Encoding.UTF8.GetString(entry.Payload));
}

/// <summary>Admits everything except payloads that start with "deny-append" (not appended) or "deny-apply" (not applied).</summary>
internal sealed class ScriptedAdmission : IEntryAdmission
{
    public Task<bool> CanAppendAsync(RaftLogEntry entry, CancellationToken cancellationToken = default)
        => Task.FromResult(!Encoding.UTF8.GetString(entry.Payload).StartsWith("deny-append", StringComparison.Ordinal));

    public Task<bool> CanApplyAsync(RaftLogEntry entry, CancellationToken cancellationToken = default)
        => Task.FromResult(!Encoding.UTF8.GetString(entry.Payload).StartsWith("deny-apply", StringComparison.Ordinal));
}

/// <summary>
/// A ring of nodes on a <see cref="SimulatedNetwork"/>, each with a durable log in its own folder. After every step it
/// checks the paper's safety properties: at most one leader per term, and every committed entry the same on every node
/// that has it, forever (so no committed entry is lost or changed and logs match up to the commit index).
/// </summary>
internal sealed class SimulatedCluster : IDisposable
{
    private readonly string _root;
    private readonly Dictionary<RaftNodeIdentifier, RaftRing> _rings = new Dictionary<RaftNodeIdentifier, RaftRing>();
    private readonly Dictionary<RaftNodeIdentifier, RecordingState> _states = new Dictionary<RaftNodeIdentifier, RecordingState>();
    private readonly Dictionary<RaftNodeIdentifier, RaftReplicationLog> _logs = new Dictionary<RaftNodeIdentifier, RaftReplicationLog>();
    private readonly Dictionary<long, RaftNodeIdentifier> _leadersByTerm = new Dictionary<long, RaftNodeIdentifier>();
    private readonly Dictionary<long, string> _committed = new Dictionary<long, string>();
    private readonly Random _random;

    public SimulatedCluster(int size, int seed)
    {
        _random = new Random(seed);
        Network = new SimulatedNetwork(new Random(seed + 1));
        _root = Path.Combine(Path.GetTempPath(), "bam-raft-" + Guid.NewGuid().ToString("N"));
        Nodes = Enumerable.Range(1, size).Select(number => new RaftNodeIdentifier($"node-{number}")).ToList();
        foreach (RaftNodeIdentifier node in Nodes)
        {
            Start(node);
        }
    }

    public IReadOnlyList<RaftNodeIdentifier> Nodes { get; }

    public SimulatedNetwork Network { get; }

    public List<string> Violations { get; } = new List<string>();

    public List<RaftFaultEventArgs> Faults { get; } = new List<RaftFaultEventArgs>();

    public int Steps { get; private set; }

    public IReadOnlyDictionary<long, string> Committed => _committed;

    public IEnumerable<RaftRing> Live => _rings.Values;

    public RaftRing? Leader => _rings.Values.Where(ring => ring.NodeState == RaftNodeState.Leader).OrderByDescending(ring => ring.CurrentTerm).FirstOrDefault();

    public RaftRing Ring(RaftNodeIdentifier node) => _rings[node];

    public List<string> Applied(RaftNodeIdentifier node) => _states[node].Applied;

    public bool IsLive(RaftNodeIdentifier node) => _rings.ContainsKey(node);

    public void Crash(RaftNodeIdentifier node)
    {
        _rings[node].DisposeAsync().AsTask().GetAwaiter().GetResult();
        _logs[node].Dispose();
        _rings.Remove(node);
        _states.Remove(node);
        _logs.Remove(node);
        Network.Unregister(node);
    }

    /// <summary>Crashes the node and deletes its log, as a lost disk would: it comes back knowing nothing.</summary>
    public void Wipe(RaftNodeIdentifier node)
    {
        Crash(node);
        Directory.Delete(Path.Combine(_root, node.Name), true);
    }

    public void Restart(RaftNodeIdentifier node) => Start(node);

    public void Step()
    {
        foreach (RaftRing ring in _rings.Values.ToList())
        {
            ring.TickAsync().GetAwaiter().GetResult();
        }
        Network.Step();
        // Apply runs on the thread pool; wait for it so each step's outcome doesn't depend on thread timing.
        foreach (RaftRing ring in _rings.Values.ToList())
        {
            ring.WhenAppliedAsync().GetAwaiter().GetResult();
        }
        Steps++;
        Check();
    }

    public bool RunUntil(Func<bool> done, int maximumSteps)
    {
        for (int step = 0; step < maximumSteps; step++)
        {
            if (done())
            {
                return true;
            }
            Step();
        }
        return done();
    }

    public void Run(int steps)
    {
        for (int step = 0; step < steps; step++)
        {
            Step();
        }
    }

    public RaftRing ElectLeader(int maximumSteps = 2000)
    {
        RunUntil(() => Leader != null, maximumSteps);
        return Leader ?? throw new InvalidOperationException($"No leader after {maximumSteps} steps.");
    }

    /// <summary>Proposes on the current leader and steps until the proposal completes, retrying through a new leader
    /// when this one is lost. Returns the final result.</summary>
    public RaftProposalResult Propose(string payload, int maximumSteps = 3000, bool retry = true)
    {
        int deadline = Steps + maximumSteps;
        while (Steps < deadline)
        {
            RaftRing? leader = Leader;
            if (leader == null)
            {
                Step();
                continue;
            }
            long index = leader.Log.LastIndex + 1;
            Task<RaftProposalResult> proposal = leader.ProposeAsync(Encoding.UTF8.GetBytes(payload));
            // Steps settle the network and the apply workers, but the proposer resumes on the thread pool: once the
            // leader has applied the entry, or the proposal is over, wait for it by wall clock rather than by steps.
            RunUntil(() => proposal.IsCompleted || leader.LastApplied >= index || leader.NodeState != RaftNodeState.Leader, deadline - Steps);
            if (!proposal.Wait(TimeSpan.FromSeconds(5)))
            {
                RunUntil(() => proposal.IsCompleted, deadline - Steps);
            }
            if (!proposal.IsCompleted)
            {
                break;
            }
            RaftProposalResult result = proposal.Result;
            if (!retry || result is not (RaftProposalResult.Lost or RaftProposalResult.NotLeader))
            {
                return result;
            }
        }
        return new RaftProposalResult.Refused("timed out");
    }

    public void Dispose()
    {
        foreach (RaftRing ring in _rings.Values)
        {
            ring.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        foreach (RaftReplicationLog log in _logs.Values)
        {
            log.Dispose();
        }
        _rings.Clear();
        _logs.Clear();
        try
        {
            Directory.Delete(_root, true);
        }
        catch (IOException)
        {
        }
    }

    private void Start(RaftNodeIdentifier node)
    {
        RecordingState state = new RecordingState();
        RaftConfig config = new RaftConfig { ElectionTicksMinimum = 10, ElectionTicksMaximum = 20, HeartbeatTicks = 2, MaximumEntriesPerAppend = 4 };
        RaftReplicationLog log = new RaftReplicationLog(Path.Combine(_root, node.Name));
        RaftRing ring = new RaftRing(node, Nodes.Where(other => other != node).Select(other => new RaftNode(other, Network.ClientFor(node, other))),
            log, new ScriptedAdmission(), state, config, TimeProvider.System, new Random(_random.Next()));
        ring.Faulted += (sender, fault) =>
        {
            lock (Faults)
            {
                Faults.Add(fault);
            }
        };
        _rings[node] = ring;
        _logs[node] = log;
        _states[node] = state;
        Network.Register(ring);
    }

    private void Check()
    {
        foreach (RaftRing ring in _rings.Values)
        {
            if (ring.NodeState == RaftNodeState.Leader)
            {
                if (_leadersByTerm.TryGetValue(ring.CurrentTerm, out RaftNodeIdentifier? other) && other != ring.LocalNode)
                {
                    Violations.Add($"step {Steps}: two leaders in term {ring.CurrentTerm}: {other} and {ring.LocalNode}");
                }
                _leadersByTerm[ring.CurrentTerm] = ring.LocalNode;
            }
            for (long index = 1; index <= ring.CommitIndex; index++)
            {
                RaftLogEntry? entry = ring.Log.EntryAt(index);
                string seen = entry == null ? "(missing)" : $"{entry.Term}:{Convert.ToHexString(entry.Payload)}";
                if (_committed.TryGetValue(index, out string? known))
                {
                    if (known != seen)
                    {
                        Violations.Add($"step {Steps}: committed entry {index} is {seen} on {ring.LocalNode}, was {known}");
                    }
                }
                else
                {
                    _committed[index] = seen;
                }
            }
        }
    }
}
