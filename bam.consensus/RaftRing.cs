namespace Bam.Consensus;

/// <summary>
/// What became of a proposal.
/// </summary>
public abstract record RaftProposalResult
{
    /// <summary>The entry was committed and applied on this node.</summary>
    /// <param name="Index">Its index.</param>
    /// <param name="Term">Its term.</param>
    public sealed record Applied(long Index, long Term) : RaftProposalResult;

    /// <summary>The entry was committed, but <see cref="IEntryAdmission.CanApplyAsync"/> or
    /// <see cref="IReplicatedState.Validate"/> refused it, so it changed nothing, on every node alike.</summary>
    /// <param name="Index">Its index.</param>
    /// <param name="Term">Its term.</param>
    public sealed record NotApplied(long Index, long Term) : RaftProposalResult;

    /// <summary>This node isn't the leader. Send the proposal to <paramref name="Leader"/>, when it is known.</summary>
    /// <param name="Leader">The leader this node last heard from, or null.</param>
    public sealed record NotLeader(RaftNodeIdentifier? Leader) : RaftProposalResult;

    /// <summary>The proposal was refused before it was appended.</summary>
    /// <param name="Reason">Why.</param>
    public sealed record Refused(string Reason) : RaftProposalResult;

    /// <summary>This node stopped being leader before the entry was committed. It may still be committed by a later
    /// leader; retry with the same operation id, so a consumer can apply it once.</summary>
    /// <param name="Index">The index it was appended at.</param>
    /// <param name="Term">The term it was appended in.</param>
    public sealed record Lost(long Index, long Term) : RaftProposalResult;
}

/// <summary>
/// The local node of a Raft ring: its state, its transitions and the other nodes, ported from the legacy
/// <c>RaftRing</c> with its structure and names, and with the voting and log rules of the Raft paper
/// (https://raft.github.io/raft.pdf) in place of the legacy ones (bamtk#523).
/// <para>
/// Time is counted in ticks. <see cref="StartRaftProtocol"/> ticks on the <see cref="TimeProvider"/>; tests call
/// <see cref="TickAsync"/> themselves. Every change of term, vote or entries is stored before the reply or message that
/// depends on it. One operation is one entry. Membership changes and log compaction aren't in this version.
/// </para>
/// </summary>
public sealed class RaftRing : IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new SemaphoreSlim(1, 1);
    private readonly IReadOnlyList<RaftNode> _others;
    private readonly IRaftReplicationLog _log;
    private readonly IEntryAdmission _admission;
    private readonly IReplicatedState _state;
    private readonly RaftConfig _config;
    private readonly TimeProvider _clock;
    private readonly Random _random;
    private readonly RaftElectionRules _electionRules = new RaftElectionRules();
    private readonly RaftReplicationRules _replicationRules = new RaftReplicationRules();
    private readonly Dictionary<RaftNodeIdentifier, long> _nextIndex = new Dictionary<RaftNodeIdentifier, long>();
    private readonly Dictionary<RaftNodeIdentifier, long> _matchIndex = new Dictionary<RaftNodeIdentifier, long>();
    private readonly HashSet<RaftNodeIdentifier> _votes = new HashSet<RaftNodeIdentifier>();
    private readonly Dictionary<long, TaskCompletionSource<RaftProposalResult>> _pending = new Dictionary<long, TaskCompletionSource<RaftProposalResult>>();
    private readonly CancellationTokenSource _stopping = new CancellationTokenSource();
    private ITimer? _timer;
    private int _electionElapsed;
    private int _electionTimeout;
    private int _heartbeatElapsed;
    private bool _disposed;

    /// <summary>
    /// Creates the local node of a ring.
    /// </summary>
    /// <param name="localNode">This node's identifier.</param>
    /// <param name="others">The other nodes. The ring is these and the local node.</param>
    /// <param name="log">This node's durable log.</param>
    /// <param name="admission">Decides what may be appended and applied.</param>
    /// <param name="state">The consumer's state, rebuilt by applying the log from the first entry.</param>
    /// <param name="config">Timing and limits.</param>
    /// <param name="clock">The clock for entry times and for <see cref="StartRaftProtocol"/>.</param>
    /// <param name="random">The source of election timeouts; seed it in tests.</param>
    public RaftRing(RaftNodeIdentifier localNode, IEnumerable<RaftNode> others, IRaftReplicationLog log, IEntryAdmission admission, IReplicatedState state, RaftConfig config, TimeProvider clock, Random random)
    {
        LocalNode = localNode ?? throw new ArgumentNullException(nameof(localNode));
        _others = (others ?? throw new ArgumentNullException(nameof(others))).ToList();
        if (_others.Any(node => node.Identifier == localNode) || _others.Select(node => node.Identifier).Distinct().Count() != _others.Count)
        {
            throw new ArgumentException("The other nodes must be distinct and not include the local node.", nameof(others));
        }
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _admission = admission ?? throw new ArgumentNullException(nameof(admission));
        _state = state ?? throw new ArgumentNullException(nameof(state));
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _config.Validate();
        _clock = clock ?? throw new ArgumentNullException(nameof(clock));
        _random = random ?? throw new ArgumentNullException(nameof(random));
        NodeState = RaftNodeState.Follower;
        ResetElectionTimer();
    }

    /// <summary>This node's identifier.</summary>
    public RaftNodeIdentifier LocalNode { get; }

    /// <summary>The other nodes.</summary>
    public IReadOnlyList<RaftNode> Others => _others;

    /// <summary>The number of nodes in the ring, this one included.</summary>
    public int RingSize => _others.Count + 1;

    /// <summary>What this node is doing.</summary>
    public RaftNodeState NodeState { get; private set; }

    /// <summary>This node's current term.</summary>
    public long CurrentTerm => _log.Election.Term;

    /// <summary>The leader this node last heard from in its current term, or itself when it leads; null when unknown.</summary>
    public RaftNodeIdentifier? Leader { get; private set; }

    /// <summary>The highest index this node knows is committed.</summary>
    public long CommitIndex { get; private set; }

    /// <summary>The highest index this node has applied, or recorded as refused.</summary>
    public long LastApplied { get; private set; }

    /// <summary>This node's log.</summary>
    public IRaftReplicationLog Log => _log;

    /// <summary>
    /// Starts ticking every <see cref="RaftConfig.TickInterval"/> on the clock.
    /// </summary>
    public void StartRaftProtocol()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _timer ??= _clock.CreateTimer(_ => _ = TickAsync(), null, _config.TickInterval, _config.TickInterval);
    }

    /// <summary>
    /// Advances time by one tick: a follower or candidate whose election timeout passes starts an election, and a
    /// leader sends heartbeats on schedule.
    /// </summary>
    /// <returns>A task that completes when the tick's state changes are stored. Messages are sent without waiting for
    /// their answers.</returns>
    public async Task TickAsync()
    {
        if (_disposed)
        {
            return;
        }
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }
            if (NodeState == RaftNodeState.Leader)
            {
                if (++_heartbeatElapsed >= _config.HeartbeatTicks)
                {
                    _heartbeatElapsed = 0;
                    SendAppends();
                }
                return;
            }
            if (++_electionElapsed >= _electionTimeout)
            {
                await StartElectionAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Proposes one operation. Only the leader accepts proposals; it asks <see cref="IEntryAdmission.CanAppendAsync"/>,
    /// stores the entry, replicates it, and completes when the entry is committed and applied here.
    /// </summary>
    /// <param name="payload">The operation; not empty.</param>
    /// <param name="cancellationToken">Stops waiting; the entry may still be committed.</param>
    /// <returns>The result.</returns>
    public async Task<RaftProposalResult> ProposeAsync(byte[] payload, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (payload.Length == 0 || payload.Length > _config.MaximumPayloadBytes)
        {
            return new RaftProposalResult.Refused($"A payload must be 1 to {_config.MaximumPayloadBytes} bytes.");
        }
        TaskCompletionSource<RaftProposalResult> completion;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (NodeState != RaftNodeState.Leader)
            {
                return new RaftProposalResult.NotLeader(Leader);
            }
            RaftLogEntry entry = new RaftLogEntry(_log.LastIndex + 1, CurrentTerm, _clock.GetUtcNow(), payload.ToArray());
            if (!await _admission.CanAppendAsync(entry, cancellationToken).ConfigureAwait(false))
            {
                return new RaftProposalResult.Refused("The entry wasn't admitted.");
            }
            await _log.AppendAsync(new[] { entry }, cancellationToken).ConfigureAwait(false);
            completion = new TaskCompletionSource<RaftProposalResult>();
            _pending[entry.Index] = completion;
            await AdvanceCommitAsync().ConfigureAwait(false);
            SendAppends();
        }
        finally
        {
            _gate.Release();
        }
        return await completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Answers a vote request from another node.
    /// </summary>
    /// <param name="request">The request.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The answer, sent only after any change of term or vote is stored.</returns>
    public async Task<RaftVoteResponse> ReceiveVoteRequestAsync(RaftVoteRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (request.Term > CurrentTerm)
            {
                await StepDownAsync(request.Term).ConfigureAwait(false);
            }
            RaftVoteDecision decision = _electionRules.Decide(request, _log.Election, _log.LastTerm, _log.LastIndex);
            if (decision.Changed)
            {
                await _log.SaveElectionAsync(decision.Election, cancellationToken).ConfigureAwait(false);
            }
            if (decision.Granted)
            {
                ResetElectionTimer();
            }
            return new RaftVoteResponse(CurrentTerm, decision.Granted);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Answers an append, or heartbeat, from a leader.
    /// </summary>
    /// <param name="request">The append.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The answer, sent only after the entries are stored.</returns>
    public async Task<RaftAppendResponse> ReceiveAppendEntriesAsync(RaftAppendRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (request.Term < CurrentTerm)
            {
                return new RaftAppendResponse(CurrentTerm, false, _log.LastIndex);
            }
            if (request.Term > CurrentTerm || NodeState != RaftNodeState.Follower)
            {
                await StepDownAsync(request.Term).ConfigureAwait(false);
            }
            Leader = request.Leader;
            ResetElectionTimer();
            RaftAppendPlan plan = _replicationRules.Accept(request, _log);
            if (!plan.Success)
            {
                return new RaftAppendResponse(CurrentTerm, false, _log.LastIndex);
            }
            if (plan.TruncateFrom is long from)
            {
                if (from <= CommitIndex)
                {
                    // A leader of a later term never conflicts with a committed entry; refuse rather than lose one.
                    return new RaftAppendResponse(CurrentTerm, false, _log.LastIndex);
                }
                await _log.TruncateFromAsync(from, cancellationToken).ConfigureAwait(false);
            }
            await _log.AppendAsync(plan.NewEntries, cancellationToken).ConfigureAwait(false);
            long commit = Math.Min(request.LeaderCommit, plan.MatchIndex);
            if (commit > CommitIndex)
            {
                CommitIndex = commit;
                await ApplyCommittedAsync().ConfigureAwait(false);
            }
            return new RaftAppendResponse(CurrentTerm, true, plan.MatchIndex);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Stops ticking and fails proposals still waiting.
    /// </summary>
    /// <returns>A task that completes when the ring has stopped.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            _disposed = true;
            _stopping.Cancel();
            if (_timer != null)
            {
                await _timer.DisposeAsync().ConfigureAwait(false);
            }
            FailPending();
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task StartElectionAsync()
    {
        long term = CurrentTerm + 1;
        await _log.SaveElectionAsync(new RaftLeaderElection(term, new RaftVote(term, LocalNode))).ConfigureAwait(false);
        NodeState = RaftNodeState.Candidate;
        Leader = null;
        _votes.Clear();
        _votes.Add(LocalNode);
        ResetElectionTimer();
        if (RaftElectionRules.HasMajority(_votes.Count, RingSize))
        {
            await BecomeLeaderAsync().ConfigureAwait(false);
            return;
        }
        RaftVoteRequest request = new RaftVoteRequest(term, LocalNode, _log.LastIndex, _log.LastTerm);
        foreach (RaftNode node in _others)
        {
            _ = RequestVoteAsync(node, request);
        }
    }

    private async Task RequestVoteAsync(RaftNode node, RaftVoteRequest request)
    {
        RaftVoteResponse response;
        try
        {
            response = await node.GetClient().RequestVoteAsync(request, _stopping.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            return;
        }
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }
            if (response.Term > CurrentTerm)
            {
                await StepDownAsync(response.Term).ConfigureAwait(false);
                return;
            }
            if (NodeState != RaftNodeState.Candidate || CurrentTerm != request.Term || !response.Granted)
            {
                return;
            }
            _votes.Add(node.Identifier);
            if (RaftElectionRules.HasMajority(_votes.Count, RingSize))
            {
                await BecomeLeaderAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task BecomeLeaderAsync()
    {
        NodeState = RaftNodeState.Leader;
        Leader = LocalNode;
        _heartbeatElapsed = 0;
        foreach (RaftNode node in _others)
        {
            _nextIndex[node.Identifier] = _log.LastIndex + 1;
            _matchIndex[node.Identifier] = 0;
        }
        // The paper's section 8: a no-op of the new term lets entries of earlier terms be committed through it.
        await _log.AppendAsync(new[] { new RaftLogEntry(_log.LastIndex + 1, CurrentTerm, _clock.GetUtcNow(), Array.Empty<byte>()) }).ConfigureAwait(false);
        await AdvanceCommitAsync().ConfigureAwait(false);
        SendAppends();
    }

    private void SendAppends()
    {
        foreach (RaftNode node in _others)
        {
            SendAppend(node);
        }
    }

    private void SendAppend(RaftNode node)
    {
        long next = _nextIndex[node.Identifier];
        long previous = next - 1;
        RaftAppendRequest request = new RaftAppendRequest(CurrentTerm, LocalNode, previous, _log.TermAt(previous), _log.EntriesFrom(next, _config.MaximumEntriesPerAppend), CommitIndex);
        _ = AppendEntriesAsync(node, request);
    }

    private async Task AppendEntriesAsync(RaftNode node, RaftAppendRequest request)
    {
        RaftAppendResponse response;
        try
        {
            response = await node.GetClient().AppendEntriesAsync(request, _stopping.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            return;
        }
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }
            if (response.Term > CurrentTerm)
            {
                await StepDownAsync(response.Term).ConfigureAwait(false);
                return;
            }
            if (NodeState != RaftNodeState.Leader || CurrentTerm != request.Term)
            {
                return;
            }
            if (response.Success)
            {
                long match = request.PrevLogIndex + request.Entries.Count;
                if (match > _matchIndex[node.Identifier])
                {
                    _matchIndex[node.Identifier] = match;
                }
                _nextIndex[node.Identifier] = Math.Max(_nextIndex[node.Identifier], _matchIndex[node.Identifier] + 1);
                await AdvanceCommitAsync().ConfigureAwait(false);
                if (_nextIndex[node.Identifier] <= _log.LastIndex)
                {
                    SendAppend(node);
                }
                return;
            }
            // Only an answer to the append currently outstanding moves next back; a stale failure is ignored.
            if (request.PrevLogIndex + 1 == _nextIndex[node.Identifier])
            {
                _nextIndex[node.Identifier] = Math.Max(_matchIndex[node.Identifier] + 1, Math.Min(request.PrevLogIndex, response.LastIndex + 1));
                SendAppend(node);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task AdvanceCommitAsync()
    {
        List<long> matches = _others.Select(node => _matchIndex[node.Identifier]).Append(_log.LastIndex).ToList();
        long commit = _replicationRules.AdvanceCommit(CommitIndex, matches, CurrentTerm, _log);
        if (commit > CommitIndex)
        {
            CommitIndex = commit;
            await ApplyCommittedAsync().ConfigureAwait(false);
        }
    }

    private async Task ApplyCommittedAsync()
    {
        while (LastApplied < CommitIndex)
        {
            RaftLogEntry entry = _log.EntryAt(LastApplied + 1) ?? throw new InvalidOperationException($"Committed entry {LastApplied + 1} is missing.");
            bool applied = false;
            if (!entry.IsNoOp && await _admission.CanApplyAsync(entry).ConfigureAwait(false) && _state.Validate(entry))
            {
                _state.Apply(entry);
                applied = true;
            }
            LastApplied = entry.Index;
            if (_pending.Remove(entry.Index, out TaskCompletionSource<RaftProposalResult>? completion))
            {
                completion.TrySetResult(applied ? new RaftProposalResult.Applied(entry.Index, entry.Term) : new RaftProposalResult.NotApplied(entry.Index, entry.Term));
            }
        }
    }

    private async Task StepDownAsync(long term)
    {
        if (term > CurrentTerm)
        {
            await _log.SaveElectionAsync(new RaftLeaderElection(term, null)).ConfigureAwait(false);
            Leader = null;
        }
        if (NodeState == RaftNodeState.Leader)
        {
            FailPending();
        }
        NodeState = RaftNodeState.Follower;
        _votes.Clear();
        ResetElectionTimer();
    }

    private void FailPending()
    {
        foreach (KeyValuePair<long, TaskCompletionSource<RaftProposalResult>> pending in _pending)
        {
            pending.Value.TrySetResult(new RaftProposalResult.Lost(pending.Key, _log.TermAt(pending.Key)));
        }
        _pending.Clear();
    }

    private void ResetElectionTimer()
    {
        _electionElapsed = 0;
        _electionTimeout = _random.Next(_config.ElectionTicksMinimum, _config.ElectionTicksMaximum + 1);
    }
}
