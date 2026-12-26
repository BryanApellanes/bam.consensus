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

/// <summary>Where a fault reported by <see cref="RaftRing.Faulted"/> happened.</summary>
public enum RaftFaultStage
{
    /// <summary>A tick, or the work a message answer started, failed; usually storage.</summary>
    Background,

    /// <summary><see cref="IEntryAdmission.CanApplyAsync"/>, <see cref="IReplicatedState.Validate"/> or
    /// <see cref="IReplicatedState.Apply"/> threw; the entry is tried again on the next tick.</summary>
    Apply,

    /// <summary>A follower reported a log shorter than entries it had already stored: it lost acknowledged
    /// entries. The leader sends them again, but treat it as an incident: until it catches up, that node's vote can
    /// help elect a leader that lacks committed entries.</summary>
    LostEntries,
}

/// <summary>A fault the ring recovered from or will retry.</summary>
public sealed class RaftFaultEventArgs : EventArgs
{
    /// <summary>Creates the arguments.</summary>
    /// <param name="stage">Where it happened.</param>
    /// <param name="index">The entry concerned, if any.</param>
    /// <param name="exception">What went wrong.</param>
    public RaftFaultEventArgs(RaftFaultStage stage, long? index, Exception exception)
    {
        Stage = stage;
        Index = index;
        Exception = exception;
    }

    /// <summary>Where it happened.</summary>
    public RaftFaultStage Stage { get; }

    /// <summary>The entry concerned, if any.</summary>
    public long? Index { get; }

    /// <summary>What went wrong.</summary>
    public Exception Exception { get; }
}

/// <summary>
/// The local node of a Raft ring: its state, its transitions and the other nodes, ported from the legacy
/// <c>RaftRing</c> with its structure and names, and with the voting and log rules of the Raft paper
/// (https://raft.github.io/raft.pdf) in place of the legacy ones (bamtk#523).
/// <para>
/// Time is counted in ticks. <see cref="StartRaftProtocol"/> ticks on the <see cref="TimeProvider"/>; tests call
/// <see cref="TickAsync"/> themselves. Every change of term, vote or entries is stored before the reply or message that
/// depends on it. Committed entries are applied in order by one worker that never holds the ring's lock, so admission
/// and consumer code can wait without stopping votes or heartbeats. One operation is one entry. Membership changes and
/// log compaction aren't in this version.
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
    private readonly Dictionary<RaftNodeIdentifier, RaftAppendRequest> _inFlight = new Dictionary<RaftNodeIdentifier, RaftAppendRequest>();
    private readonly HashSet<RaftNodeIdentifier> _votes = new HashSet<RaftNodeIdentifier>();
    private readonly Dictionary<long, TaskCompletionSource<RaftProposalResult>> _pending = new Dictionary<long, TaskCompletionSource<RaftProposalResult>>();
    private readonly CancellationTokenSource _stopping = new CancellationTokenSource();
    private ITimer? _timer;
    private Task _applyWorker = Task.CompletedTask;
    private int _electionElapsed;
    private int _electionTimeout;
    private int _heartbeatElapsed;
    private int _applying;
    private long _commitIndex;
    private long _lastApplied;
    private bool _disposed;

    /// <summary>
    /// Creates the local node of a ring.
    /// </summary>
    /// <param name="localNode">This node's identifier.</param>
    /// <param name="others">The other nodes. The ring is these and the local node.</param>
    /// <param name="log">This node's durable log. The caller owns it and disposes it after the ring.</param>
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

    /// <summary>
    /// Raised, outside the ring's lock, for a fault the ring recovered from or will retry: a tick or message answer
    /// that failed, an entry that couldn't be applied yet, or a follower that lost acknowledged entries.
    /// </summary>
    public event EventHandler<RaftFaultEventArgs>? Faulted;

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
    public long CommitIndex => Interlocked.Read(ref _commitIndex);

    /// <summary>The highest index this node has applied, or recorded as refused.</summary>
    public long LastApplied => Interlocked.Read(ref _lastApplied);

    /// <summary>This node's log.</summary>
    public IRaftReplicationLog Log => _log;

    /// <summary>
    /// Starts ticking every <see cref="RaftConfig.TickInterval"/> on the clock.
    /// </summary>
    public void StartRaftProtocol()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _timer ??= _clock.CreateTimer(_ => _ = RunInBackgroundAsync(TickAsync), null, _config.TickInterval, _config.TickInterval);
    }

    /// <summary>
    /// Advances time by one tick: a follower or candidate whose election timeout passes starts an election, a leader
    /// sends heartbeats on schedule, and an entry whose apply failed is tried again.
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
            }
            else if (++_electionElapsed >= _electionTimeout)
            {
                await StartElectionAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
        KickApply();
    }

    /// <summary>
    /// Proposes one operation. Only the leader accepts proposals; it asks <see cref="IEntryAdmission.CanAppendAsync"/>
    /// without holding its lock, stores the entry, replicates it, and completes when the entry is committed and applied
    /// here.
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
        RaftLogEntry provisional;
        long term;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (NodeState != RaftNodeState.Leader)
            {
                return new RaftProposalResult.NotLeader(Leader);
            }
            term = CurrentTerm;
            provisional = new RaftLogEntry(_log.LastIndex + 1, term, _clock.GetUtcNow(), payload.ToArray());
        }
        finally
        {
            _gate.Release();
        }
        if (!await _admission.CanAppendAsync(provisional, cancellationToken).ConfigureAwait(false))
        {
            return new RaftProposalResult.Refused("The entry wasn't admitted.");
        }
        TaskCompletionSource<RaftProposalResult> completion = new TaskCompletionSource<RaftProposalResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (NodeState != RaftNodeState.Leader || CurrentTerm != term)
            {
                return new RaftProposalResult.NotLeader(Leader);
            }
            RaftLogEntry entry = provisional with { Index = _log.LastIndex + 1 };
            await _log.AppendAsync(new[] { entry }, cancellationToken).ConfigureAwait(false);
            _pending[entry.Index] = completion;
            AdvanceCommit();
            SendAppends();
        }
        finally
        {
            _gate.Release();
        }
        KickApply();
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
                // The paper resets the election timer only for a granted vote, below.
                await StepDownAsync(request.Term, false).ConfigureAwait(false);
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
    /// <returns>The answer, sent once the entries are stored and without waiting for them to be applied.</returns>
    public async Task<RaftAppendResponse> ReceiveAppendEntriesAsync(RaftAppendRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        RaftAppendResponse response;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            response = await AcceptAppendAsync(request, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
        KickApply();
        return response;
    }

    /// <summary>
    /// Stops ticking, cancels a waiting apply check, and reports proposals still waiting as lost.
    /// </summary>
    /// <returns>A task that completes when the ring has stopped.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }
        _stopping.Cancel();
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            _disposed = true;
            if (_timer != null)
            {
                await _timer.DisposeAsync().ConfigureAwait(false);
            }
            FailPending(true);
        }
        finally
        {
            _gate.Release();
        }
        // An Apply already running finishes before the ring counts as stopped, so the caller can release the state.
        await WhenAppliedAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// For tests and shutdown: completes when the apply worker, if running, has stopped.
    /// </summary>
    /// <returns>A task that never faults.</returns>
    internal Task WhenAppliedAsync() => Volatile.Read(ref _applyWorker);

    private async Task<RaftAppendResponse> AcceptAppendAsync(RaftAppendRequest request, CancellationToken cancellationToken)
    {
        if (request.Term < CurrentTerm)
        {
            return new RaftAppendResponse(CurrentTerm, false, _log.LastIndex);
        }
        if (request.Term > CurrentTerm || NodeState != RaftNodeState.Follower)
        {
            await StepDownAsync(request.Term, true).ConfigureAwait(false);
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
        // Only what is known to match the leader may be committed; a stale tail past the match never is.
        long commit = Math.Min(request.LeaderCommit, plan.MatchIndex);
        if (commit > CommitIndex)
        {
            Interlocked.Exchange(ref _commitIndex, commit);
        }
        return new RaftAppendResponse(CurrentTerm, true, plan.MatchIndex);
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
            _ = RunInBackgroundAsync(() => RequestVoteAsync(node, request));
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
            // Lost; the next election asks again.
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
                await StepDownAsync(response.Term, true).ConfigureAwait(false);
                return;
            }
            // A vote counts only in the term it was asked for.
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
        KickApply();
    }

    private async Task BecomeLeaderAsync()
    {
        NodeState = RaftNodeState.Leader;
        Leader = LocalNode;
        _heartbeatElapsed = 0;
        _inFlight.Clear();
        foreach (RaftNode node in _others)
        {
            _nextIndex[node.Identifier] = _log.LastIndex + 1;
            _matchIndex[node.Identifier] = 0;
        }
        // The paper's section 8: a no-op of the new term lets entries of earlier terms be committed through it.
        try
        {
            await _log.AppendAsync(new[] { new RaftLogEntry(_log.LastIndex + 1, CurrentTerm, _clock.GetUtcNow(), Array.Empty<byte>()) }).ConfigureAwait(false);
        }
        catch
        {
            // A leader without its no-op can't commit anything; step aside and let a later election try again.
            NodeState = RaftNodeState.Follower;
            Leader = null;
            _votes.Clear();
            ResetElectionTimer();
            throw;
        }
        AdvanceCommit();
        SendAppends();
    }

    private void SendAppends()
    {
        foreach (RaftNode node in _others)
        {
            SendAppend(node);
        }
    }

    /// <summary>Sends the next append to a node, unless one is already waiting for its answer: at most one is in
    /// flight per node, and the in-flight one serves as the heartbeat.</summary>
    private void SendAppend(RaftNode node)
    {
        if (_inFlight.ContainsKey(node.Identifier))
        {
            return;
        }
        long next = _nextIndex[node.Identifier];
        long previous = next - 1;
        RaftAppendRequest request = new RaftAppendRequest(CurrentTerm, LocalNode, previous, _log.TermAt(previous), _log.EntriesFrom(next, _config.MaximumEntriesPerAppend), CommitIndex);
        _inFlight[node.Identifier] = request;
        _ = RunInBackgroundAsync(() => AppendEntriesAsync(node, request));
    }

    private async Task AppendEntriesAsync(RaftNode node, RaftAppendRequest request)
    {
        RaftAppendResponse? response;
        try
        {
            response = await node.GetClient().AppendEntriesAsync(request, _stopping.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Lost; the next heartbeat sends again.
            response = null;
        }
        RaftFaultEventArgs? fault = null;
        try
        {
            await HandleAppendResponseAsync(node, request, response, reported => fault = reported).ConfigureAwait(false);
        }
        finally
        {
            if (fault != null)
            {
                Faulted?.Invoke(this, fault);
            }
            KickApply();
        }
    }

    private async Task HandleAppendResponseAsync(RaftNode node, RaftAppendRequest request, RaftAppendResponse? response, Action<RaftFaultEventArgs> report)
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_inFlight.TryGetValue(node.Identifier, out RaftAppendRequest? waiting) && ReferenceEquals(waiting, request))
            {
                _inFlight.Remove(node.Identifier);
            }
            if (_disposed || response == null)
            {
                return;
            }
            if (response.Term > CurrentTerm)
            {
                await StepDownAsync(response.Term, true).ConfigureAwait(false);
                return;
            }
            // An answer counts only in the term its request was sent in.
            if (NodeState != RaftNodeState.Leader || CurrentTerm != request.Term)
            {
                return;
            }
            RaftNodeIdentifier identifier = node.Identifier;
            if (response.Success)
            {
                long match = request.PrevLogIndex + request.Entries.Count;
                if (match > _matchIndex[identifier])
                {
                    _matchIndex[identifier] = match;
                }
                _nextIndex[identifier] = _matchIndex[identifier] + 1;
                AdvanceCommit();
                if (_nextIndex[identifier] <= _log.LastIndex)
                {
                    SendAppend(node);
                }
                return;
            }
            if (response.LastIndex < _matchIndex[identifier])
            {
                report(new RaftFaultEventArgs(RaftFaultStage.LostEntries, response.LastIndex,
                    new InvalidOperationException($"{identifier} reports its log ends at {response.LastIndex}, but it had stored entry {_matchIndex[identifier]}; sending again from its end.")));
                _matchIndex[identifier] = response.LastIndex;
            }
            long next = Math.Max(1, Math.Min(request.PrevLogIndex, response.LastIndex + 1));
            if (next < _nextIndex[identifier])
            {
                _nextIndex[identifier] = next;
                SendAppend(node);
            }
            // Otherwise next can't move: the next heartbeat tries again, rather than resending at once.
        }
        finally
        {
            _gate.Release();
        }
    }

    private void AdvanceCommit()
    {
        List<long> matches = _others.Select(node => _matchIndex[node.Identifier]).Append(_log.LastIndex).ToList();
        long commit = _replicationRules.AdvanceCommit(CommitIndex, matches, CurrentTerm, _log);
        if (commit > CommitIndex)
        {
            Interlocked.Exchange(ref _commitIndex, commit);
        }
    }

    /// <summary>Starts the apply worker on the thread pool unless it is running, so neither the lock nor the caller,
    /// such as a follower answering its leader, waits for admission or consumer code.</summary>
    private void KickApply()
    {
        if (LastApplied < CommitIndex && !_disposed && Interlocked.CompareExchange(ref _applying, 1, 0) == 0)
        {
            // Store the worker's task before it starts, so a stop that reads it always waits for this worker.
            Task<Task> worker = new Task<Task>(ApplyCommittedAsync);
            Volatile.Write(ref _applyWorker, worker.Unwrap());
            worker.Start(TaskScheduler.Default);
        }
    }

    /// <summary>Applies committed entries in order, one at a time, without holding the lock.</summary>
    private async Task ApplyCommittedAsync()
    {
        try
        {
            while (!_disposed && LastApplied < CommitIndex)
            {
                RaftLogEntry entry;
                await _gate.WaitAsync().ConfigureAwait(false);
                try
                {
                    if (_disposed)
                    {
                        return;
                    }
                    entry = _log.EntryAt(LastApplied + 1) ?? throw new InvalidOperationException($"Committed entry {LastApplied + 1} is missing.");
                }
                finally
                {
                    _gate.Release();
                }
                bool applied;
                try
                {
                    applied = !entry.IsNoOp && await _admission.CanApplyAsync(entry, _stopping.Token).ConfigureAwait(false) && _state.Validate(entry);
                    if (applied)
                    {
                        _state.Apply(entry);
                    }
                }
                catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception)
                {
                    // Nothing after this entry is applied until it succeeds; the next tick tries it again.
                    Faulted?.Invoke(this, new RaftFaultEventArgs(RaftFaultStage.Apply, entry.Index, exception));
                    return;
                }
                TaskCompletionSource<RaftProposalResult>? completion;
                await _gate.WaitAsync().ConfigureAwait(false);
                try
                {
                    Interlocked.Exchange(ref _lastApplied, entry.Index);
                    _pending.Remove(entry.Index, out completion);
                }
                finally
                {
                    _gate.Release();
                }
                completion?.TrySetResult(applied ? new RaftProposalResult.Applied(entry.Index, entry.Term) : new RaftProposalResult.NotApplied(entry.Index, entry.Term));
            }
        }
        catch (Exception exception)
        {
            Faulted?.Invoke(this, new RaftFaultEventArgs(RaftFaultStage.Background, null, exception));
            return;
        }
        finally
        {
            Volatile.Write(ref _applying, 0);
        }
        // Reached only when the worker caught up: a commit that arrived as it was finishing would otherwise wait for
        // the next tick. A fault or cancellation returns above and waits for the next tick instead of looping.
        KickApply();
    }

    private async Task RunInBackgroundAsync(Func<Task> work)
    {
        try
        {
            await work().ConfigureAwait(false);
        }
        catch (Exception exception) when (!(exception is OperationCanceledException && _stopping.IsCancellationRequested))
        {
            Faulted?.Invoke(this, new RaftFaultEventArgs(RaftFaultStage.Background, null, exception));
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task StepDownAsync(long term, bool resetTimer)
    {
        if (term > CurrentTerm)
        {
            await _log.SaveElectionAsync(new RaftLeaderElection(term, null)).ConfigureAwait(false);
            Leader = null;
        }
        if (NodeState == RaftNodeState.Leader)
        {
            FailPending(false);
        }
        NodeState = RaftNodeState.Follower;
        _votes.Clear();
        _inFlight.Clear();
        if (resetTimer)
        {
            ResetElectionTimer();
        }
    }

    /// <summary>Reports waiting proposals as lost. A committed entry is applied whatever happens to the leader, so it
    /// stays waiting unless the ring is stopping.</summary>
    private void FailPending(bool stopping)
    {
        foreach (long index in _pending.Keys.Where(index => stopping || index > CommitIndex).ToList())
        {
            _pending.Remove(index, out TaskCompletionSource<RaftProposalResult>? completion);
            completion?.TrySetResult(new RaftProposalResult.Lost(index, _log.TermAt(index)));
        }
    }

    private void ResetElectionTimer()
    {
        _electionElapsed = 0;
        _electionTimeout = _random.Next(_config.ElectionTicksMinimum, _config.ElectionTicksMaximum + 1);
    }
}
