namespace Bam.Consensus;

/// <summary>
/// What a node decides about a vote request.
/// </summary>
/// <param name="Election">The term and vote to hold afterwards.</param>
/// <param name="Granted">Whether the vote is granted.</param>
/// <param name="Changed">Whether <paramref name="Election"/> differs from the stored state and must be saved before replying.</param>
public sealed record RaftVoteDecision(RaftLeaderElection Election, bool Granted, bool Changed);

/// <summary>
/// The voting rules of the Raft paper (section 5.2 and 5.4.1), which replace the legacy ring's: one vote per term, kept
/// across restarts; a vote only for a candidate whose log is at least as up to date; and a majority of the whole ring,
/// counting the local node.
/// </summary>
public sealed class RaftElectionRules
{
    /// <summary>
    /// Whether <paramref name="votes"/> is a majority of a ring of <paramref name="ringSize"/> nodes, the local node
    /// included. The legacy ring took 51% of the other nodes, which let two leaders win with two or four nodes.
    /// </summary>
    /// <param name="votes">The votes held, the candidate's own included.</param>
    /// <param name="ringSize">The number of nodes in the ring.</param>
    /// <returns>True for more than half.</returns>
    public static bool HasMajority(int votes, int ringSize) => votes * 2 > ringSize;

    /// <summary>
    /// Whether a candidate's log is at least as up to date as the voter's: a later last term, or the same last term and
    /// at least as long.
    /// </summary>
    /// <param name="candidateLastTerm">The term of the candidate's last entry.</param>
    /// <param name="candidateLastIndex">The index of the candidate's last entry.</param>
    /// <param name="voterLastTerm">The term of the voter's last entry.</param>
    /// <param name="voterLastIndex">The index of the voter's last entry.</param>
    /// <returns>True when the candidate's log is at least as up to date.</returns>
    public static bool IsUpToDate(long candidateLastTerm, long candidateLastIndex, long voterLastTerm, long voterLastIndex)
        => candidateLastTerm > voterLastTerm || (candidateLastTerm == voterLastTerm && candidateLastIndex >= voterLastIndex);

    /// <summary>
    /// Decides a vote request.
    /// </summary>
    /// <param name="request">The request.</param>
    /// <param name="election">The voter's stored term and vote.</param>
    /// <param name="voterLastTerm">The term of the voter's last entry.</param>
    /// <param name="voterLastIndex">The index of the voter's last entry.</param>
    /// <returns>The decision, and the state to store before replying.</returns>
    public RaftVoteDecision Decide(RaftVoteRequest request, RaftLeaderElection election, long voterLastTerm, long voterLastIndex)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(election);
        if (request.Term < election.Term)
        {
            return new RaftVoteDecision(election, false, false);
        }
        RaftLeaderElection current = request.Term > election.Term ? new RaftLeaderElection(request.Term, null) : election;
        bool free = current.Vote == null || current.Vote.Candidate == request.Candidate;
        bool granted = free && IsUpToDate(request.LastLogTerm, request.LastLogIndex, voterLastTerm, voterLastIndex);
        RaftLeaderElection after = granted ? new RaftLeaderElection(current.Term, new RaftVote(current.Term, request.Candidate)) : current;
        return new RaftVoteDecision(after, granted, after != election);
    }
}

/// <summary>
/// What a follower does with an append.
/// </summary>
/// <param name="Success">Whether its log matched at the previous entry.</param>
/// <param name="TruncateFrom">The first index to remove because it conflicts, or null.</param>
/// <param name="NewEntries">The entries to append after any truncation.</param>
/// <param name="MatchIndex">The last index known to match the leader's log when <paramref name="Success"/>.</param>
public sealed record RaftAppendPlan(bool Success, long? TruncateFrom, IReadOnlyList<RaftLogEntry> NewEntries, long MatchIndex);

/// <summary>
/// The log rules of the Raft paper (section 5.3 and 5.4.2), which the legacy ring lacked: the previous-entry check,
/// removing only entries that conflict, and committing directly only entries of the leader's current term.
/// </summary>
public sealed class RaftReplicationRules
{
    /// <summary>
    /// Plans a follower's response to an append from a leader of its current term.
    /// </summary>
    /// <param name="request">The append.</param>
    /// <param name="log">The follower's log.</param>
    /// <returns>The plan. An entry the follower already holds with the same term is kept, so a repeated or delayed
    /// append never removes entries that came after it.</returns>
    public RaftAppendPlan Accept(RaftAppendRequest request, IRaftReplicationLog log)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(log);
        if (request.PrevLogIndex < 0 || request.PrevLogIndex > log.LastIndex || log.TermAt(request.PrevLogIndex) != request.PrevLogTerm)
        {
            return new RaftAppendPlan(false, null, Array.Empty<RaftLogEntry>(), 0);
        }
        long? truncateFrom = null;
        List<RaftLogEntry> newEntries = new List<RaftLogEntry>();
        long expected = request.PrevLogIndex + 1;
        foreach (RaftLogEntry entry in request.Entries)
        {
            if (entry.Index != expected)
            {
                return new RaftAppendPlan(false, null, Array.Empty<RaftLogEntry>(), 0);
            }
            expected++;
            if (truncateFrom == null && newEntries.Count == 0 && entry.Index <= log.LastIndex)
            {
                if (log.TermAt(entry.Index) == entry.Term)
                {
                    continue;
                }
                truncateFrom = entry.Index;
            }
            newEntries.Add(entry);
        }
        return new RaftAppendPlan(true, truncateFrom, newEntries, request.PrevLogIndex + request.Entries.Count);
    }

    /// <summary>
    /// The leader's new commit index: the highest index stored on a majority of the ring whose entry is from the
    /// leader's current term. Entries of earlier terms are committed only through a later one.
    /// </summary>
    /// <param name="commitIndex">The current commit index.</param>
    /// <param name="matchIndexes">The last index known stored on each node, the leader's own last index included.</param>
    /// <param name="currentTerm">The leader's term.</param>
    /// <param name="log">The leader's log.</param>
    /// <returns>The new commit index; never lower than <paramref name="commitIndex"/>.</returns>
    public long AdvanceCommit(long commitIndex, IReadOnlyList<long> matchIndexes, long currentTerm, IRaftReplicationLog log)
    {
        ArgumentNullException.ThrowIfNull(matchIndexes);
        ArgumentNullException.ThrowIfNull(log);
        for (long index = log.LastIndex; index > commitIndex; index--)
        {
            if (log.TermAt(index) != currentTerm)
            {
                // Earlier entries have earlier or equal terms; none of them can be committed directly.
                if (log.TermAt(index) < currentTerm)
                {
                    break;
                }
                continue;
            }
            int stored = matchIndexes.Count(match => match >= index);
            if (RaftElectionRules.HasMajority(stored, matchIndexes.Count))
            {
                return index;
            }
        }
        return commitIndex;
    }
}
