namespace Bam.Consensus;

/// <summary>
/// A candidate's request for a vote (the paper's RequestVote arguments).
/// </summary>
/// <param name="Term">The candidate's term.</param>
/// <param name="Candidate">The candidate.</param>
/// <param name="LastLogIndex">The index of the candidate's last entry.</param>
/// <param name="LastLogTerm">The term of the candidate's last entry.</param>
public sealed record RaftVoteRequest(long Term, RaftNodeIdentifier Candidate, long LastLogIndex, long LastLogTerm)
{
    /// <summary>Which message this is.</summary>
    public RaftRequestType RequestType => RaftRequestType.RequestVote;
}

/// <summary>
/// The answer to a vote request.
/// </summary>
/// <param name="Term">The voter's term, for the candidate to update itself.</param>
/// <param name="Granted">Whether the vote was granted.</param>
public sealed record RaftVoteResponse(long Term, bool Granted);

/// <summary>
/// A leader's entries, or a heartbeat with none (the paper's AppendEntries arguments).
/// </summary>
/// <param name="Term">The leader's term.</param>
/// <param name="Leader">The leader, so followers can redirect proposals.</param>
/// <param name="PrevLogIndex">The index of the entry just before <paramref name="Entries"/>.</param>
/// <param name="PrevLogTerm">That entry's term.</param>
/// <param name="Entries">The entries to store, in order; empty for a heartbeat.</param>
/// <param name="LeaderCommit">The leader's commit index.</param>
public sealed record RaftAppendRequest(long Term, RaftNodeIdentifier Leader, long PrevLogIndex, long PrevLogTerm, IReadOnlyList<RaftLogEntry> Entries, long LeaderCommit)
{
    /// <summary>Which message this is.</summary>
    public RaftRequestType RequestType => RaftRequestType.AppendEntries;
}

/// <summary>
/// The answer to an append.
/// </summary>
/// <param name="Term">The follower's term, for the leader to update itself.</param>
/// <param name="Success">Whether the follower's log matched at the previous entry and now holds the entries.</param>
/// <param name="LastIndex">The index of the follower's last entry, so a leader whose append failed can back up faster.</param>
public sealed record RaftAppendResponse(long Term, bool Success, long LastIndex);
