namespace Bam.Consensus;

/// <summary>
/// A node's durable state: its election state and its entries. Every write is durable when its task completes, and the
/// ring finishes it before replying to the message that caused it.
/// </summary>
public interface IRaftReplicationLog
{
    /// <summary>The stored term and vote.</summary>
    RaftLeaderElection Election { get; }

    /// <summary>The index of the last entry, or 0 when the log is empty.</summary>
    long LastIndex { get; }

    /// <summary>The term of the last entry, or 0 when the log is empty.</summary>
    long LastTerm { get; }

    /// <summary>
    /// The entry at <paramref name="index"/>.
    /// </summary>
    /// <param name="index">The index, from 1.</param>
    /// <returns>The entry, or null when there is none.</returns>
    RaftLogEntry? EntryAt(long index);

    /// <summary>
    /// The term of the entry at <paramref name="index"/>.
    /// </summary>
    /// <param name="index">The index; 0 means before the first entry.</param>
    /// <returns>Its term; 0 for index 0; -1 when there is no such entry.</returns>
    long TermAt(long index);

    /// <summary>
    /// Up to <paramref name="maximum"/> entries starting at <paramref name="index"/>.
    /// </summary>
    /// <param name="index">The first index.</param>
    /// <param name="maximum">The most to return.</param>
    /// <returns>The entries, in order; empty when <paramref name="index"/> is past the end.</returns>
    IReadOnlyList<RaftLogEntry> EntriesFrom(long index, int maximum);

    /// <summary>
    /// Stores the term and vote.
    /// </summary>
    /// <param name="election">The new state.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>A task that completes when the state is durable.</returns>
    Task SaveElectionAsync(RaftLeaderElection election, CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends entries at the end of the log.
    /// </summary>
    /// <param name="entries">The entries; the first must be at <see cref="LastIndex"/> + 1 and the rest follow it.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>A task that completes when the entries are durable.</returns>
    Task AppendAsync(IReadOnlyList<RaftLogEntry> entries, CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes the entry at <paramref name="index"/> and every entry after it. Only ever called for entries that
    /// aren't committed.
    /// </summary>
    /// <param name="index">The first index to remove, from 1.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>A task that completes when the removal is durable.</returns>
    Task TruncateFromAsync(long index, CancellationToken cancellationToken = default);
}

/// <summary>
/// Sends Raft messages to one other node. The signed HTTP client comes with the transport; tests use a simulated
/// network. A message that can't be delivered fails the task.
/// </summary>
public interface IRaftProtocolClient
{
    /// <summary>
    /// Asks the node for its vote.
    /// </summary>
    /// <param name="request">The request.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The node's answer.</returns>
    Task<RaftVoteResponse> RequestVoteAsync(RaftVoteRequest request, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends entries, or a heartbeat.
    /// </summary>
    /// <param name="request">The request.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    /// <returns>The node's answer.</returns>
    Task<RaftAppendResponse> AppendEntriesAsync(RaftAppendRequest request, CancellationToken cancellationToken = default);
}

/// <summary>
/// Decides whether an entry may be appended and whether it may be applied. This is where write authorization joins
/// Raft (bamtk#524); the ring asks before it appends a proposal, and every node asks again before it applies. The ring
/// never holds its lock while it asks, so a check may wait without stopping votes or heartbeats.
/// </summary>
public interface IEntryAdmission
{
    /// <summary>
    /// Whether the leader may append this proposal. A throw fails the proposal and nothing is appended.
    /// </summary>
    /// <param name="entry">The entry the leader would append. Its index is provisional: another proposal may take it
    /// while the check runs, and the entry is then appended at the next index.</param>
    /// <param name="cancellationToken">Cancels the check.</param>
    /// <returns>True to append it.</returns>
    Task<bool> CanAppendAsync(RaftLogEntry entry, CancellationToken cancellationToken = default);

    /// <summary>
    /// Whether this node may apply a committed entry. An entry refused here is recorded as refused and changes nothing,
    /// on every node alike, so the answer must depend only on the entry and on replicated state, never on the local
    /// clock or the node. The check may wait, for example for a directory version this node hasn't applied yet; nothing
    /// after the entry is applied until it answers. A throw is reported through <see cref="RaftRing.Faulted"/> and the
    /// entry is asked about again on the next tick.
    /// </summary>
    /// <param name="entry">The committed entry.</param>
    /// <param name="cancellationToken">Cancelled when the ring stops.</param>
    /// <returns>True to apply it.</returns>
    Task<bool> CanApplyAsync(RaftLogEntry entry, CancellationToken cancellationToken = default);
}

/// <summary>
/// The consumer's state and its fixed rules. Entries are applied in log order, from the first, each time a node starts,
/// so the state must be one that can be rebuilt from the log. Both methods run on one worker, outside the ring's lock,
/// never two at once. A throw from either is reported through <see cref="RaftRing.Faulted"/> and the same entry is
/// tried again on the next tick, so <see cref="Apply"/> must change all of the state or none of it.
/// </summary>
public interface IReplicatedState
{
    /// <summary>
    /// Whether the entry passes the consumer's fixed rules against the state as it is. Must give the same answer on
    /// every node for the same state.
    /// </summary>
    /// <param name="entry">The committed, admitted entry.</param>
    /// <returns>True to apply it.</returns>
    bool Validate(RaftLogEntry entry);

    /// <summary>
    /// Applies the entry.
    /// </summary>
    /// <param name="entry">The entry, which passed <see cref="Validate"/>.</param>
    void Apply(RaftLogEntry entry);
}

/// <summary>
/// One other node of the ring: its identifier and the client that reaches it. Kept from the legacy port, without its
/// self-recursive construction.
/// </summary>
public sealed class RaftNode
{
    private readonly IRaftProtocolClient _client;

    /// <summary>
    /// Creates a node.
    /// </summary>
    /// <param name="identifier">Its identifier.</param>
    /// <param name="client">The client that reaches it.</param>
    public RaftNode(RaftNodeIdentifier identifier, IRaftProtocolClient client)
    {
        Identifier = identifier ?? throw new ArgumentNullException(nameof(identifier));
        _client = client ?? throw new ArgumentNullException(nameof(client));
    }

    /// <summary>The node's identifier.</summary>
    public RaftNodeIdentifier Identifier { get; }

    /// <summary>
    /// The client that reaches the node.
    /// </summary>
    /// <returns>The client.</returns>
    public IRaftProtocolClient GetClient() => _client;
}
