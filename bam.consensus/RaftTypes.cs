namespace Bam.Consensus;

/// <summary>
/// Names one node of a ring. Kept from the legacy port; the transport maps the name to an address and an actor.
/// </summary>
public sealed record RaftNodeIdentifier
{
    /// <summary>
    /// Creates an identifier.
    /// </summary>
    /// <param name="name">The node's name: not blank, at most 256 characters.</param>
    /// <exception cref="ArgumentException">The name is blank or too long.</exception>
    public RaftNodeIdentifier(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Length > MaximumNameLength)
        {
            throw new ArgumentException($"A node name must be 1 to {MaximumNameLength} characters and not blank.", nameof(name));
        }
        Name = name;
    }

    /// <summary>The longest name allowed.</summary>
    public const int MaximumNameLength = 256;

    /// <summary>The node's name.</summary>
    public string Name { get; }

    /// <inheritdoc />
    public override string ToString() => Name;
}

/// <summary>
/// What a node is doing in its current term.
/// </summary>
public enum RaftNodeState
{
    /// <summary>Accepting entries from a leader, or waiting for one.</summary>
    Follower = 1,

    /// <summary>Asking for votes to become leader.</summary>
    Candidate = 2,

    /// <summary>Accepting proposals and replicating them.</summary>
    Leader = 3,
}

/// <summary>
/// The two messages of the Raft paper.
/// </summary>
public enum RaftRequestType
{
    /// <summary>A candidate asks for a vote.</summary>
    RequestVote = 1,

    /// <summary>A leader sends entries, or a heartbeat with none.</summary>
    AppendEntries = 2,
}

/// <summary>
/// A ring's timing and limits. Time is counted in ticks, so the rules can be tested on a simulated clock; a running
/// ring ticks every <see cref="TickInterval"/>.
/// </summary>
public sealed class RaftConfig
{
    /// <summary>The shortest election timeout, in ticks. Each node picks a random timeout in the range each time.</summary>
    public int ElectionTicksMinimum { get; init; } = 10;

    /// <summary>The longest election timeout, in ticks.</summary>
    public int ElectionTicksMaximum { get; init; } = 20;

    /// <summary>How often a leader sends a heartbeat, in ticks. Must be well below the election timeout.</summary>
    public int HeartbeatTicks { get; init; } = 2;

    /// <summary>How long one tick is when the ring runs on a real clock.</summary>
    public TimeSpan TickInterval { get; init; } = TimeSpan.FromMilliseconds(50);

    /// <summary>The most entries one append message carries.</summary>
    public int MaximumEntriesPerAppend { get; init; } = 64;

    /// <summary>The largest payload one entry may hold, in bytes.</summary>
    public int MaximumPayloadBytes { get; init; } = 1024 * 1024;

    /// <summary>
    /// Checks the settings.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">A setting is out of range.</exception>
    public void Validate()
    {
        if (HeartbeatTicks < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(HeartbeatTicks), HeartbeatTicks, "Must be at least 1.");
        }
        if (ElectionTicksMinimum <= HeartbeatTicks * 2)
        {
            throw new ArgumentOutOfRangeException(nameof(ElectionTicksMinimum), ElectionTicksMinimum, "Must be more than twice the heartbeat, so a live leader isn't replaced.");
        }
        if (ElectionTicksMaximum < ElectionTicksMinimum)
        {
            throw new ArgumentOutOfRangeException(nameof(ElectionTicksMaximum), ElectionTicksMaximum, "Must be at least the minimum.");
        }
        if (TickInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(TickInterval), TickInterval, "Must be positive.");
        }
        if (MaximumEntriesPerAppend < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(MaximumEntriesPerAppend), MaximumEntriesPerAppend, "Must be at least 1.");
        }
        if (MaximumPayloadBytes < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(MaximumPayloadBytes), MaximumPayloadBytes, "Must be at least 1.");
        }
    }
}

/// <summary>
/// One entry of the replicated log: one whole operation, at a position and term. Unlike the legacy entry, which held
/// one property of an object, an entry is applied whole or not at all.
/// </summary>
/// <param name="Index">Its position, from 1.</param>
/// <param name="Term">The term of the leader that created it.</param>
/// <param name="LeaderTime">When that leader created it. Informational: the rules never read the clock.</param>
/// <param name="Payload">The operation. Empty only for the no-op a new leader appends.</param>
/// <remarks>Record equality compares <paramref name="Payload"/> by reference.</remarks>
public sealed record RaftLogEntry(long Index, long Term, DateTimeOffset LeaderTime, byte[] Payload)
{
    /// <summary>Whether this is the no-op a new leader appends to commit the entries of earlier terms.</summary>
    public bool IsNoOp => Payload.Length == 0;
}

/// <summary>
/// The vote a node has cast, stored before it is sent.
/// </summary>
/// <param name="Term">The term it was cast in.</param>
/// <param name="Candidate">Who it went to.</param>
public sealed record RaftVote(long Term, RaftNodeIdentifier Candidate);

/// <summary>
/// A node's durable election state: its current term and the vote it cast in that term, if any. Stored before any
/// message that depends on it is sent, so a restarted node never votes twice in a term.
/// </summary>
/// <param name="Term">The current term.</param>
/// <param name="Vote">The vote cast in <paramref name="Term"/>, or null.</param>
public sealed record RaftLeaderElection(long Term, RaftVote? Vote)
{
    /// <summary>The state of a node that has never run: term 0, no vote.</summary>
    public static RaftLeaderElection Initial { get; } = new RaftLeaderElection(0, null);
}
