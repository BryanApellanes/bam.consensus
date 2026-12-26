using System.Text;

namespace Bam.Consensus.Tests.Unit;

/// <summary>A vote request the test answers itself.</summary>
internal sealed record PendingVote(RaftVoteRequest Request, TaskCompletionSource<RaftVoteResponse> Answer);

/// <summary>An append the test answers itself.</summary>
internal sealed record PendingAppend(RaftAppendRequest Request, TaskCompletionSource<RaftAppendResponse> Answer);

/// <summary>
/// A client whose messages wait until the test answers them, in any order and in any term, so a test can deliver an
/// answer from an earlier term after the ring has moved on. Answers complete synchronously on the test's thread.
/// </summary>
internal sealed class ScriptedClient : IRaftProtocolClient
{
    public List<PendingVote> Votes { get; } = new List<PendingVote>();

    public List<PendingAppend> Appends { get; } = new List<PendingAppend>();

    public Task<RaftVoteResponse> RequestVoteAsync(RaftVoteRequest request, CancellationToken cancellationToken = default)
    {
        PendingVote pending = new PendingVote(request, new TaskCompletionSource<RaftVoteResponse>());
        Votes.Add(pending);
        return pending.Answer.Task;
    }

    public Task<RaftAppendResponse> AppendEntriesAsync(RaftAppendRequest request, CancellationToken cancellationToken = default)
    {
        PendingAppend pending = new PendingAppend(request, new TaskCompletionSource<RaftAppendResponse>());
        Appends.Add(pending);
        return pending.Answer.Task;
    }
}

/// <summary>Admits everything; the apply check for a payload starting with "wait" waits until <see cref="Release"/>,
/// and notes whether the ring cancelled it.</summary>
internal sealed class WaitingAdmission : IEntryAdmission
{
    private readonly TaskCompletionSource<bool> _release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ManualResetEventSlim _started = new ManualResetEventSlim(false);

    public bool Cancelled { get; private set; }

    public void Release() => _release.TrySetResult(true);

    /// <summary>Waits until the ring has asked about a "wait" entry.</summary>
    public bool WaitUntilStarted(TimeSpan timeout) => _started.Wait(timeout);

    public Task<bool> CanAppendAsync(RaftLogEntry entry, CancellationToken cancellationToken = default) => Task.FromResult(true);

    public async Task<bool> CanApplyAsync(RaftLogEntry entry, CancellationToken cancellationToken = default)
    {
        if (!Encoding.UTF8.GetString(entry.Payload).StartsWith("wait", StringComparison.Ordinal))
        {
            return true;
        }
        _started.Set();
        try
        {
            return await _release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            Cancelled = true;
            throw;
        }
    }
}

/// <summary>Records what it applies; applying a payload starting with "flaky" throws the first time.</summary>
internal sealed class FlakyState : IReplicatedState
{
    private int _failures = 1;

    public List<string> Applied { get; } = new List<string>();

    public bool Validate(RaftLogEntry entry) => true;

    public void Apply(RaftLogEntry entry)
    {
        string payload = Encoding.UTF8.GetString(entry.Payload);
        if (payload.StartsWith("flaky", StringComparison.Ordinal) && _failures-- > 0)
        {
            throw new InvalidOperationException("The consumer's store is briefly unavailable.");
        }
        Applied.Add(payload);
    }
}

/// <summary>Admits everything once <see cref="Release"/> is called; until then the append check waits.</summary>
internal sealed class HeldAppendAdmission : IEntryAdmission
{
    private readonly TaskCompletionSource<bool> _release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Release() => _release.TrySetResult(true);

    public Task<bool> CanAppendAsync(RaftLogEntry entry, CancellationToken cancellationToken = default) => _release.Task.WaitAsync(cancellationToken);

    public Task<bool> CanApplyAsync(RaftLogEntry entry, CancellationToken cancellationToken = default) => Task.FromResult(true);
}

/// <summary>Records what it applies; <see cref="Apply"/> blocks its thread until <see cref="Release"/>, as slow
/// synchronous consumer code would.</summary>
internal sealed class BlockingState : IReplicatedState
{
    private readonly ManualResetEventSlim _release = new ManualResetEventSlim(false);
    private readonly ManualResetEventSlim _entered = new ManualResetEventSlim(false);

    public List<string> Applied { get; } = new List<string>();

    public bool Finished { get; private set; }

    public void Release() => _release.Set();

    public bool WaitUntilEntered(TimeSpan timeout) => _entered.Wait(timeout);

    public bool Validate(RaftLogEntry entry) => true;

    public void Apply(RaftLogEntry entry)
    {
        _entered.Set();
        _release.Wait(TimeSpan.FromSeconds(20));
        Applied.Add(Encoding.UTF8.GetString(entry.Payload));
        Finished = true;
    }
}

/// <summary>An in-memory log whose next append fails when asked, as a full disk would.</summary>
internal sealed class FailingLog : IRaftReplicationLog
{
    private readonly InMemoryRaftReplicationLog _inner = new InMemoryRaftReplicationLog();

    public bool FailNextAppend { get; set; }

    public RaftLeaderElection Election => _inner.Election;

    public long LastIndex => _inner.LastIndex;

    public long LastTerm => _inner.LastTerm;

    public RaftLogEntry? EntryAt(long index) => _inner.EntryAt(index);

    public long TermAt(long index) => _inner.TermAt(index);

    public IReadOnlyList<RaftLogEntry> EntriesFrom(long index, int maximum) => _inner.EntriesFrom(index, maximum);

    public Task SaveElectionAsync(RaftLeaderElection election, CancellationToken cancellationToken = default) => _inner.SaveElectionAsync(election, cancellationToken);

    public Task AppendAsync(IReadOnlyList<RaftLogEntry> entries, CancellationToken cancellationToken = default)
    {
        if (FailNextAppend)
        {
            FailNextAppend = false;
            throw new IOException("The disk is full.");
        }
        return _inner.AppendAsync(entries, cancellationToken);
    }

    public Task TruncateFromAsync(long index, CancellationToken cancellationToken = default) => _inner.TruncateFromAsync(index, cancellationToken);
}

internal static class RaftTestData
{
    public static readonly RaftNodeIdentifier A = new RaftNodeIdentifier("a");
    public static readonly RaftNodeIdentifier B = new RaftNodeIdentifier("b");
    public static readonly RaftNodeIdentifier C = new RaftNodeIdentifier("c");

    public static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    public static RaftLogEntry Entry(long index, long term, string payload = "p") => new RaftLogEntry(index, term, DateTimeOffset.UnixEpoch, Bytes(payload));

    /// <summary>A one-node ring, which leads after enough ticks.</summary>
    public static RaftRing LoneRing(IEntryAdmission admission, IReplicatedState state)
        => new RaftRing(A, Array.Empty<RaftNode>(), new InMemoryRaftReplicationLog(), admission, state, new RaftConfig(), TimeProvider.System, new Random(7));

    /// <summary>A ring of a, b and c seen from a, with b and c answered by the test.</summary>
    public static RaftRing ScriptedRing(ScriptedClient b, ScriptedClient c, IRaftReplicationLog log, IReplicatedState state)
        => new RaftRing(A, new[] { new RaftNode(B, b), new RaftNode(C, c) }, log, new ScriptedAdmission(), state, new RaftConfig(), TimeProvider.System, new Random(7));

    /// <summary>Waits for the ring's apply worker to finish, so the ring's lock is free and a scripted answer that
    /// follows is handled on the test's thread before the call returns.</summary>
    public static void Settle(RaftRing ring)
    {
        if (!ring.WhenAppliedAsync().Wait(TimeSpan.FromSeconds(5)))
        {
            throw new InvalidOperationException("The apply worker didn't finish.");
        }
    }

    /// <summary>Waits, by wall clock, for work finishing on another thread.</summary>
    public static bool WaitFor(Func<bool> done) => SpinWait.SpinUntil(done, TimeSpan.FromSeconds(5));

    public static void TickUntil(RaftRing ring, Func<bool> done, int maximum = 100)
    {
        for (int tick = 0; tick < maximum && !done(); tick++)
        {
            ring.TickAsync().GetAwaiter().GetResult();
        }
        if (!done())
        {
            throw new InvalidOperationException($"Not reached after {maximum} ticks.");
        }
    }
}
