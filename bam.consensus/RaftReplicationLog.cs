using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace Bam.Consensus;

/// <summary>
/// Shared bookkeeping for the logs: the entries in memory, and the checks on what may be appended or removed.
/// </summary>
public abstract class RaftLogBase : IRaftReplicationLog
{
    private readonly List<RaftLogEntry> _entries = new List<RaftLogEntry>();

    /// <inheritdoc />
    public RaftLeaderElection Election { get; private set; } = RaftLeaderElection.Initial;

    /// <inheritdoc />
    public long LastIndex => _entries.Count;

    /// <inheritdoc />
    public long LastTerm => _entries.Count == 0 ? 0 : _entries[^1].Term;

    /// <inheritdoc />
    public RaftLogEntry? EntryAt(long index) => index >= 1 && index <= _entries.Count ? _entries[(int)(index - 1)] : null;

    /// <inheritdoc />
    public long TermAt(long index) => index == 0 ? 0 : EntryAt(index)?.Term ?? -1;

    /// <inheritdoc />
    public IReadOnlyList<RaftLogEntry> EntriesFrom(long index, int maximum)
    {
        if (index < 1 || index > _entries.Count || maximum < 1)
        {
            return Array.Empty<RaftLogEntry>();
        }
        int start = (int)(index - 1);
        return _entries.GetRange(start, Math.Min(maximum, _entries.Count - start));
    }

    /// <inheritdoc />
    public Task SaveElectionAsync(RaftLeaderElection election, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(election);
        cancellationToken.ThrowIfCancellationRequested();
        if (election.Term < Election.Term)
        {
            throw new InvalidOperationException($"The term can't go back from {Election.Term} to {election.Term}.");
        }
        if (election.Vote != null && election.Vote.Term != election.Term)
        {
            throw new InvalidOperationException("A stored vote must be for the stored term.");
        }
        WriteElection(election);
        Election = election;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task AppendAsync(IReadOnlyList<RaftLogEntry> entries, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();
        if (entries.Count == 0)
        {
            return Task.CompletedTask;
        }
        long expected = LastIndex + 1;
        long term = LastTerm;
        foreach (RaftLogEntry entry in entries)
        {
            if (entry == null || entry.Index != expected++ || entry.Term < term || entry.Term < 1 || entry.Payload == null)
            {
                throw new InvalidOperationException("Entries must follow the log in order, with terms that never go back.");
            }
            term = entry.Term;
        }
        WriteEntries(entries);
        _entries.AddRange(entries);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task TruncateFromAsync(long index, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (index < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(index), index, "Entries start at 1.");
        }
        if (index > _entries.Count)
        {
            return Task.CompletedTask;
        }
        List<RaftLogEntry> kept = _entries.GetRange(0, (int)(index - 1));
        RewriteEntries(kept);
        _entries.RemoveRange((int)(index - 1), _entries.Count - (int)(index - 1));
        return Task.CompletedTask;
    }

    /// <summary>Loads state read back from storage, before the log is used.</summary>
    /// <param name="election">The stored election state.</param>
    /// <param name="entries">The stored entries.</param>
    protected void Load(RaftLeaderElection election, IEnumerable<RaftLogEntry> entries)
    {
        Election = election;
        _entries.Clear();
        _entries.AddRange(entries);
    }

    /// <summary>Makes the election state durable.</summary>
    /// <param name="election">The state.</param>
    protected abstract void WriteElection(RaftLeaderElection election);

    /// <summary>Makes appended entries durable.</summary>
    /// <param name="entries">The entries, already checked.</param>
    protected abstract void WriteEntries(IReadOnlyList<RaftLogEntry> entries);

    /// <summary>Makes a truncated log durable.</summary>
    /// <param name="kept">Every entry that remains.</param>
    protected abstract void RewriteEntries(IReadOnlyList<RaftLogEntry> kept);
}

/// <summary>
/// A log held in memory only: for tests, and for a node whose state is rebuilt elsewhere. Nothing survives a restart.
/// </summary>
public sealed class InMemoryRaftReplicationLog : RaftLogBase
{
    /// <inheritdoc />
    protected override void WriteElection(RaftLeaderElection election)
    {
    }

    /// <inheritdoc />
    protected override void WriteEntries(IReadOnlyList<RaftLogEntry> entries)
    {
    }

    /// <inheritdoc />
    protected override void RewriteEntries(IReadOnlyList<RaftLogEntry> kept)
    {
    }
}

/// <summary>
/// The durable log: a directory holding <c>election.bin</c> and <c>entries.log</c>. Every write is flushed to the disk
/// before it returns. The election state is replaced through a temporary file. Each entry record carries a checksum, so
/// a record torn by a crash is found and dropped on the next open; it was never acknowledged, because acknowledgement
/// waits for the flush. Writes are synchronous, so a ring on a simulated network stays on one thread.
/// </summary>
public sealed class RaftReplicationLog : RaftLogBase
{
    private const string ElectionFile = "election.bin";
    private const string EntriesFile = "entries.log";
    private const int HeaderBytes = 4 + 8 + 8 + 8 + 4;
    private const int ChecksumBytes = 8;

    private readonly string _directory;

    /// <summary>
    /// Opens the log in <paramref name="directory"/>, creating it if needed, and reads back what it holds.
    /// </summary>
    /// <param name="directory">The directory.</param>
    /// <param name="maximumPayloadBytes">The largest payload a record may hold; a larger one is treated as torn.</param>
    /// <exception cref="InvalidDataException">The election file is corrupt.</exception>
    public RaftReplicationLog(string directory, int maximumPayloadBytes = 1024 * 1024)
    {
        if (string.IsNullOrWhiteSpace(directory))
        {
            throw new ArgumentException("A directory is required.", nameof(directory));
        }
        _directory = directory;
        MaximumPayloadBytes = maximumPayloadBytes;
        Directory.CreateDirectory(directory);
        Load(ReadElection(), ReadEntries(out long goodLength));
        string entries = Path.Combine(directory, EntriesFile);
        if (File.Exists(entries) && new FileInfo(entries).Length != goodLength)
        {
            using FileStream stream = new FileStream(entries, FileMode.Open, FileAccess.Write, FileShare.None);
            stream.SetLength(goodLength);
            stream.Flush(true);
            DroppedTornRecord = true;
        }
    }

    /// <summary>The largest payload a record may hold.</summary>
    public int MaximumPayloadBytes { get; }

    /// <summary>Whether opening found a torn record at the end and dropped it.</summary>
    public bool DroppedTornRecord { get; }

    /// <inheritdoc />
    protected override void WriteElection(RaftLeaderElection election)
    {
        byte[] name = election.Vote == null ? Array.Empty<byte>() : Encoding.UTF8.GetBytes(election.Vote.Candidate.Name);
        byte[] body = new byte[8 + 1 + 4 + name.Length];
        BinaryPrimitives.WriteInt64BigEndian(body.AsSpan(0, 8), election.Term);
        body[8] = election.Vote == null ? (byte)0 : (byte)1;
        BinaryPrimitives.WriteInt32BigEndian(body.AsSpan(9, 4), name.Length);
        name.CopyTo(body, 13);
        byte[] file = body.Concat(Checksum(body)).ToArray();
        string target = Path.Combine(_directory, ElectionFile);
        string temporary = target + ".tmp";
        using (FileStream stream = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            stream.Write(file);
            stream.Flush(true);
        }
        File.Move(temporary, target, true);
    }

    /// <inheritdoc />
    protected override void WriteEntries(IReadOnlyList<RaftLogEntry> entries)
    {
        using FileStream stream = new FileStream(Path.Combine(_directory, EntriesFile), FileMode.Append, FileAccess.Write, FileShare.None);
        foreach (RaftLogEntry entry in entries)
        {
            stream.Write(Record(entry));
        }
        stream.Flush(true);
    }

    /// <inheritdoc />
    protected override void RewriteEntries(IReadOnlyList<RaftLogEntry> kept)
    {
        string target = Path.Combine(_directory, EntriesFile);
        string temporary = target + ".tmp";
        using (FileStream stream = new FileStream(temporary, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            foreach (RaftLogEntry entry in kept)
            {
                stream.Write(Record(entry));
            }
            stream.Flush(true);
        }
        File.Move(temporary, target, true);
    }

    private static byte[] Record(RaftLogEntry entry)
    {
        byte[] record = new byte[HeaderBytes + entry.Payload.Length + ChecksumBytes];
        BinaryPrimitives.WriteInt32BigEndian(record.AsSpan(0, 4), record.Length);
        BinaryPrimitives.WriteInt64BigEndian(record.AsSpan(4, 8), entry.Index);
        BinaryPrimitives.WriteInt64BigEndian(record.AsSpan(12, 8), entry.Term);
        BinaryPrimitives.WriteInt64BigEndian(record.AsSpan(20, 8), entry.LeaderTime.UtcTicks);
        BinaryPrimitives.WriteInt32BigEndian(record.AsSpan(28, 4), entry.Payload.Length);
        entry.Payload.CopyTo(record, HeaderBytes);
        Checksum(record.AsSpan(0, record.Length - ChecksumBytes)).CopyTo(record, record.Length - ChecksumBytes);
        return record;
    }

    private RaftLeaderElection ReadElection()
    {
        string path = Path.Combine(_directory, ElectionFile);
        if (!File.Exists(path))
        {
            return RaftLeaderElection.Initial;
        }
        byte[] file = File.ReadAllBytes(path);
        if (file.Length < 13 + ChecksumBytes || !Checksum(file.AsSpan(0, file.Length - ChecksumBytes)).AsSpan().SequenceEqual(file.AsSpan(file.Length - ChecksumBytes)))
        {
            throw new InvalidDataException($"{path} is corrupt.");
        }
        long term = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(0, 8));
        int nameLength = BinaryPrimitives.ReadInt32BigEndian(file.AsSpan(9, 4));
        if (nameLength < 0 || 13 + nameLength + ChecksumBytes != file.Length)
        {
            throw new InvalidDataException($"{path} is corrupt.");
        }
        RaftVote? vote = file[8] == 1 ? new RaftVote(term, new RaftNodeIdentifier(Encoding.UTF8.GetString(file, 13, nameLength))) : null;
        return new RaftLeaderElection(term, vote);
    }

    private List<RaftLogEntry> ReadEntries(out long goodLength)
    {
        List<RaftLogEntry> entries = new List<RaftLogEntry>();
        goodLength = 0;
        string path = Path.Combine(_directory, EntriesFile);
        if (!File.Exists(path))
        {
            return entries;
        }
        byte[] file = File.ReadAllBytes(path);
        int offset = 0;
        long term = 0;
        while (offset + HeaderBytes + ChecksumBytes <= file.Length)
        {
            int length = BinaryPrimitives.ReadInt32BigEndian(file.AsSpan(offset, 4));
            int payloadLength = BinaryPrimitives.ReadInt32BigEndian(file.AsSpan(offset + 28, 4));
            if (payloadLength < 0 || payloadLength > MaximumPayloadBytes || length != HeaderBytes + payloadLength + ChecksumBytes || offset + length > file.Length)
            {
                break;
            }
            ReadOnlySpan<byte> body = file.AsSpan(offset, length - ChecksumBytes);
            if (!Checksum(body).AsSpan().SequenceEqual(file.AsSpan(offset + length - ChecksumBytes, ChecksumBytes)))
            {
                break;
            }
            long index = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(offset + 4, 8));
            long entryTerm = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(offset + 12, 8));
            if (index != entries.Count + 1 || entryTerm < term || entryTerm < 1)
            {
                break;
            }
            long ticks = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(offset + 20, 8));
            entries.Add(new RaftLogEntry(index, entryTerm, new DateTimeOffset(ticks, TimeSpan.Zero), file.AsSpan(offset + HeaderBytes, payloadLength).ToArray()));
            term = entryTerm;
            offset += length;
        }
        goodLength = offset;
        return entries;
    }

    private static byte[] Checksum(ReadOnlySpan<byte> bytes) => SHA256.HashData(bytes)[..ChecksumBytes];
}
