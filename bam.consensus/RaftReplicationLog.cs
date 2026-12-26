using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;

namespace Bam.Consensus;

/// <summary>
/// Shared bookkeeping for the logs: the entries in memory, and the checks on what may be appended or removed.
/// </summary>
public abstract class RaftLogBase : IRaftReplicationLog, IDisposable
{
    private readonly List<RaftLogEntry> _entries = new List<RaftLogEntry>();
    private bool _disposed;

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
        ObjectDisposedException.ThrowIf(_disposed, this);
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
        ObjectDisposedException.ThrowIf(_disposed, this);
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
            if (entry.Payload.Length > MaximumPayloadBytes)
            {
                throw new InvalidOperationException($"Entry {entry.Index} has {entry.Payload.Length} payload bytes; this log holds at most {MaximumPayloadBytes}.");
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
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (index < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(index), index, "Entries start at 1.");
        }
        if (index > _entries.Count)
        {
            return Task.CompletedTask;
        }
        TruncateEntries(index);
        _entries.RemoveRange((int)(index - 1), _entries.Count - (int)(index - 1));
        return Task.CompletedTask;
    }

    /// <summary>Releases the log's files.</summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>The largest payload an entry may carry.</summary>
    protected virtual int MaximumPayloadBytes => int.MaxValue;

    /// <summary>Releases what the log holds.</summary>
    /// <param name="disposing">True when called from <see cref="Dispose()"/>.</param>
    protected virtual void Dispose(bool disposing)
    {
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

    /// <summary>Durably removes the entry at <paramref name="index"/> and every entry after it.</summary>
    /// <param name="index">The first index to remove; within the log.</param>
    protected abstract void TruncateEntries(long index);
}

/// <summary>
/// A log held in memory only, for tests. It forgets its term and vote when the process stops, so a node using it can
/// vote twice in a term after a restart; never use it for a real node.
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
    protected override void TruncateEntries(long index)
    {
    }
}

/// <summary>
/// The durable log: a directory holding <c>election.bin</c> and <c>entries.log</c>, both held open and locked against
/// other processes for the log's lifetime, so two nodes can never share one directory.
/// <para>
/// Every write is flushed to the disk before it returns, and nothing is renamed. The election state is written in
/// place, alternating between two checksummed slots, so a write torn by a crash leaves the previous state readable;
/// that state is still correct, because the reply that depended on the new one was never sent. Entries are appended
/// as checksummed records, each write starting at the end of the last good record, so the debris of a failed write
/// is overwritten. Removing entries shortens the file in place.
/// </para>
/// <para>
/// On opening, an incomplete final record, the only damage a crash can leave, is dropped: it was never acknowledged.
/// Any other damage stops the open with <see cref="InvalidDataException"/>, rather than lose entries that were. So
/// does election state a crash can't explain: both slots damaged, the file missing beside entries, or a stored term
/// older than the last entry's; opening with term 0 there could let the node vote twice in a term. If removing entries
/// fails part-way, the log refuses further writes until it is reopened.
/// Writes are synchronous, so a ring on a simulated network stays on one thread.
/// </para>
/// </summary>
public sealed class RaftReplicationLog : RaftLogBase
{
    private const string ElectionFile = "election.bin";
    private const string EntriesFile = "entries.log";
    private const int SlotBytes = 4096;
    private const int SlotHeaderBytes = 8 + 8 + 1 + 4;
    private const int MaximumNameBytes = 1024;
    private const int HeaderBytes = 4 + 8 + 8 + 8 + 4;
    private const int ChecksumBytes = 8;

    private readonly FileStream _election;
    private readonly FileStream _entries;
    private readonly List<long> _offsets = new List<long>();
    private readonly int _maximumPayloadBytes;
    private long _goodLength;
    private long _sequence;
    private bool _failed;

    /// <summary>
    /// Opens the log in <paramref name="directory"/>, creating it if needed, and reads back what it holds.
    /// </summary>
    /// <param name="directory">The directory.</param>
    /// <param name="maximumPayloadBytes">The largest payload an entry may carry; at least
    /// <see cref="RaftConfig.MaximumPayloadBytes"/> of the ring that uses the log.</param>
    /// <exception cref="IOException">Another log has the directory open.</exception>
    /// <exception cref="InvalidDataException">A file is damaged in a way a crash can't explain.</exception>
    public RaftReplicationLog(string directory, int maximumPayloadBytes = 1024 * 1024)
    {
        if (string.IsNullOrWhiteSpace(directory))
        {
            throw new ArgumentException("A directory is required.", nameof(directory));
        }
        if (maximumPayloadBytes < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(maximumPayloadBytes), maximumPayloadBytes, "The limit must be positive.");
        }
        _maximumPayloadBytes = maximumPayloadBytes;
        string full = Path.GetFullPath(directory);
        bool createdDirectory = !Directory.Exists(full);
        Directory.CreateDirectory(full);
        string electionPath = Path.Combine(full, ElectionFile);
        string entriesPath = Path.Combine(full, EntriesFile);
        bool createdFiles = !File.Exists(electionPath) || !File.Exists(entriesPath);
        _election = OpenLocked(electionPath, full);
        try
        {
            _entries = OpenLocked(entriesPath, full);
        }
        catch
        {
            _election.Dispose();
            throw;
        }
        try
        {
            if (_election.Length == 0)
            {
                if (_entries.Length > 0)
                {
                    throw new InvalidDataException($"{electionPath} is missing or empty beside existing entries; the node's term and vote are lost.");
                }
                _election.SetLength(2 * SlotBytes);
                _election.Flush(true);
            }
            if (createdFiles)
            {
                FlushDirectory(full);
            }
            if (createdDirectory)
            {
                FlushDirectory(Path.GetDirectoryName(full) ?? full);
            }
            RaftLeaderElection election = ReadElection(electionPath);
            List<RaftLogEntry> entries = ReadEntries(entriesPath, out bool torn);
            if (entries.Count > 0 && entries[^1].Term > election.Term)
            {
                throw new InvalidDataException($"{electionPath} holds term {election.Term}, older than entry {entries.Count}'s term {entries[^1].Term}.");
            }
            if (torn)
            {
                _entries.SetLength(_goodLength);
                _entries.Flush(true);
                DroppedTornRecord = true;
            }
            Load(election, entries);
        }
        catch
        {
            _election.Dispose();
            _entries.Dispose();
            throw;
        }
    }

    /// <summary>Whether opening found an incomplete final record and dropped it.</summary>
    public bool DroppedTornRecord { get; }

    /// <summary>For tests: make the next entry write fail with <see cref="IOException"/> after this many records are
    /// written and before the flush, as a full disk would.</summary>
    internal int? FailAfterRecords { get; set; }

    /// <summary>For tests: make the next truncation fail with <see cref="IOException"/> after the file is shortened
    /// and before the flush.</summary>
    internal bool FailNextTruncate { get; set; }

    /// <inheritdoc />
    protected override int MaximumPayloadBytes => _maximumPayloadBytes;

    /// <inheritdoc />
    protected override void WriteElection(RaftLeaderElection election)
    {
        ThrowIfFailed();
        byte[] name = election.Vote == null ? Array.Empty<byte>() : Encoding.UTF8.GetBytes(election.Vote.Candidate.Name);
        if (name.Length > MaximumNameBytes)
        {
            throw new InvalidOperationException($"A candidate's name may take at most {MaximumNameBytes} bytes.");
        }
        long sequence = _sequence + 1;
        byte[] slot = new byte[SlotBytes];
        BinaryPrimitives.WriteInt64BigEndian(slot.AsSpan(0, 8), sequence);
        BinaryPrimitives.WriteInt64BigEndian(slot.AsSpan(8, 8), election.Term);
        slot[16] = election.Vote == null ? (byte)0 : (byte)1;
        BinaryPrimitives.WriteInt32BigEndian(slot.AsSpan(17, 4), name.Length);
        name.CopyTo(slot, SlotHeaderBytes);
        int body = SlotHeaderBytes + name.Length;
        Checksum(slot.AsSpan(0, body)).CopyTo(slot, body);
        _election.Position = (sequence % 2) * SlotBytes;
        _election.Write(slot);
        _election.Flush(true);
        _sequence = sequence;
    }

    /// <inheritdoc />
    protected override void WriteEntries(IReadOnlyList<RaftLogEntry> entries)
    {
        ThrowIfFailed();
        // Start at the end of the last good record: whatever a failed write left after it is overwritten.
        _entries.SetLength(_goodLength);
        _entries.Position = _goodLength;
        List<long> offsets = new List<long>(entries.Count);
        long position = _goodLength;
        int written = 0;
        foreach (RaftLogEntry entry in entries)
        {
            if (FailAfterRecords is int failAfter && written == failAfter)
            {
                FailAfterRecords = null;
                _entries.Flush();
                throw new IOException("Simulated write failure.");
            }
            byte[] record = Record(entry);
            _entries.Write(record);
            offsets.Add(position);
            position += record.Length;
            written++;
        }
        _entries.Flush(true);
        _offsets.AddRange(offsets);
        _goodLength = position;
    }

    /// <inheritdoc />
    protected override void TruncateEntries(long index)
    {
        ThrowIfFailed();
        long length = _offsets[(int)(index - 1)];
        try
        {
            _entries.SetLength(length);
            if (FailNextTruncate)
            {
                FailNextTruncate = false;
                throw new IOException("Simulated truncation failure.");
            }
            _entries.Flush(true);
        }
        catch
        {
            // The file may already be shorter than the log in memory; a later append would leave a gap.
            _failed = true;
            throw;
        }
        _offsets.RemoveRange((int)(index - 1), _offsets.Count - (int)(index - 1));
        _goodLength = length;
    }

    /// <inheritdoc />
    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _election.Dispose();
            _entries.Dispose();
        }
    }

    private void ThrowIfFailed()
    {
        if (_failed)
        {
            throw new IOException("A truncation failed part-way; reopen the log before writing again.");
        }
    }

    private static FileStream OpenLocked(string path, string directory)
    {
        try
        {
            return new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        }
        catch (IOException exception)
        {
            throw new IOException($"{directory} is in use by another log.", exception);
        }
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

    private RaftLeaderElection ReadElection(string path)
    {
        byte[] file = ReadAll(_election);
        if (file.Length != 2 * SlotBytes)
        {
            throw new InvalidDataException($"{path} is {file.Length} bytes; expected {2 * SlotBytes}.");
        }
        RaftLeaderElection election = RaftLeaderElection.Initial;
        long best = 0;
        int blank = 0;
        for (int slot = 0; slot < 2; slot++)
        {
            ReadOnlySpan<byte> bytes = file.AsSpan(slot * SlotBytes, SlotBytes);
            if (bytes.IndexOfAnyExcept((byte)0) < 0)
            {
                blank++;
                continue;
            }
            long sequence = BinaryPrimitives.ReadInt64BigEndian(bytes[..8]);
            int nameLength = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(17, 4));
            if (sequence <= best || nameLength < 0 || nameLength > MaximumNameBytes)
            {
                continue;
            }
            int body = SlotHeaderBytes + nameLength;
            if (!Checksum(bytes[..body]).AsSpan().SequenceEqual(bytes.Slice(body, ChecksumBytes)))
            {
                continue;
            }
            long term = BinaryPrimitives.ReadInt64BigEndian(bytes.Slice(8, 8));
            RaftVote? vote = bytes[16] == 1 ? new RaftVote(term, new RaftNodeIdentifier(Encoding.UTF8.GetString(bytes.Slice(SlotHeaderBytes, nameLength)))) : null;
            election = new RaftLeaderElection(term, vote);
            best = sequence;
        }
        // One blank slot beside a damaged one is the very first write, torn; its reply was never sent. Two damaged
        // slots can't come from a crash.
        if (best == 0 && blank == 0)
        {
            throw new InvalidDataException($"{path} has no readable slot; the node's term and vote are lost.");
        }
        _sequence = best;
        return election;
    }

    private List<RaftLogEntry> ReadEntries(string path, out bool torn)
    {
        byte[] file = ReadAll(_entries);
        List<RaftLogEntry> entries = new List<RaftLogEntry>();
        int offset = 0;
        long term = 0;
        torn = false;
        while (offset < file.Length)
        {
            int remaining = file.Length - offset;
            if (remaining < HeaderBytes + ChecksumBytes)
            {
                torn = true;
                break;
            }
            int length = BinaryPrimitives.ReadInt32BigEndian(file.AsSpan(offset, 4));
            int payloadLength = BinaryPrimitives.ReadInt32BigEndian(file.AsSpan(offset + 28, 4));
            if (payloadLength < 0 || payloadLength > _maximumPayloadBytes || length != HeaderBytes + payloadLength + ChecksumBytes)
            {
                // A crash can leave zeros where a record was still being written; anything else is damage.
                if (file.AsSpan(offset).IndexOfAnyExcept((byte)0) < 0)
                {
                    torn = true;
                    break;
                }
                throw new InvalidDataException($"{path} has a damaged record header at byte {offset}.");
            }
            if (length > remaining)
            {
                torn = true;
                break;
            }
            if (!Checksum(file.AsSpan(offset, length - ChecksumBytes)).AsSpan().SequenceEqual(file.AsSpan(offset + length - ChecksumBytes, ChecksumBytes)))
            {
                if (length == remaining)
                {
                    torn = true;
                    break;
                }
                throw new InvalidDataException($"{path} has a damaged record at byte {offset}, with records after it.");
            }
            long index = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(offset + 4, 8));
            long entryTerm = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(offset + 12, 8));
            if (index != entries.Count + 1 || entryTerm < term || entryTerm < 1)
            {
                throw new InvalidDataException($"{path} has entry {index} of term {entryTerm} where entry {entries.Count + 1} belongs.");
            }
            long ticks = BinaryPrimitives.ReadInt64BigEndian(file.AsSpan(offset + 20, 8));
            entries.Add(new RaftLogEntry(index, entryTerm, new DateTimeOffset(ticks, TimeSpan.Zero), file.AsSpan(offset + HeaderBytes, payloadLength).ToArray()));
            _offsets.Add(offset);
            term = entryTerm;
            offset += length;
        }
        _goodLength = offset;
        return entries;
    }

    private static byte[] ReadAll(FileStream stream)
    {
        byte[] bytes = new byte[stream.Length];
        stream.Position = 0;
        stream.ReadExactly(bytes);
        return bytes;
    }

    private static byte[] Checksum(ReadOnlySpan<byte> bytes) => SHA256.HashData(bytes)[..ChecksumBytes];

    /// <summary>Makes a directory's entries durable, so a file just created there survives a power loss. Windows
    /// journals directory changes itself.</summary>
    private static void FlushDirectory(string directory)
    {
        if (OperatingSystem.IsWindows())
        {
            return;
        }
        int descriptor = NativeMethods.Open(directory, 0);
        if (descriptor < 0)
        {
            throw new IOException($"Couldn't open {directory} to flush it (errno {Marshal.GetLastPInvokeError()}).");
        }
        try
        {
            if (NativeMethods.Fsync(descriptor) != 0)
            {
                throw new IOException($"Couldn't flush {directory} (errno {Marshal.GetLastPInvokeError()}).");
            }
        }
        finally
        {
            NativeMethods.Close(descriptor);
        }
    }

    private static class NativeMethods
    {
        [DllImport("libc", EntryPoint = "open", SetLastError = true)]
        internal static extern int Open([MarshalAs(UnmanagedType.LPUTF8Str)] string path, int flags);

        [DllImport("libc", EntryPoint = "fsync", SetLastError = true)]
        internal static extern int Fsync(int descriptor);

        [DllImport("libc", EntryPoint = "close", SetLastError = true)]
        internal static extern int Close(int descriptor);
    }
}
