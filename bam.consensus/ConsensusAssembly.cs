using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("bam.consensus.tests")]

namespace Bam.Consensus;

/// <summary>
/// Identifies the bam.consensus assembly, the home of the Raft port (BryanApellanes/bamtk#523).
/// </summary>
public static class ConsensusAssembly
{
    /// <summary>
    /// The assembly's name.
    /// </summary>
    public const string Name = "bam.consensus";
}
