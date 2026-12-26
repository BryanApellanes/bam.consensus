using System.Reflection;
using Bam.Consensus.Authorization;
using Bam.Test;

namespace Bam.Consensus.Tests.Unit;

[UnitTestMenu("ConsensusLayoutShould", Selector = "cls")]
public class ConsensusLayoutShould : UnitTestMenuContainer
{
    [UnitTest]
    public void KeepTheRaftFreeOfAuthorization()
    {
        When.A<Assembly>("bam.consensus references neither bam.consensus.authorization nor Bam.Net",
            typeof(ConsensusAssembly).Assembly,
            (assembly) => new LayoutOutcome(
                assembly.GetName().Name,
                assembly.GetReferencedAssemblies().Select(name => name.Name ?? string.Empty).ToArray()))
        .TheTest
        .ShouldPass<LayoutOutcome>((because, outcome) =>
        {
            because.ItsTrue("the assembly is bam.consensus", outcome.Name == ConsensusAssembly.Name);
            because.ItsFalse("it doesn't reference bam.consensus.authorization", outcome.References.Contains(AuthorizationAssembly.Name));
            because.ItsFalse("it doesn't reference any Bam.Net assembly", outcome.References.Any(name => name.StartsWith("Bam.Net", StringComparison.OrdinalIgnoreCase)));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void KeepAuthorizationFreeOfBamNet()
    {
        When.A<Assembly>("bam.consensus.authorization references no Bam.Net assembly",
            typeof(AuthorizationAssembly).Assembly,
            (assembly) => new LayoutOutcome(
                assembly.GetName().Name,
                assembly.GetReferencedAssemblies().Select(name => name.Name ?? string.Empty).ToArray()))
        .TheTest
        .ShouldPass<LayoutOutcome>((because, outcome) =>
        {
            because.ItsTrue("the assembly is bam.consensus.authorization", outcome.Name == AuthorizationAssembly.Name);
            because.ItsFalse("it doesn't reference any Bam.Net assembly", outcome.References.Any(name => name.StartsWith("Bam.Net", StringComparison.OrdinalIgnoreCase)));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private sealed record LayoutOutcome(string? Name, string[] References);
}
