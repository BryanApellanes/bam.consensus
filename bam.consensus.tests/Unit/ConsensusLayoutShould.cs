using System.Reflection;
using System.Xml.Linq;
using Bam.Consensus.Authorization;
using Bam.Test;

namespace Bam.Consensus.Tests.Unit;

/// <summary>
/// Checks the design's layout rules: bam.consensus doesn't reference bam.consensus.authorization, and nothing here
/// references Bam.Net. Each rule is checked twice: in the built assembly, and in the project file, because the compiler
/// drops a declared reference that no code uses.
/// </summary>
[UnitTestMenu("ConsensusLayoutShould", Selector = "cls")]
public class ConsensusLayoutShould : UnitTestMenuContainer
{
    [UnitTest]
    public void KeepTheRaftAssemblyFreeOfAuthorization()
    {
        When.A<Assembly>("bam.consensus's assembly references neither bam.consensus.authorization nor Bam.Net",
            typeof(ConsensusAssembly).Assembly,
            (assembly) => AssemblyOutcome(assembly))
        .TheTest
        .ShouldPass<LayoutOutcome>((because, outcome) =>
        {
            because.ItsTrue("the assembly is bam.consensus", outcome.Name == ConsensusAssembly.Name);
            because.ItsFalse("it doesn't reference bam.consensus.authorization", outcome.References.Contains(AuthorizationAssembly.Name));
            because.ItsFalse("it doesn't reference any Bam.Net assembly", outcome.References.Any(IsBamNet));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void KeepTheAuthorizationAssemblyFreeOfBamNet()
    {
        When.A<Assembly>("bam.consensus.authorization's assembly references no Bam.Net assembly",
            typeof(AuthorizationAssembly).Assembly,
            (assembly) => AssemblyOutcome(assembly))
        .TheTest
        .ShouldPass<LayoutOutcome>((because, outcome) =>
        {
            because.ItsTrue("the assembly is bam.consensus.authorization", outcome.Name == AuthorizationAssembly.Name);
            because.ItsFalse("it doesn't reference any Bam.Net assembly", outcome.References.Any(IsBamNet));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void KeepTheRaftProjectFreeOfAuthorization()
    {
        When.A<string>("bam.consensus.csproj declares no reference to bam.consensus.authorization or Bam.Net",
            ConsensusAssembly.Name,
            (project) => ProjectOutcome(project))
        .TheTest
        .ShouldPass<LayoutOutcome>((because, outcome) =>
        {
            because.ItsTrue("the project file was found next to the tests", outcome.Name == ConsensusAssembly.Name);
            because.ItsFalse("it declares no reference to bam.consensus.authorization",
                outcome.References.Any(reference => reference.Contains(AuthorizationAssembly.Name, StringComparison.OrdinalIgnoreCase)));
            because.ItsFalse("it declares no Bam.Net reference", outcome.References.Any(IsBamNet));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    [UnitTest]
    public void KeepTheAuthorizationProjectFreeOfBamNet()
    {
        When.A<string>("bam.consensus.authorization.csproj declares no Bam.Net reference",
            AuthorizationAssembly.Name,
            (project) => ProjectOutcome(project))
        .TheTest
        .ShouldPass<LayoutOutcome>((because, outcome) =>
        {
            because.ItsTrue("the project file was found next to the tests", outcome.Name == AuthorizationAssembly.Name);
            because.ItsFalse("it declares no Bam.Net reference", outcome.References.Any(IsBamNet));
        })
        .SoBeHappy()
        .UnlessItFailed();
    }

    private static LayoutOutcome AssemblyOutcome(Assembly assembly)
    {
        return new LayoutOutcome(
            assembly.GetName().Name,
            assembly.GetReferencedAssemblies().Select(name => name.Name ?? string.Empty).ToArray());
    }

    // Reads the project file the tests project copies to layout/, and lists every Include of a ProjectReference,
    // PackageReference or Reference. A missing file gives no name, which fails the "found" assertion.
    private static LayoutOutcome ProjectOutcome(string project)
    {
        string path = Path.Combine(AppContext.BaseDirectory, "layout", project + ".csproj");
        if (!File.Exists(path))
        {
            return new LayoutOutcome(null, Array.Empty<string>());
        }

        string[] kinds = new string[] { "ProjectReference", "PackageReference", "Reference" };
        string[] references = XDocument.Load(path)
            .Descendants()
            .Where(element => kinds.Contains(element.Name.LocalName))
            .Select(element => (string?)element.Attribute("Include") ?? string.Empty)
            .ToArray();
        return new LayoutOutcome(project, references);
    }

    private static bool IsBamNet(string reference)
    {
        return reference.Replace('\\', '/').Split('/').Any(part => part.StartsWith("Bam.Net", StringComparison.OrdinalIgnoreCase));
    }

    private sealed record LayoutOutcome(string? Name, string[] References);
}
