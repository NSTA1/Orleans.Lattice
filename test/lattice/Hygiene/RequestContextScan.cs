using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Orleans.Lattice.Tests.Hygiene;

/// <summary>Finds every <c>RequestContext.Set</c> in a source, and the real type of each value that is put there.</summary>
internal static partial class RequestContextScan
{
    internal sealed record Found(List<(string Key, string Type, string Where)> Values, List<string> Unresolved, int Places);

    private const string ImplicitUsings = "global using System; global using System.Collections.Generic; global using System.IO; global using System.Linq; global using System.Net.Http; global using System.Threading; global using System.Threading.Tasks;";

    private const int MaxDepth = 4;

    /// <summary>The source of every package. The gate needs no build of them: what they get from each other are types of the core library.</summary>
    internal static Found OfTheSource(string root)
    {
        Found all = new([], [], 0);
        CSharpCompilation? core = null;
        var projects = Directory.GetFiles(Path.Combine(root, "src"), "*.csproj", SearchOption.AllDirectories);
        var friends = string.Concat(projects.Select(static project => $"[assembly: System.Runtime.CompilerServices.InternalsVisibleTo(\"{Path.GetFileNameWithoutExtension(project)}\")]\n"));
        foreach (var project in projects.OrderByDescending(static path => Path.GetFileName(path) == "Orleans.Lattice.csproj").ThenBy(static path => path, StringComparer.Ordinal))
        {
            var separator = Path.DirectorySeparatorChar;
            var files = Directory.GetFiles(Path.GetDirectoryName(project)!, "*.cs", SearchOption.AllDirectories).Where(file => !file.Contains($"{separator}obj{separator}") && !file.Contains($"{separator}bin{separator}")).ToArray();
            var texts = files.Select(File.ReadAllText).ToArray();
            if (core is not null && !texts.Any(static text => text.Contains("RequestContext.Set", StringComparison.Ordinal)))
                continue;
            var compilation = Compile(Path.GetFileNameWithoutExtension(project), core is null ? files.Zip(texts).Append(("Friends.cs", friends)) : files.Zip(texts), core);
            core ??= compilation;
            var found = Scan(compilation);
            all = new([.. all.Values, .. found.Values], [.. all.Unresolved, .. found.Unresolved], all.Places + found.Places);
        }

        return all;
    }

    internal static Found Of(string source) => Scan(Compile("Snippet", [("Snippet.cs", source)], core: null));

    private static CSharpCompilation Compile(string name, IEnumerable<(string Path, string Text)> files, CSharpCompilation? core)
    {
        var options = new CSharpParseOptions(LanguageVersion.Preview);
        var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Where(static path => !Path.GetFileName(path).StartsWith("Orleans.Lattice", StringComparison.Ordinal)).Select(static path => (MetadataReference)MetadataReference.CreateFromFile(path));
        return CSharpCompilation.Create(name, files.Select(file => CSharpSyntaxTree.ParseText(file.Text, options, file.Path)).Append(CSharpSyntaxTree.ParseText(ImplicitUsings, options)),
            core is null ? references : references.Append(core.ToMetadataReference()), new(OutputKind.DynamicallyLinkedLibrary, allowUnsafe: true));
    }

    private static Found Scan(CSharpCompilation compilation)
    {
        var (found, places) = (new Found([], [], 0), 0);
        var calls = compilation.SyntaxTrees.SelectMany(static tree => tree.GetRoot().DescendantNodes().OfType<InvocationExpressionSyntax>()).ToLookup(static call => NameOf(call.Expression), StringComparer.Ordinal);
        foreach (var call in calls["Set"])
        {
            if (call.Expression is not MemberAccessExpressionSyntax { Expression: var target } || !target.ToString().EndsWith("RequestContext", StringComparison.Ordinal))
                continue;
            places++;
            Resolve(call.ArgumentList.Arguments[0].Expression, call.ArgumentList.Arguments[1].Expression, call, 0);
        }

        // What puts a value back, or passes it on, is covered by the place that put it under this key first.
        var keys = found.Values.Select(static value => value.Key).ToHashSet(StringComparer.Ordinal);
        found.Unresolved.RemoveAll(place => keys.Contains(place.Split(" key ")[^1]));
        return found with { Places = places };

        void Resolve(ExpressionSyntax key, ExpressionSyntax value, SyntaxNode at, int depth)
        {
            while (value is PostfixUnaryExpressionSyntax or ParenthesizedExpressionSyntax)
                value = value is PostfixUnaryExpressionSyntax { Operand: var operand } ? operand : ((ParenthesizedExpressionSyntax)value).Expression;
            if (value.IsKind(SyntaxKind.NullLiteralExpression))
                return;
            if (value is ConditionalExpressionSyntax { WhenTrue: var one, WhenFalse: var other })
            {
                Resolve(key, one, at, depth);
                Resolve(key, other, at, depth);
                return;
            }

            var type = ModelOf(value).GetTypeInfo(value).Type;
            var isOpen = type is null or { SpecialType: SpecialType.System_Object } or ITypeParameterSymbol;
            var (keyIs, valueIs) = (ModelOf(key).GetSymbolInfo(key).Symbol, ModelOf(value).GetSymbolInfo(value).Symbol);
            var said = ModelOf(key).GetConstantValue(key) is { HasValue: true, Value: string constant } ? constant : null;
            var throughKey = said is null ? keyIs as IParameterSymbol : null;
            var throughValue = isOpen ? valueIs as IParameterSymbol : null;
            if (depth < MaxDepth && (throughKey ?? throughValue)?.ContainingSymbol is IMethodSymbol method && CallersOf(method) is { Count: > 0 } callers)
            {
                foreach (var caller in callers)
                {
                    if (ArgumentOf(caller, throughKey, key) is { } outerKey && ArgumentOf(caller, throughValue, value) is { } outerValue)
                        Resolve(outerKey, outerValue, throughValue is null ? at : caller, depth + 1);
                }

                return;
            }

            // A value that is kept boxed: what it was made of says its type.
            if (isOpen && depth < MaxDepth && valueIs is IFieldSymbol or ILocalSymbol && GivenTo(valueIs) is { Count: > 0 } given)
            {
                given.ForEach(from => Resolve(key, from, at, depth + 1));
                return;
            }

            var where = $"{Path.GetFileName(at.SyntaxTree.FilePath)}:{at.GetLocation().GetLineSpan().StartLinePosition.Line + 1}";
            if (said is null || isOpen)
                found.Unresolved.Add($"{where} value {value} key {said ?? key.ToString()}");
            else
                found.Values.Add((said, Nullable().Replace(type!.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat), string.Empty), where));
        }

        SemanticModel ModelOf(SyntaxNode node) => compilation.GetSemanticModel(node.SyntaxTree);

        List<InvocationExpressionSyntax> CallersOf(IMethodSymbol method) =>
            [.. calls[method.Name].Where(call => ModelOf(call).GetSymbolInfo(call).Symbol is IMethodSymbol to && SymbolEqualityComparer.Default.Equals(to.OriginalDefinition, method.OriginalDefinition))];

        List<ExpressionSyntax> GivenTo(ISymbol symbol)
        {
            List<ExpressionSyntax> given = [];
            foreach (var declared in symbol.DeclaringSyntaxReferences)
            {
                if (declared.GetSyntax() is VariableDeclaratorSyntax { Initializer.Value: var first })
                    given.Add(first);
                var scope = symbol is IFieldSymbol ? declared.SyntaxTree.GetRoot() : declared.GetSyntax().Ancestors().OfType<MemberDeclarationSyntax>().First();
                foreach (var tree in symbol is IFieldSymbol { DeclaredAccessibility: Accessibility.Private } field ? field.ContainingType.DeclaringSyntaxReferences.Select(static part => part.GetSyntax()) : [scope])
                    given.AddRange(tree.DescendantNodes().OfType<AssignmentExpressionSyntax>().Where(set => NameOf(set.Left) == symbol.Name && SymbolEqualityComparer.Default.Equals(ModelOf(set).GetSymbolInfo(set.Left).Symbol, symbol)).Select(static set => set.Right));
            }

            return given.Any(static from => from.ToString().Contains("RequestContext.Get(", StringComparison.Ordinal)) ? [] : given;
        }
    }

    private static ExpressionSyntax? ArgumentOf(InvocationExpressionSyntax call, IParameterSymbol? parameter, ExpressionSyntax otherwise)
    {
        if (parameter is null)
            return otherwise;
        var arguments = call.ArgumentList.Arguments;
        return arguments.FirstOrDefault(argument => argument.NameColon?.Name.Identifier.Text == parameter.Name)?.Expression ?? (parameter.Ordinal < arguments.Count ? arguments[parameter.Ordinal].Expression : null);
    }

    private static string NameOf(ExpressionSyntax expression) => expression switch
    {
        MemberAccessExpressionSyntax { Name.Identifier.Text: var name } => name,
        SimpleNameSyntax { Identifier.Text: var name } => name,
        _ => string.Empty,
    };

    [GeneratedRegex(@"\?")]
    private static partial Regex Nullable();
}
