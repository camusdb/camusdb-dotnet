/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace CamusDB.Client.Tests;

/// <summary>
/// Compiles a test source against the assemblies of this test run (the runtime, CamusDB.Client, EF Core,
/// Dapper) and runs one analyzer on it. The source marks each expected diagnostic: <c>[|code|]</c> for the
/// analyzer's diagnostic, <c>{|ID:code|}</c> for a given ID. The source must compile without errors.
/// Needs no server and no network.
/// </summary>
internal static class AnalyzerVerifier
{
    private const string TestPath = "Test0.cs";

    private static readonly Lazy<ImmutableArray<MetadataReference>> References = new(LoadReferences);

    private static readonly CSharpParseOptions ParseOptions = new(LanguageVersion.Latest);

    /// <summary>The using directives that every test source starts with.</summary>
    private const string Usings = """
        using System;
        using System.Collections.Generic;
        using System.Data;
        using System.Data.Common;
        using System.Linq;
        using System.Net.Http;
        using System.Threading;
        using System.Threading.Tasks;
        using CamusDB.Client;
        using Microsoft.EntityFrameworkCore;
        using Microsoft.EntityFrameworkCore.Storage;

        """;

    /// <summary>
    /// A connection type of another provider, for tests where CamusDB is not the only provider. The analyzers
    /// find it by name.
    /// </summary>
    public const string OtherProvider = """
        namespace Npgsql
        {
            public abstract class NpgsqlConnection : System.Data.Common.DbConnection { }
        }
        """;

    /// <summary>
    /// The SQLite connection type, as a package such as Kommander brings it as a transitive dependency: the
    /// project references it but does not use it.
    /// </summary>
    public const string Sqlite = """
        namespace Microsoft.Data.Sqlite
        {
            public abstract class SqliteConnection : System.Data.Common.DbConnection { }
        }
        """;

    /// <summary>The ADO.NET connection type of ClickHouse.Client.</summary>
    public const string ClickHouse = """
        namespace ClickHouse.Client.ADO
        {
            public abstract class ClickHouseConnection : System.Data.Common.DbConnection { }
        }
        """;

    public static async Task<ImmutableArray<Diagnostic>> VerifyAsync(
        DiagnosticAnalyzer analyzer,
        string markup,
        IReadOnlyDictionary<string, string>? options = null,
        params string[] additionalSources)
    {
        (string source, List<(TextSpan Span, string? Id)> marked) = ParseMarkup(Usings + markup);

        List<SyntaxTree> trees = [CSharpSyntaxTree.ParseText(source, ParseOptions, TestPath)];
        for (int i = 0; i < additionalSources.Length; i++)
            trees.Add(CSharpSyntaxTree.ParseText(additionalSources[i], ParseOptions, $"Extra{i}.cs"));

        CSharpCompilation compilation = CSharpCompilation.Create(
            "AnalyzerTest",
            trees,
            References.Value,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Disable));

        List<Diagnostic> errors = compilation.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToList();
        Assert.True(errors.Count == 0, "The test source does not compile:\n" + string.Join("\n", errors));

        List<Exception> failures = [];
        AnalyzerOptions analyzerOptions = new([], new TestOptionsProvider(options));
        CompilationWithAnalyzers withAnalyzers = compilation.WithAnalyzers(
            [analyzer],
            new CompilationWithAnalyzersOptions(analyzerOptions, (exception, _, _) => failures.Add(exception), concurrentAnalysis: true, logAnalyzerExecutionTime: false));

        ImmutableArray<Diagnostic> diagnostics = await withAnalyzers.GetAnalyzerDiagnosticsAsync();
        Assert.True(failures.Count == 0, "The analyzer threw:\n" + string.Join("\n", failures));

        string defaultId = analyzer.SupportedDiagnostics[0].Id;

        List<string> expected = marked
            .Select(m => Describe(TestPath, m.Span, m.Id ?? defaultId))
            .OrderBy(s => s, StringComparer.Ordinal)
            .ToList();

        List<string> actual = diagnostics
            .Select(d => Describe(d.Location.SourceTree?.FilePath ?? "", d.Location.SourceSpan, d.Id))
            .OrderBy(s => s, StringComparer.Ordinal)
            .ToList();

        if (!expected.SequenceEqual(actual))
        {
            StringBuilder message = new();
            message.AppendLine("Expected:");
            foreach (string line in expected)
                message.AppendLine("  " + line);
            message.AppendLine("Actual:");
            foreach (Diagnostic diagnostic in diagnostics)
            {
                string text = diagnostic.Location.SourceTree?.GetText().ToString(diagnostic.Location.SourceSpan) ?? "";
                message.AppendLine($"  {Describe(diagnostic.Location.SourceTree?.FilePath ?? "", diagnostic.Location.SourceSpan, diagnostic.Id)} '{text}': {diagnostic.GetMessage()}");
            }

            Assert.Fail(message.ToString());
        }

        return diagnostics;
    }

    private static string Describe(string path, TextSpan span, string id) => $"{id} {path} {span}";

    private static (string Source, List<(TextSpan Span, string? Id)> Marked) ParseMarkup(string markup)
    {
        StringBuilder source = new();
        List<(TextSpan, string?)> marked = [];
        Stack<(int Start, string? Id)> open = new();

        int i = 0;
        while (i < markup.Length)
        {
            if (string.CompareOrdinal(markup, i, "[|", 0, 2) == 0)
            {
                open.Push((source.Length, null));
                i += 2;
            }
            else if (string.CompareOrdinal(markup, i, "{|", 0, 2) == 0)
            {
                int colon = markup.IndexOf(':', i);
                open.Push((source.Length, markup.Substring(i + 2, colon - i - 2)));
                i = colon + 1;
            }
            else if (string.CompareOrdinal(markup, i, "|]", 0, 2) == 0 || string.CompareOrdinal(markup, i, "|}", 0, 2) == 0)
            {
                (int start, string? id) = open.Pop();
                marked.Add((TextSpan.FromBounds(start, source.Length), id));
                i += 2;
            }
            else
            {
                source.Append(markup[i]);
                i++;
            }
        }

        Assert.True(open.Count == 0, "The markup has a marker that does not close.");
        return (source.ToString(), marked);
    }

    // The runtime of this test run, plus the assemblies of CamusDB, EF Core and Dapper.
    private static ImmutableArray<MetadataReference> LoadReferences()
    {
        HashSet<string> paths = new(StringComparer.OrdinalIgnoreCase);

        string trusted = (string?)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? "";
        foreach (string path in trusted.Split(Path.PathSeparator))
        {
            if (path.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
                paths.Add(path);
        }

        foreach (Type type in new[]
        {
            typeof(CamusConnection),
            typeof(Microsoft.EntityFrameworkCore.DbContext),
            typeof(Microsoft.EntityFrameworkCore.RelationalDatabaseFacadeExtensions),
            typeof(global::Dapper.SqlMapper),
            typeof(System.Transactions.TransactionScope),
            typeof(System.Net.Http.Json.HttpClientJsonExtensions),
        })
        {
            paths.Add(type.Assembly.Location);
        }

        return paths
            .Where(File.Exists)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToImmutableArray();
    }

    private sealed class TestOptionsProvider(IReadOnlyDictionary<string, string>? values) : AnalyzerConfigOptionsProvider
    {
        private readonly TestOptions options = new(values);

        public override AnalyzerConfigOptions GlobalOptions => options;

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => options;

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => options;
    }

    private sealed class TestOptions(IReadOnlyDictionary<string, string>? values) : AnalyzerConfigOptions
    {
        public override bool TryGetValue(string key, [NotNullWhen(true)] out string? value)
        {
            if (values is not null && values.TryGetValue(key, out string? found))
            {
                value = found;
                return true;
            }

            value = null;
            return false;
        }
    }
}
