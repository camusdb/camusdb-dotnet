/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace CamusDB.Analyzers;

/// <summary>
/// CAMUS005: a constant <see cref="System.Data.IsolationLevel"/> that CamusConnection refuses, passed to a
/// method that begins a transaction.
///
/// <para>The call is checked when its receiver is a <c>CamusConnection</c>. A receiver typed as
/// <c>DbConnection</c> or <c>IDbConnection</c>, and the EF Core methods (<c>Database.BeginTransaction</c>,
/// <c>ExecuteInTransaction</c>), are checked only when CamusDB is the only provider
/// (<see cref="KnownSymbols.CamusIsOnlyProvider(Microsoft.CodeAnalysis.Diagnostics.AnalyzerConfigOptions)"/>):
/// with another provider the connection can be of that provider.</para>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class UnsupportedIsolationLevelAnalyzer : DiagnosticAnalyzer
{
    private static readonly ImmutableHashSet<string> SupportedLevels =
        ImmutableHashSet.Create(StringComparer.Ordinal, "Unspecified", "ReadCommitted", "Serializable", "Snapshot");

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Descriptors.UnsupportedIsolationLevel);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);

        context.RegisterCompilationStartAction(start =>
        {
            KnownSymbols known = KnownSymbols.Create(start.Compilation);
            if (!known.HasCamus || known.IsolationLevel is null)
                return;

            start.RegisterOperationAction(operationContext => Analyze(operationContext, known), OperationKind.Invocation);
        });
    }

    private static void Analyze(OperationAnalysisContext context, KnownSymbols known)
    {
        IInvocationOperation invocation = (IInvocationOperation)context.Operation;

        foreach (IArgumentOperation argument in invocation.Arguments)
        {
            if (argument.ArgumentKind == ArgumentKind.DefaultValue || !(argument.Parameter?.Type).IsSame(known.IsolationLevel))
                continue;

            if (!argument.Value.ConstantValue.HasValue || argument.Value.ConstantValue.Value is null)
                continue;

            if (!AppliesToCamus(invocation, known, context.Options))
                return;

            long level = Convert.ToInt64(argument.Value.ConstantValue.Value);
            string? name = known.IsolationLevel!.GetMembers()
                .OfType<IFieldSymbol>()
                .FirstOrDefault(f => f.HasConstantValue && f.ConstantValue is not null && Convert.ToInt64(f.ConstantValue) == level)
                ?.Name;

            if (name is not null && SupportedLevels.Contains(name))
                continue;

            context.ReportDiagnostic(Diagnostic.Create(
                Descriptors.UnsupportedIsolationLevel,
                argument.Value.Syntax.GetLocation(),
                name ?? level.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        }
    }

    private static bool AppliesToCamus(IInvocationOperation invocation, KnownSymbols known, AnalyzerOptions options)
    {
        INamedTypeSymbol? type = invocation.Declared().ContainingType;

        if (type.IsOrInherits(known.DbConnection) || type.IsOrInherits(known.IDbConnection))
        {
            ITypeSymbol? receiver = invocation.ReceiverType();

            if (receiver.IsOrInherits(known.CamusConnection))
                return true;

            // A receiver typed as the abstraction can be any provider's connection.
            if (receiver.IsSame(known.DbConnection) || receiver.IsSame(known.IDbConnection))
                return known.CamusIsOnlyProvider(options, invocation.Syntax.SyntaxTree);

            return false;
        }

        if (IsEntityFrameworkType(type))
            return known.CamusIsOnlyProvider(options, invocation.Syntax.SyntaxTree);

        return false;
    }

    private static bool IsEntityFrameworkType(INamedTypeSymbol? type)
    {
        string? ns = type?.ContainingNamespace?.ToDisplayString();
        return ns is not null && (ns == "Microsoft.EntityFrameworkCore" || ns.StartsWithOrdinal("Microsoft.EntityFrameworkCore."));
    }
}
