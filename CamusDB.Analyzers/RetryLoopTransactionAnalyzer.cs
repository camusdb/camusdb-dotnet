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
/// CAMUS016: a retry loop that uses a transaction which begins outside the loop.
///
/// <para>A loop is a retry loop when a catch clause in its body tests for a retryable failure: it calls
/// <c>SerializableRetryHelper.IsRetryable</c>, or it compares with one of the codes <c>CADB0502</c>,
/// <c>CADB0504</c> or <c>CADB0505</c>. The rule then reports each local or parameter of a transaction
/// type that the loop body uses but neither declares nor assigns.</para>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class RetryLoopTransactionAnalyzer : DiagnosticAnalyzer
{
    private static readonly ImmutableHashSet<string> RetryableCodes =
        ImmutableHashSet.Create(StringComparer.Ordinal, "CADB0502", "CADB0504", "CADB0505");

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Descriptors.RetryLoopOuterTransaction);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);

        context.RegisterCompilationStartAction(start =>
        {
            KnownSymbols known = KnownSymbols.Create(start.Compilation);
            if (!known.HasCamus)
                return;

            start.RegisterOperationAction(operationContext => Analyze(operationContext, known), OperationKind.Loop);
        });
    }

    private static void Analyze(OperationAnalysisContext context, KnownSymbols known)
    {
        ILoopOperation loop = (ILoopOperation)context.Operation;
        List<IOperation> body = loop.Body.DescendantsInSameFunction().ToList();

        if (!body.OfType<ICatchClauseOperation>().Any(catchClause => IsRetryCatch(catchClause, known)))
            return;

        HashSet<ISymbol> seen = new(SymbolEqualityComparer.Default);

        // Source order, so the diagnostic falls on the first use of the transaction in the loop.
        foreach (IOperation operation in body.OrderBy(o => o.Syntax.SpanStart))
        {
            ISymbol? symbol = operation switch
            {
                ILocalReferenceOperation localReference => localReference.Local,
                IParameterReferenceOperation parameterReference => parameterReference.Parameter,
                _ => null,
            };

            if (symbol is null || !known.IsTransactionType(operation.Type) || !seen.Add(symbol))
                continue;

            if (symbol is ILocalSymbol local && local.DeclaringSyntaxReferences.Any(r => loop.Syntax.Span.Contains(r.Span)))
                continue;

            if (IsAssignedIn(symbol, body))
                continue;

            context.ReportDiagnostic(Diagnostic.Create(
                Descriptors.RetryLoopOuterTransaction,
                operation.Syntax.GetLocation(),
                additionalLocations: symbol.Locations.Where(l => l.IsInSource),
                symbol.Name));
        }
    }

    private static bool IsRetryCatch(ICatchClauseOperation catchClause, KnownSymbols known)
    {
        IEnumerable<IOperation> parts = catchClause.Handler.DescendantsAndSelf();
        if (catchClause.Filter is not null)
            parts = parts.Concat(catchClause.Filter.DescendantsAndSelf());

        foreach (IOperation operation in parts)
        {
            if (operation is IInvocationOperation invocation
                && invocation.Declared().ContainingType.IsSame(known.SerializableRetryHelper)
                && invocation.Declared().Name == "IsRetryable")
                return true;

            if (operation is ILiteralOperation { ConstantValue: { HasValue: true, Value: string code } } && RetryableCodes.Contains(code))
                return true;
        }

        return false;
    }

    private static bool IsAssignedIn(ISymbol symbol, List<IOperation> body)
    {
        foreach (IOperation operation in body)
        {
            switch (operation)
            {
                case IAssignmentOperation assignment when assignment.Target.ReferencedSymbol().IsSame(symbol):
                    return true;

                case IArgumentOperation { Parameter.RefKind: RefKind.Out or RefKind.Ref } argument when argument.Value.ReferencedSymbol().IsSame(symbol):
                    return true;
            }
        }

        return false;
    }
}
