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
/// CAMUS017: <c>Commit</c> or <c>CommitAsync</c> on a transaction after <c>CamusPipeline.CommitAsync</c>
/// on a pipeline of the same transaction, in the same body.
///
/// <para>The pipeline is a local assigned from <c>transaction.CreatePipeline()</c>, or that call itself.
/// The transaction commit is reported when it runs after the pipeline commit on the same path: two
/// branches of one if, switch or try statement do not count.</para>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class PipelineCommitAnalyzer : DiagnosticAnalyzer
{
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        ImmutableArray.Create(Descriptors.CommitAfterPipelineCommit);

    public override void Initialize(AnalysisContext context)
    {
        context.EnableConcurrentExecution();
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);

        context.RegisterCompilationStartAction(start =>
        {
            KnownSymbols known = KnownSymbols.Create(start.Compilation);
            if (!known.HasCamus || known.CamusPipeline is null || known.CamusTransaction is null)
                return;

            start.RegisterOperationAction(operationContext => Analyze(operationContext, known), OperationKind.Invocation);
        });
    }

    private static void Analyze(OperationAnalysisContext context, KnownSymbols known)
    {
        IInvocationOperation commit = (IInvocationOperation)context.Operation;
        IMethodSymbol method = commit.Declared();

        if (method.Name is not ("Commit" or "CommitAsync") || !known.IsTransactionType(method.ContainingType))
            return;

        ISymbol? transaction = commit.Receiver().ReferencedSymbol();
        if (transaction is null)
            return;

        List<IOperation> operations = commit.FunctionRoot().DescendantsInSameFunction().ToList();
        HashSet<ISymbol> pipelines = PipelinesOf(transaction, operations, known);

        foreach (IInvocationOperation pipelineCommit in operations.OfType<IInvocationOperation>())
        {
            if (pipelineCommit.Declared().Name != "CommitAsync" || !pipelineCommit.Declared().ContainingType.IsOrInherits(known.CamusPipeline))
                continue;

            IOperation? pipeline = pipelineCommit.Receiver();
            bool ofTransaction = (pipeline.ReferencedSymbol() is { } symbol && pipelines.Contains(symbol))
                || (pipeline is IInvocationOperation create && IsCreatePipeline(create, transaction, known));

            if (ofTransaction && commit.Syntax.RunsAfter(pipelineCommit.Syntax))
            {
                context.ReportDiagnostic(Diagnostic.Create(
                    Descriptors.CommitAfterPipelineCommit,
                    commit.NameLocation(),
                    additionalLocations: [pipelineCommit.Syntax.GetLocation()],
                    transaction.Name));
                return;
            }
        }
    }

    // The locals that hold a pipeline created from `transaction`.
    private static HashSet<ISymbol> PipelinesOf(ISymbol transaction, List<IOperation> operations, KnownSymbols known)
    {
        HashSet<ISymbol> pipelines = new(SymbolEqualityComparer.Default);

        foreach (IOperation operation in operations)
        {
            switch (operation)
            {
                case IVariableDeclaratorOperation declarator
                    when declarator.GetVariableInitializer()?.Value.WithoutConversions() is IInvocationOperation create
                         && IsCreatePipeline(create, transaction, known):
                    pipelines.Add(declarator.Symbol);
                    break;

                case ISimpleAssignmentOperation assignment
                    when assignment.Value.WithoutConversions() is IInvocationOperation create
                         && IsCreatePipeline(create, transaction, known)
                         && assignment.Target.ReferencedSymbol() is { } target:
                    pipelines.Add(target);
                    break;
            }
        }

        return pipelines;
    }

    private static bool IsCreatePipeline(IInvocationOperation invocation, ISymbol transaction, KnownSymbols known)
        => invocation.Declared().Name == "CreatePipeline"
           && invocation.Declared().ContainingType.IsOrInherits(known.CamusTransaction)
           && invocation.Receiver().ReferencedSymbol().IsSame(transaction);
}
